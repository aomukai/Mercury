"""Mercury tool proxy: upstream model catalogue passthrough and multimodal input.

Run with scripts/run_tests.sh tests/test_mercury_proxy.py.
"""
import json
import os
import sqlite3
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from mercury import proxy
from mercury.control_room import PAIRING_APP_ID
from mercury.local_tasks import LocalStore

CATALOG = {"object": "list", "data": [
    {"id": "deepseek/deepseek-v4.1-flash-1214", "name": "DeepSeek V4.1 Flash",
     "architecture": {"input_modalities": ["text", "image"], "modality": "text+image->text"}},
    {"id": "text/only", "architecture": {"input_modalities": ["text"]}},
]}

IMAGE_MESSAGE = [
    {"role": "system", "content": "sys"},
    {"role": "user", "content": [
        {"type": "text", "text": "what is this?"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
    ]},
]


class UpstreamServer:
    """A local stand-in for the upstream OpenAI-compatible endpoint."""

    def __init__(self, payload, status=200):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests.append((self.path, self.headers.get("Authorization")))
                body = json.dumps(outer.payload).encode()
                self.send_response(outer.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                pass

        self.payload = payload
        self.status = status
        self.requests = []
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def base_url(self):
        return f"http://127.0.0.1:{self.server.server_port}/v1"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


class ProxyServer:
    """The proxy's own HTTP handler, bound to a loopback port for one test."""

    def __init__(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), proxy.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def get(self, path):
        url = f"http://127.0.0.1:{self.server.server_port}{path}"
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            with error:
                return error.code, json.loads(error.read().decode("utf-8"))

    def post(self, path, payload, headers=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.server.server_port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", **(headers or {})}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            with error:
                return error.code, json.loads(error.read().decode("utf-8"))

    def post_raw(self, path, payload, headers=None):
        """POST without parsing the answer, so a body that is not JSON can be read whole."""
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.server.server_port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", **(headers or {})}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return (response.status, response.headers.get("Content-Type"),
                        response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            with error:
                return (error.code, error.headers.get("Content-Type"),
                        error.read().decode("utf-8"))

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


class CatalogueRouteTest(unittest.TestCase):
    def setUp(self):
        self.upstream = UpstreamServer(CATALOG)
        self.addCleanup(self.upstream.close)
        self.proxy_server = ProxyServer()
        self.addCleanup(self.proxy_server.close)
        for patcher in (patch.object(proxy, "UPSTREAM_BASE", self.upstream.base_url),
                        patch.object(proxy, "upstream_key", return_value="")):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_models_forwards_upstream_rows_with_architecture_metadata(self):
        status, body = self.proxy_server.get("/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(body, CATALOG)
        self.assertEqual(body["data"][0]["architecture"]["input_modalities"], ["text", "image"])
        self.assertEqual(self.upstream.requests, [("/v1/models", None)])

    def test_models_sends_the_configured_bearer_key(self):
        with patch.object(proxy, "upstream_key", return_value="sk-upstream"):
            status, _ = self.proxy_server.get("/models")
        self.assertEqual(status, 200)
        self.assertEqual(self.upstream.requests[-1][1], "Bearer sk-upstream")

    def test_upstream_failure_is_reported_as_bad_gateway(self):
        failing = UpstreamServer({"error": "boom"}, status=500)
        self.addCleanup(failing.close)
        with patch.object(proxy, "UPSTREAM_BASE", failing.base_url):
            status, body = self.proxy_server.get("/v1/models")
        self.assertEqual(status, 502)
        self.assertEqual(body["error"]["type"], "mercury_proxy_error")


class ForwardingTest(unittest.TestCase):
    def test_image_parts_and_model_pass_through_unchanged(self):
        captured = {}

        def fake(payload):
            captured.update(payload)
            return {"choices": [{"message": {"role": "assistant", "content": "ok"}}]}

        with patch.object(proxy, "_upstream", fake):
            response = proxy.run_chat({"model": "deepseek/deepseek-v4.1-flash-1214", "messages": IMAGE_MESSAGE})

        self.assertEqual(response["choices"][0]["message"]["content"], "ok")
        self.assertEqual(captured["model"], "deepseek/deepseek-v4.1-flash-1214")
        self.assertEqual(captured["messages"][1]["content"][1]["image_url"]["url"],
                         "data:image/png;base64,AAAA")
        self.assertFalse(captured["stream"])

    def test_tool_loop_keeps_the_original_image_part(self):
        calls = []

        def fake(payload):
            calls.append(payload)
            if len(calls) == 1:
                return {"choices": [{"message": {"role": "assistant", "tool_calls": [
                    {"id": "call-1", "type": "function",
                     "function": {"name": "skills_list", "arguments": "{}"}}]}}]}
            return {"choices": [{"message": {"role": "assistant", "content": "done"}}]}

        payload = {"model": "deepseek/deepseek-v4.1-flash-1214", "messages": IMAGE_MESSAGE,
                   "tools": [{"type": "function", "function": {"name": "custom"}}]}
        with patch.object(proxy, "_upstream", fake), \
             patch.object(proxy, "_run_internal_tool", return_value="[]"):
            response = proxy.run_chat(payload)

        self.assertEqual(response["choices"][0]["message"]["content"], "done")
        self.assertEqual(calls[1]["model"], "deepseek/deepseek-v4.1-flash-1214")
        self.assertEqual(calls[1]["messages"][1]["content"][1]["type"], "image_url")


class ToolLoopLimitTest(unittest.TestCase):
    """The 02:27 JST failure: a turn the model cannot finish with one answer.

    Pre-fix Mercury exposed no review tool, so a chat asking for a historical
    review left the model calling the tools it did have, forever, until the
    proxy's own loop budget ran out. The turn then failed (Control Room reports
    it as "The model did not provide a final answer after tool use") instead of
    returning, and no review work was ever enqueued.
    """

    def setUp(self):
        # Both scratch maps persist across turns on purpose; a test that leaves an entry
        # behind would let the next test's identical request body resume it instead.
        with proxy.STATE.lock:
            proxy.STATE.pending.clear()
            proxy.STATE.turns.clear()

    def _chat_that_only_calls_tools(self):
        def upstream(payload):
            return {"choices": [{"message": {"role": "assistant", "tool_calls": [
                {"id": "call-1", "type": "function",
                 "function": {"name": "skills_list", "arguments": "{}"}}]}}]}
        return upstream

    def _request(self):
        # A real Control Room card-chat turn supplies tools (e.g. its recall tool),
        # which is exactly what keeps the proxy from passing the call straight through.
        return {"model": "deepseek/deepseek-v4.1-flash-1214",
                "messages": [{"role": "user", "content": "review your inherited history now"}],
                "tools": [{"type": "function", "function": {"name": "recall_memory"}}]}

    def test_a_model_that_never_answers_exhausts_the_tool_loop(self):
        calls = []

        def upstream(payload):
            calls.append(payload)
            return self._chat_that_only_calls_tools()(payload)

        with patch.object(proxy, "_upstream", upstream), \
             patch.object(proxy, "_run_internal_tool", return_value="[]"):
            with self.assertRaises(RuntimeError) as caught:
                proxy.run_chat(self._request())

        self.assertIn("tool loop exceeded its limit", str(caught.exception))
        self.assertEqual(len(calls), proxy.MAX_LOOP)

    def test_the_exhausted_loop_reaches_control_room_as_bad_gateway(self):
        server = ProxyServer()
        self.addCleanup(server.close)
        with patch.object(proxy, "_upstream", self._chat_that_only_calls_tools()), \
             patch.object(proxy, "_run_internal_tool", return_value="[]"):
            status, body = server.post("/v1/chat/completions", self._request())

        self.assertEqual(status, 502)
        self.assertEqual(body["error"]["type"], "mercury_proxy_error")
        self.assertIn("tool loop exceeded its limit", body["error"]["message"])


# --- The Control Room conversation-profile flow, end to end over the real code ---------------
#
# These tests exercise the REAL run_chat/Handler/_upstream/_run_internal_tool against a real
# provider HTTP endpoint and a real worker (Control Room) HTTP endpoint; only those two peers are
# simulated. Nothing here patches Mercury's own functions, so the dispatch/notification/skill
# paths and the proxy's retry and receipt state are the shipped ones.

WORKSPACE = "9e3cdbc3392e109be211035a"
MIND = "2369150e28ed41c6b5573cfcf77e6896"
MODEL = "deepseek/deepseek-v4.1-flash-1214"
CARD = {"id": "worker-core", "name": "Worker Core", "model": MODEL,
        "runtimeId": "omp", "provider": "configured"}


def _final(text):
    return {"choices": [{"message": {"role": "assistant", "content": text}}]}


def _call(name, arguments, call_id):
    return {"id": call_id, "type": "function",
            "function": {"name": name, "arguments": json.dumps(arguments)}}


def _tool_calls(*calls):
    return {"choices": [{"message": {"role": "assistant", "content": None,
                                     "tool_calls": list(calls)}}]}


class _JsonHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, status, payload):
        raw = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _body(self):
        length = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(length).decode("utf-8")) if length else {}


class _HttpStub:
    """A loopback HTTP server whose handler is one of the classes above."""

    def __init__(self, handler):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def port(self):
        return self.server.server_port

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)


class ScriptedProvider:
    """A local stand-in for the upstream OpenAI-compatible endpoint.

    Each POST consumes the next script entry: a chat-completion dict is returned with 200, a
    ``("status", code, body)`` tuple with that status, and a callable is called with the request
    messages to produce either (so a scripted reply can react to what the proxy sent). Every
    request payload is recorded in :attr:`calls`; the request headers that carried it are recorded
    in :attr:`headers` in the same order, so a test can assert what reached the upstream model.
    """

    def __init__(self, script=None):
        outer = self

        class Handler(_JsonHandler):
            def do_GET(self):
                if urlsplit(self.path).path.endswith("/models"):
                    self._send(200, CATALOG)
                else:
                    self._send(404, {"error": "not found"})

            def do_POST(self):
                body = self._body()
                outer.calls.append(body)
                outer.headers.append({str(key).lower(): value
                                      for key, value in self.headers.items()})
                if not outer.script:
                    self._send(500, {"error": "the provider script is exhausted"})
                    return
                item = outer.script.pop(0)
                if callable(item):
                    item = item(body.get("messages") or [])
                if isinstance(item, tuple):
                    _, status, payload = item
                    self._send(status, payload)
                else:
                    self._send(200, item)

        self.script = list(script or [])
        self.calls = []
        self.headers = []
        self._stub = _HttpStub(Handler)

    @property
    def base_url(self):
        return f"http://127.0.0.1:{self._stub.port}/v1"

    def close(self):
        self._stub.close()


class FakeWorker:
    """A local stand-in for the worker Control Room host."""

    def __init__(self):
        outer = self
        self.starts = []
        self.chats = []

        class Handler(_JsonHandler):
            def do_GET(self):
                path = urlsplit(self.path).path
                if path == "/api/workspaces":
                    self._send(200, {"workspaces": [{"id": WORKSPACE, "name": "mercury"}]})
                elif path == "/api/ide-runtimes":
                    self._send(200, {"runtimes": [{"id": "omp", "name": "OMP", "available": True}]})
                elif path == "/api/core-presets":
                    self._send(200, {"presets": [CARD]})
                elif path.endswith("/memories"):
                    self._send(200, {"memories": [{"id": "m1", "text": "a memory", "source": "test"}]})
                elif path.endswith("/active-tasks"):
                    self._send(200, {"count": 1, "tasks": [{
                        "id": "act-1", "turnId": "turn-1", "conversationId": "conv-1",
                        "title": "Do the thing", "question": "Resume from your verified checkpoint.",
                        "core": "OpenRouter · test/model", "runtimeId": "omp-card-x", "presetId": CARD,
                        "workspaceId": WORKSPACE, "workspaceName": "mercury",
                        "origin": "ide", "states": ["running"],
                        "created": "2026-12-26T13:59:29.311786+00:00",
                        "updated": "2026-12-26T14:03:00.000000+00:00"}]})
                elif "/conversations/" in path:
                    self._send(200, {"turns": [{"id": "turn-1", "terminal": True}]})
                else:
                    self._send(404, {"error": "not found"})

            def do_POST(self):
                path = urlsplit(self.path).path
                body = self._body()
                if path.endswith("/native/start"):
                    outer.starts.append(body)
                    self._send(200, {"sessionId": "turn-N", "conversationId": "conv-1",
                                     "continuationOwner": "host"})
                elif path.endswith("/simple-chat"):
                    outer.chats.append(body)
                    self._send(200, {"conversationId": "conv-1", "reply": "ok"})
                else:
                    self._send(404, {"error": "not found"})

        self._stub = _HttpStub(Handler)

    @property
    def port(self):
        return self._stub.port

    def close(self):
        self._stub.close()


def _write_pairing(root, port):
    """The host's read-only pairing database, in the format ControlRoomClient reads."""
    db = sqlite3.connect(Path(root) / "browser-pairing.sqlite3")
    try:
        db.execute(f"PRAGMA application_id = {PAIRING_APP_ID}")
        db.execute("CREATE TABLE pairing(id INTEGER PRIMARY KEY, key BLOB NOT NULL, "
                   "port INTEGER NOT NULL)")
        db.execute("INSERT INTO pairing(id, key, port) VALUES(1, ?, ?)",
                   (b"\x01" * 32, int(port)))
        db.commit()
    finally:
        db.close()


class _ProxyStackTestCase(unittest.TestCase):
    """The whole proxy bound to a temp profile: a scripted provider, a fake worker Control Room."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.provider = ScriptedProvider()
        self.addCleanup(self.provider.close)
        self.worker = FakeWorker()
        self.addCleanup(self.worker.close)
        worker_root = root / "worker"
        worker_root.mkdir()
        _write_pairing(worker_root, self.worker.port)
        client = proxy.ControlRoomClient(worker_root, port=self.worker.port)
        self.registry = proxy.Dispatches(root / "dispatch.sqlite3")
        directory = proxy.CoreDirectory(
            config={}, personal=client, worker=client,
            store=proxy.CoreSelectionStore(root / "state.sqlite3"))
        directory.store.select("worker", CARD, "worker")
        self.skills = root / "skills"
        self.skills.mkdir()
        for patcher in (
            patch.object(proxy, "UPSTREAM_BASE", self.provider.base_url),
            patch.object(proxy, "upstream_key", return_value="sk-test"),
            patch.object(proxy.PERSONAL, "personal_ai", return_value={"name": "Vesta"}),
            patch.object(proxy, "WORKER", client),
            patch.object(proxy, "WORKER_MIND", MIND),
            patch.object(proxy, "WORKER_WORKSPACE", WORKSPACE),
            patch.object(proxy, "SURFACES", proxy.Surfaces(client, workspace_id=WORKSPACE)),
            patch.object(proxy, "DISPATCHES", self.registry),
            patch.object(proxy, "CORE_DIRECTORY", directory),
            patch.object(proxy, "SKILLS_DIR", self.skills),
            patch.object(proxy, "SKILL_HISTORY", root / "skill-history"),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self._clear_state()
        self.addCleanup(self._clear_state)
        self.proxy_server = ProxyServer()
        self.addCleanup(self.proxy_server.close)
        # A recorded IDE dispatch whose turn row carries the continuation contract: the evidence
        # continuation_capability() reads before it will arm host-owned rollover on a new start.
        self.registry.create(surface="ide", message="seed", conversation_id="conv-seed",
                             session_id="turn-1", core_id="worker-core")

    @staticmethod
    def _clear_state():
        with proxy.STATE.lock:
            proxy.STATE.pending.clear()
            getattr(proxy.STATE, "turns", {}).clear()


class WorkerStartFlowTest(_ProxyStackTestCase):
    def test_sender_tracks_renames_and_missing_pairing(self):
        with patch.object(proxy.PERSONAL, "personal_ai", side_effect=[
                {"name": "Aster"}, {"name": "Wren"}, sqlite3.OperationalError("offline")]):
            for name in ("Aster", "Wren", "Mercury"):
                self.assertTrue(proxy._worker_question("check").startswith(f"[{name}] check"))

    def test_consultation_cannot_redispatch_even_with_a_fabricated_call(self):
        self.provider.script = [_tool_calls(_call("lantern_worker_start",
            {"message": "recursive", "surface": "ide"}, "recursive"))]
        with self.assertRaisesRegex(RuntimeError, "cannot start"):
            proxy.run_chat({"model": MODEL, "messages": [
                {"role": "user", "content": proxy.CONSULT_PREFIX + "Any preferences?"}]})
        self.assertNotIn("lantern_worker_start", [t["function"]["name"] for t in self.provider.calls[0]["tools"]])
        self.assertEqual(self.worker.starts, [])


    def test_ide_dispatch_starts_under_the_host_continuation_contract(self):
        self.provider.script = [
            _tool_calls(_call("lantern_worker_start",
                              {"message": "audit the proxy", "surface": "ide",
                               "requires": ["research"]}, "w-1")),
            _final("Dispatch started."),
        ]
        status, body = self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "start the audit"}],
            "tools": [{"type": "function", "function": {"name": "recall_memories"}}],
        })

        self.assertEqual(status, 200)
        self.assertEqual(body["choices"][0]["message"]["content"], "Dispatch started.")
        self.assertEqual(len(self.provider.calls), 2)
        first = self.provider.calls[0]
        names = [t["function"]["name"] for t in first["tools"]]
        self.assertIn("lantern_worker_start", names)
        self.assertIn("recall_memories", names)
        self.assertIn("Mercury conversational tools", first["messages"][0]["content"])
        started = self.worker.starts[0]
        self.assertEqual(started["workspaceId"], WORKSPACE)
        self.assertEqual(started["presetId"], "worker-core")
        self.assertTrue(started["question"].startswith("[Vesta] audit the proxy"))
        self.assertTrue(started["rollover"])
        self.assertEqual(started["continuationOwner"], "host")
        rows = [r for r in self.registry.list(surface="ide")
                if str(r["message"]).startswith("[Vesta] audit the proxy")]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "running")
        self.assertEqual(rows[0]["workspace_id"], WORKSPACE)
        dispatch_id = rows[0]["id"]

        # The next turn reports the dispatch's state without touching the worker again.
        self.provider.script = [
            _tool_calls(_call("lantern_worker_status",
                              {"dispatch_id": dispatch_id, "refresh": False}, "s-1")),
            _final("Still running."),
        ]
        status, body = self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "start the audit"},
                         {"role": "assistant", "content": "Dispatch started."},
                         {"role": "user", "content": "how is it going?"}],
            "tools": [{"type": "function", "function": {"name": "recall_memories"}}],
        })

        self.assertEqual(body["choices"][0]["message"]["content"], "Still running.")
        self.assertIn("lantern_worker_status",
                      [t["function"]["name"] for t in self.provider.calls[2]["tools"]])
        result = self.provider.calls[3]["messages"][-1]
        self.assertEqual(result["role"], "tool")
        payload = json.loads(result["content"])
        self.assertEqual(payload["id"], dispatch_id)
        self.assertEqual(payload["status"], "running")
        self.assertEqual(len(self.worker.starts), 1)


class NotifyOriginTest(_ProxyStackTestCase):
    def test_notify_binds_the_real_origin_not_a_model_supplied_one(self):
        d1 = self.registry.create(surface="ide", message="one",
                                  conversation_id="c1", session_id="t1")
        d2 = self.registry.create(surface="ide", message="two",
                                  conversation_id="c2", session_id="t2")
        self.provider.script = [
            _tool_calls(_call("lantern_worker_notify",
                              {"dispatch_id": d1, "_origin_question": "spoofed origin"}, "n-1")),
            _final("noted one"),
        ]
        self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL, "messages": [{"role": "user", "content": "Q1"}], "tools": []})

        self.provider.script = [
            _tool_calls(_call("lantern_worker_notify",
                              {"dispatch_id": d2, "_origin_question": "spoofed origin"}, "n-2")),
            _final("noted two"),
        ]
        self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "Q1"},
                         {"role": "assistant", "content": "noted one"},
                         {"role": "user", "content": "Q2"}],
            "tools": []})

        self.assertEqual([r["dispatch_id"] for r in self.registry.pending_notify_requests("Q1")],
                         [d1])
        self.assertEqual([r["dispatch_id"] for r in self.registry.pending_notify_requests("Q2")],
                         [d2])
        self.assertEqual(self.registry.pending_notify_requests("spoofed origin"), [])


class SkillManageGateTest(_ProxyStackTestCase):
    def _manage(self, arguments):
        self.provider.calls.clear()
        self.provider.script = [
            _tool_calls(_call("skill_manage", arguments, "k-1")),
            _final("considered"),
        ]
        status, _ = self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "please improve the demo skill"}],
            "tools": []})
        self.assertEqual(status, 200)
        return json.loads(self.provider.calls[1]["messages"][-1]["content"])

    def test_skill_manage_requires_rationale_evidence_and_authorization(self):
        base = {"action": "create", "name": "demo", "description": "A demo skill.",
                "instructions": "# Demo\n\nDo the thing.",
                "evidence": "an observed procedural defect",
                "authorization_reference": "USER-1"}
        # A model-supplied _origin_question is never one of skill_manage's arguments.
        self.assertIn("rationale",
                      self._manage({**base, "rationale": "", "_origin_question": "x" * 30})["error"])
        self.assertIn("evidence",
                      self._manage({**base, "rationale": "a real procedural rationale",
                                    "evidence": "nope"})["error"])
        self.assertIn("authorization",
                      self._manage({**base, "rationale": "a real procedural rationale",
                                    "authorization_reference": "ab"})["error"])
        self.assertFalse((self.skills / "demo").exists())

        result = self._manage({**base, "rationale": "a real procedural rationale"})
        self.assertEqual(result["action"], "create")
        self.assertTrue((self.skills / "demo" / "SKILL.md").is_file())
        self.assertNotIn("skill_manage", proxy._HOST_CONTEXT_TOOLS)
        self.assertIn("lantern_worker_notify", proxy._HOST_CONTEXT_TOOLS)


class HandlerRouteTest(unittest.TestCase):
    def setUp(self):
        self.provider = ScriptedProvider()
        self.addCleanup(self.provider.close)
        self.proxy_server = ProxyServer()
        self.addCleanup(self.proxy_server.close)
        for patcher in (patch.object(proxy, "UPSTREAM_BASE", self.provider.base_url),
                        patch.object(proxy, "upstream_key", return_value="sk-test")):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_health_is_ok(self):
        self.assertEqual(self.proxy_server.get("/health"), (200, {"status": "ok"}))

    def test_models_forwards_the_catalogue(self):
        status, body = self.proxy_server.get("/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual(body["data"][0]["id"], MODEL)

    def test_chat_completions_alias_answers(self):
        self.provider.script = [_final("aliased")]
        status, body = self.proxy_server.post("/chat/completions", {
            "model": MODEL, "messages": [{"role": "user", "content": "hi"}]})
        self.assertEqual(status, 200)
        self.assertEqual(body["choices"][0]["message"]["content"], "aliased")

    def test_a_streamed_request_is_answered_as_an_event_stream(self):
        """The card runtime (Oh My Pi) streams every chat request and reads nothing else.

        The 2026-12-19 empty turn: Mercury answered a ``stream: true`` request with a plain JSON
        completion, the runtime saw no event stream, retried to its cap and discarded the turn —
        no assistant text, so Control Room fell back to its canned reply.
        """
        self.provider.script = [_final("streamed answer")]
        status, content_type, body = self.proxy_server.post_raw("/v1/chat/completions", {
            "model": MODEL, "messages": [{"role": "user", "content": "stream me"}],
            "stream": True})
        self.assertEqual(status, 200)
        self.assertTrue(content_type.startswith("text/event-stream"))
        self.assertTrue(body.endswith("data: [DONE]\n\n"))
        frames = [json.loads(line[len("data: "):]) for line in body.splitlines()
                  if line.startswith("data: ") and line != "data: [DONE]"]
        self.assertEqual(frames[0]["object"], "chat.completion.chunk")
        self.assertEqual(frames[0]["choices"][0]["delta"],
                         {"role": "assistant", "content": "streamed answer"})
        self.assertEqual(frames[-1]["choices"][0]["finish_reason"], "stop")
        # Mercury still buffers the upstream turn: its internal tool loop stays hidden.
        self.assertFalse(self.provider.calls[-1]["stream"])

    def test_a_non_streamed_request_still_gets_json(self):
        self.provider.script = [_final("plain")]
        status, content_type, body = self.proxy_server.post_raw("/v1/chat/completions", {
            "model": MODEL, "messages": [{"role": "user", "content": "no stream please"}]})
        self.assertEqual(status, 200)
        self.assertTrue(content_type.startswith("application/json"))
        self.assertEqual(json.loads(body)["choices"][0]["message"]["content"], "plain")

    def test_unknown_routes_are_not_found(self):
        self.assertEqual(self.proxy_server.get("/nope")[0], 404)
        self.assertEqual(self.proxy_server.post("/nope", {})[0], 404)


class ReceiptInjectionTest(_ProxyStackTestCase):
    """A returned mixed batch's internal receipts reach the follow-up turn.

    Control Room re-sends the assistant message the proxy returned, so the batch is identified by
    that message's tool_call ids and survives any drift in the system or user text around it.
    """

    def _mixed_turn(self):
        self.provider.script = [
            _tool_calls(_call("recall_memories", {}, "cr-1"),
                        _call("skills_list", {}, "mr-1")),
            _final("done"),
        ]
        status, body = self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "which skills exist?"}],
            "tools": [{"type": "function", "function": {"name": "recall_memories"}}]})
        self.assertEqual(status, 200)
        return body["choices"][0]["message"]

    def _follow_up(self, assistant, result_message):
        return [{"role": "system", "content": "a different system preamble"},
                {"role": "user", "content": "which skills exist?"},
                assistant, result_message]

    def test_receipts_survive_a_drifting_system_preamble(self):
        assistant = self._mixed_turn()
        self.provider.script = [_final("done")]
        self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL, "tools": [],
            "messages": self._follow_up(assistant, {"role": "tool", "tool_call_id": "cr-1",
                                                    "content": "{\"receipts\": []}"})})
        preamble = self.provider.calls[-1]["messages"][0]["content"]
        self.assertIn("Mercury tool results from earlier calls", preamble)
        self.assertIn("skills_list", preamble)

    def test_receipts_arrive_even_when_the_result_is_a_user_message(self):
        assistant = self._mixed_turn()
        self.provider.script = [_final("done")]
        self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL, "tools": [],
            "messages": self._follow_up(assistant, {"role": "user",
                                                    "content": "{\"receipts\": []}"})})
        preamble = self.provider.calls[-1]["messages"][0]["content"]
        self.assertIn("Mercury tool results from earlier calls", preamble)
        self.assertIn("skills_list", preamble)

    def test_receipts_are_never_injected_twice(self):
        assistant = self._mixed_turn()
        follow_up = self._follow_up(assistant, {"role": "tool", "tool_call_id": "cr-1",
                                                "content": "{\"receipts\": []}"})
        self.provider.script = [_final("done")]
        self.proxy_server.post("/v1/chat/completions",
                               {"model": MODEL, "tools": [], "messages": follow_up})
        self.assertIn("Mercury tool results from earlier calls",
                      self.provider.calls[-1]["messages"][0]["content"])

        self.provider.script = [_final("ok")]
        self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL, "tools": [],
            "messages": [*follow_up, {"role": "assistant", "content": "done"},
                         {"role": "user", "content": "and again?"}]})
        self.assertNotIn("Mercury tool results from earlier calls",
                         self.provider.calls[-1]["messages"][0]["content"])


class ProviderRetryTest(_ProxyStackTestCase):
    """A provider failure after a side-effecting batch must not run the batch again on retry."""

    @staticmethod
    def _start_unless_resumed(messages):
        """Re-issue the start unless the resumed messages already carry its tool result.

        A blind ``_final`` would let a retry that re-ran the batch pass by accident: the model
        would simply never re-ask. Reacting to the result's presence makes the assertion real.
        """
        if any(m.get("role") == "tool" and m.get("tool_call_id") == "w-1" for m in messages):
            return _final("recovered")
        return _tool_calls(_call("lantern_worker_start",
                                 {"message": "audit the proxy", "surface": "ide",
                                  "requires": ["research"]}, "w-1"))

    def test_a_retry_after_an_upstream_failure_does_not_restart_the_dispatch(self):
        self.provider.script = [
            self._start_unless_resumed,
            ("status", 500, {"error": "upstream exploded"}),
        ]
        payload = {"model": MODEL, "messages": [{"role": "user", "content": "start the audit"}],
                   "tools": []}
        with self.assertRaises(urllib.error.HTTPError):
            proxy.run_chat(payload)
        self.assertEqual(len(self.worker.starts), 1)

        self.provider.script = [self._start_unless_resumed, _final("recovered")]
        response = proxy.run_chat(payload)
        self.assertEqual(response["choices"][0]["message"]["content"], "recovered")
        self.assertEqual(len(self.worker.starts), 1)
        self.assertEqual(payload["messages"], [{"role": "user", "content": "start the audit"}])
        # The retry resumed the advanced turn: its request carried the start's tool result.
        self.assertIn("tool", [m["role"] for m in self.provider.calls[-1]["messages"]])


class LocalTaskCommissionTest(_ProxyStackTestCase):
    """An operator's explicit agentic commission must reach the host as a recorded request.

    The 2026-12-24 operator turn asked Vesta to "switch to your own agentic mode and check the
    Mercury gateway's ... PID, service status and deployed Git revision" without naming a tool; the
    model called ``cores_list``, read the core list as if it were the switch and answered from
    memory — no ``request_local_task`` row was ever written, so the host had nothing to transition
    on. Two things keep that from recurring: the model-facing surface names the mapping (prompt and
    tool description), and the host forms the record jointly so a recognised commission is never
    lost to an omitted scope or completion criterion.
    """

    OPERATOR = ("Vesta, please switch to your own agentic mode and check the Mercury gateway's "
                "running PID, service status and deployed Git revision. Do this yourself, without "
                "dispatching a Control-Room worker. Don't change anything, and return to "
                "conversational mode when you're finished.")

    def test_a_commission_reaches_the_host_as_a_joint_origin_intent_record(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        state_db = Path(tmp.name) / "mercury.sqlite3"
        # request_local_task records into the host state database the environment names; point it
        # at a throwaway so this test never touches the live store.
        self.provider.script = [
            _tool_calls(_call("request_local_task",
                              {"objective": "Check the Mercury gateway's running PID, service "
                                            "status and deployed Git revision."}, "r-1")),
            _final("Switching to local agentic mode."),
        ]
        with patch.dict(os.environ, {"MERCURY_STATE_DB": str(state_db)}):
            status, body = self.proxy_server.post("/v1/chat/completions", {
                "model": MODEL,
                "messages": [{"role": "system", "content": "sys"},
                             {"role": "user", "content": "earlier turn"},
                             {"role": "assistant", "content": "ok"},
                             {"role": "user", "content": self.OPERATOR}]})

        self.assertEqual(status, 200)
        self.assertEqual(body["choices"][0]["message"]["content"], "Switching to local agentic mode.")
        # The model saw a recorded request, not an error: the objective alone is enough.
        result = json.loads(self.provider.calls[1]["messages"][-1]["content"])
        self.assertTrue(result.get("recorded"), result)
        # The host claimed the operator's exact trailing message as the origin, and the request is
        # pending for the gateway to validate and start after this turn.
        store = LocalStore(state_db)
        pending = store.pending_request(self.OPERATOR)
        self.assertIsNotNone(pending)
        self.assertEqual(pending["origin_question"], self.OPERATOR)
        self.assertEqual(pending["objective"],
                         "Check the Mercury gateway's running PID, service status and deployed "
                         "Git revision.")
        # The scope and completion criteria the model omitted are the operator's own commissioned
        # text: nothing invented, nothing lost.
        self.assertEqual(pending["agreed_scope"], self.OPERATOR)
        self.assertEqual(pending["completion_criteria"], self.OPERATOR)

    def test_the_surface_teaches_that_an_agentic_commission_maps_to_the_tool(self):
        prompt = proxy.MERCURY_PROMPT
        self.assertIn("request_local_task is how you enter your own agentic mode", prompt)
        self.assertIn("cores_list only lists Control Room cards and switches nothing", prompt)
        # The guards the mapping must not weaken.
        self.assertIn("never invent a model/provider list or switch cores automatically", prompt)
        self.assertIn("discussion alone is not", prompt)
        description = next(t for t in proxy.TOOLS
                           if t["function"]["name"] == "request_local_task")["function"]["description"]
        self.assertIn("agentic mode", description)
        self.assertIn("fills any scope or completion criteria you leave out", description)
        # Listing cores is not the switch, and the result says so.
        self.assertIn("call request_local_task", proxy.cores_list().get("note", ""))


class WorkerActivityTest(_ProxyStackTestCase):
    """A current-status question reads Control Room's live feed and starts nothing."""

    def _ask(self):
        self.provider.calls.clear()
        self.provider.script = [
            _tool_calls(_call("worker_activity", {}, "a-1")),
            _final("He is working on the checkpoint."),
        ]
        status, _ = self.proxy_server.post("/v1/chat/completions", {
            "model": MODEL,
            "messages": [{"role": "user", "content": "What is the worker doing right now?"}],
            "tools": []})
        self.assertEqual(status, 200)
        return json.loads(self.provider.calls[1]["messages"][-1]["content"])

    def test_the_feed_reports_current_work_without_starting_any(self):
        payload = self._ask()
        self.assertEqual(payload["count"], 1)
        task = payload["tasks"][0]
        # The live facts a status answer needs, whatever surface started the turn.
        self.assertEqual(task["question"], "Resume from your verified checkpoint.")
        self.assertEqual(task["states"], ["running"])
        self.assertEqual(task["origin"], "ide")
        self.assertEqual(task["core"], "OpenRouter · test/model")
        self.assertEqual(task["workspaceName"], "mercury")
        self.assertEqual(task["updated_jst"], "2026-12-26 23:03 JST")
        # The question commissioned nothing: no worker dispatch, no local turn was started.
        self.assertEqual(self.worker.starts, [])
        self.assertEqual(self.worker.chats, [])

    def test_live_decision_and_recent_terminal_evidence(self):
        path = proxy.WORKER.data_root / f"chat-{MIND}.sqlite3"
        with sqlite3.connect(path) as db:
            db.executescript("""
                CREATE TABLE chat_kinds(id, kind);
                CREATE TABLE turns(chat, id, continued_into);
                INSERT INTO chat_kinds VALUES ('conv-1','native'), ('other','direct');
                INSERT INTO turns VALUES ('conv-1','failed',NULL), ('conv-1','paused',NULL),
                    ('conv-1','old','turn-1'), ('conv-1','turn-1',NULL), ('other','secret',NULL);
            """)
        rows = [
            {"id": "turn-1", "answer": "Found a conflict.", "terminal": False,
             "pendingDecision": {"question": "Keep the edits?", "id": "private"}},
            {"id": "failed", "terminal": True, "state": "failed", "error": "Build failed",
             "continuation": {"owner": "caller"}},
            {"id": "paused", "terminal": False, "state": "complete"},
            {"id": "old", "terminal": True},
        ]
        with patch.object(proxy.WORKER, "conversation", return_value={"turns": rows}) as read:
            report = self._ask()
        read.assert_called_once()
        task = report["tasks"][0]
        self.assertEqual(task["decision_question"], "Keep the edits?")
        self.assertEqual(task["latest_reply_excerpt"], "Found a conflict.")
        self.assertNotIn("private", json.dumps(report))
        finished, = report["recent_terminal_turns"]
        self.assertEqual(finished["origin"], "mercury")
        self.assertEqual(finished["error"], "Build failed")

    def test_missing_feed_is_not_idle(self):
        with patch.object(proxy.WORKER, "active_tasks", return_value={}):
            self.assertIn("error", proxy.worker_activity())

    def test_the_surface_names_the_live_feed_and_forbids_dispatching_for_status(self):
        names = [t["function"]["name"] for t in proxy.TOOLS]
        self.assertIn("worker_activity", names)
        schema = next(t for t in proxy.TOOLS if t["function"]["name"] == "worker_activity")
        self.assertEqual(schema["function"]["parameters"]["properties"], {})
        prompt = proxy.MERCURY_PROMPT
        self.assertIn("worker_activity", prompt)
        self.assertIn("NEVER start, restart, resume or dispatch work to answer it", prompt)


if __name__ == "__main__":
    unittest.main()
