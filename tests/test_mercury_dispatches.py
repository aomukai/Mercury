"""Read-only dispatch registry tools, abbreviation resolution and pagination.

Run with scripts/run_tests.sh tests/test_mercury_dispatches.py (or
``python3 -m unittest tests.test_mercury_dispatches``).
"""
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mercury import proxy
from mercury.control_room import ControlRoomError
from mercury.history import parse_timestamp
from mercury.gateway import handle_mercury_inbound, _thread_key
from mercury.local_tasks import MercuryTaskService
from mercury.tool_surface import TOOLS


def _insert(db_path, dispatch_id, *, surface="ide", status="running", answer=None,
            message="task", session_id=None, conversation_id=None, created=None, core_id="core-1"):
    now = created if created is not None else time.time()
    with sqlite3.connect(db_path) as db:
        db.execute(
            "INSERT INTO dispatches(id,surface,status,worker_mind,conversation_id,session_id,"
            "message,answer,error,created,updated,core_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (dispatch_id, surface, status, "mind", conversation_id, session_id, message, answer, None,
             now, now, core_id),
        )


CARD = {"id": "worker-card-1", "name": "Worker Core", "provider": "openai-compatible",
        "cli": "oh-my-pi", "model": "m"}


class FakeWorkerHost:
    """A Control Room worker host: granted workspaces, agent runtimes and turn rows.

    ``request`` serves only the configuration and start endpoints; anything else
    (notably the ``/native/<id>/events`` event stream the registry used to read)
    is a test failure, so a test can prove which path the capture took.
    """

    def __init__(self, *, workspaces=None, runtimes=None, turns=None,
                 failure=None, turn_failure=None):
        self.workspaces = ([{"id": proxy.WORKER_WORKSPACE, "name": "mercury"}]
                           if workspaces is None else workspaces)
        self.runtimes = ([{"id": "oh-my-pi", "name": "oh-my-pi", "available": True}]
                         if runtimes is None else runtimes)
        self.turns = turns or {}
        self.failure = failure
        self.turn_failure = turn_failure
        self.paths = []
        self.questions = []
        self.bodies = []

    def request(self, method, path, body=None, timeout=None):
        self.paths.append((method, path))
        if self.failure is not None:
            raise self.failure
        if path == "/api/workspaces":
            return {"workspaces": self.workspaces}
        if path == "/api/ide-runtimes":
            return {"runtimes": self.runtimes}
        if path.endswith("/native/start"):
            self.questions.append(body.get("question"))
            self.bodies.append(body)
            return {"sessionId": "s-1", "conversationId": "c-1"}
        raise AssertionError(f"unexpected worker request {method} {path}")

    def turn(self, mind_id, conversation_id, turn_id, timeout=30):
        self.paths.append(("TURN", conversation_id))
        if self.turn_failure is not None:
            raise self.turn_failure
        if self.failure is not None:
            raise self.failure
        return self.turns.get((conversation_id, turn_id))

    def simple_chat(self, mind_id, preset_id, question, conversation_id=None, remember=False):
        self.paths.append(("CHAT", preset_id))
        self.questions.append(question)
        return {"conversationId": conversation_id or "chat-1", "reply": "ok"}

    def started(self):
        return [path for _, path in self.paths if path.endswith("/native/start")]


def _long_report(pages=3):
    lines = []
    for page in range(pages):
        lines.append(f"## Page {page + 1}")
        for index in range(60):
            lines.append(f"[{page:02d}:{index:03d}] " + "x" * 120)
    lines.append("Café ✓ — § round-trip")
    lines.append("Outcome: success")
    return "\n".join(lines)


class DispatchRegistryTests(unittest.TestCase):
    """The registry is the operational source of truth; every read is registry-only."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = proxy.Dispatches(Path(tmp.name) / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", self.registry)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.db_path = self.registry.path

    def test_list_dispatches_with_filters_and_limit(self):
        _insert(self.db_path, "a" * 32, surface="ide", status="running", message="first task", created=100.0)
        _insert(self.db_path, "b" * 32, surface="workbench", status="completed",
                message="second task", answer="done", created=200.0)
        _insert(self.db_path, "c" * 32, surface="workbench", status="failed",
                message="third task", created=300.0)

        listing = proxy.lantern_dispatches(limit=10)
        self.assertEqual(listing["count"], 3)
        # Newest first.
        self.assertEqual([d["id"] for d in listing["dispatches"]], ["c" * 32, "b" * 32, "a" * 32])
        newest = listing["dispatches"][0]
        self.assertEqual(newest["surface"], "workbench")
        self.assertEqual(newest["status"], "failed")
        self.assertFalse(newest["result_available"])
        self.assertIn("message", newest)
        self.assertIn("created", newest)
        self.assertIn("updated", newest)
        self.assertIn("core_id", newest)

        self.assertEqual(proxy.lantern_dispatches(limit=1)["count"], 1)
        completed = proxy.lantern_dispatches(state="completed")
        self.assertEqual([d["id"] for d in completed["dispatches"]], ["b" * 32])
        self.assertTrue(completed["dispatches"][0]["result_available"])
        self.assertEqual(proxy.lantern_dispatches(surface="ide")["dispatches"][0]["id"], "a" * 32)
        self.assertEqual(proxy.lantern_dispatches(state="completed", surface="ide")["count"], 0)
        # An oversized limit is clamped, not rejected.
        self.assertEqual(proxy.lantern_dispatches(limit=9999)["count"], 3)

    def test_unique_prefix_resolves_and_ambiguous_prefix_lists_candidates(self):
        _insert(self.db_path, "abc111" + "0" * 26, status="completed", answer="one")
        _insert(self.db_path, "abc222" + "0" * 26, status="completed", answer="two")
        _insert(self.db_path, "xyz333" + "0" * 26, status="running")

        resolved = proxy.lantern_status("xyz333", refresh=False)
        self.assertEqual(resolved["id"], "xyz333" + "0" * 26)
        self.assertIsNone(resolved.get("error"))

        ambiguous = proxy.lantern_status("abc", refresh=False)
        self.assertIn("error", ambiguous)
        self.assertIn("Ambiguous", ambiguous["error"])
        self.assertEqual({c["id"] for c in ambiguous["candidates"]},
                         {"abc111" + "0" * 26, "abc222" + "0" * 26})
        self.assertNotIn("id", ambiguous)  # never silently picks one of several matches

        # An exact full id still wins even when it is also a prefix of another.
        _insert(self.db_path, "abc", status="cancelled")
        self.assertEqual(proxy.lantern_status("abc", refresh=False)["id"], "abc")

        unknown = proxy.lantern_status("nope", refresh=False)
        self.assertIn("No dispatch matches", unknown["error"])
        self.assertNotIn("candidates", unknown)
        self.assertIn("No dispatch matches", proxy.lantern_result("nope")["error"])

    def test_status_reads_while_worker_is_busy_or_ide_occupied(self):
        dispatch_id = self.registry.create(surface="ide", message="delegated",
                                           session_id="session-1", conversation_id="conv-1")
        with patch.object(proxy.WORKER, "request",
                          side_effect=ControlRoomError(409, "The IDE workspace is occupied by an active turn.")):
            result = proxy.lantern_status(dispatch_id)
            listing = proxy.lantern_dispatches()
            fetched = proxy.lantern_result(dispatch_id)
        # The stored record is returned; the live read failing is a note, not a failure.
        self.assertEqual(result["id"], dispatch_id)
        self.assertEqual(result["status"], "running")
        self.assertEqual(result["execution"], "running")
        self.assertIsNone(result.get("error"))
        self.assertIn("refresh_note", result)
        self.assertEqual(listing["count"], 1)
        self.assertEqual(fetched["total_length"], 0)

    def test_terminal_dispatch_without_turn_ids_is_a_registry_read(self):
        dispatch_id = self.registry.create(surface="ide", message="done")
        self.registry.update(dispatch_id, status="completed", answer="finished")
        with patch.object(proxy.WORKER, "request",
                          side_effect=AssertionError("a read must not touch the worker")):
            status = proxy.lantern_status(dispatch_id)
            explicit = proxy.lantern_status(dispatch_id, refresh=False)
            result = proxy.lantern_result(dispatch_id)
        self.assertEqual(status["status"], "completed")
        self.assertEqual(status["execution"], "succeeded")
        self.assertNotIn("refresh_note", status)
        self.assertEqual(explicit["execution"], "succeeded")
        self.assertEqual(result["text"], "finished")

    def test_long_result_paginates_without_losing_content(self):
        answer = "".join(f"[{index:05d}:{'x' * 20}]\n" for index in range(900))
        self.assertGreater(len(answer), proxy.MAX_RESULT_PAGE * 2)
        dispatch_id = self.registry.create(surface="workbench", message="long")
        self.registry.update(dispatch_id, status="completed", answer=answer)

        pages, offset = [], 0
        while True:
            page = proxy.lantern_result(dispatch_id, offset=offset, length=proxy.MAX_RESULT_PAGE)
            self.assertEqual(page["total_length"], len(answer))
            self.assertLessEqual(page["length"], proxy.MAX_RESULT_PAGE)
            pages.append(page["text"])
            if not page["has_more"]:
                self.assertNotIn("next", page)
                break
            self.assertEqual(page["next"],
                             f"lantern_worker_result dispatch_id={dispatch_id} "
                             f"offset={page['offset'] + page['length']} length={proxy.MAX_RESULT_PAGE}")
            offset = page["offset"] + page["length"]
        self.assertGreaterEqual(len(pages), 3)
        self.assertEqual("".join(pages), answer)

        # An explicit page size is honoured and clamped to the hard limit.
        big = proxy.lantern_result(dispatch_id, offset=0, length=10 ** 6)
        self.assertEqual(big["length"], proxy.MAX_RESULT_PAGE_LIMIT)
        self.assertTrue(big["has_more"])
        past_end = proxy.lantern_result(dispatch_id, offset=len(answer) + 10)
        self.assertEqual(past_end["text"], "")
        self.assertFalse(past_end["has_more"])
        self.assertEqual(past_end["total_length"], len(answer))

        # The model-facing path stays bounded and parseable, and its pages also
        # concatenate to the whole result: no silent MAX_TOOL_RESULT truncation.
        raw_pages, offset = [], 0
        while True:
            raw = proxy._run_internal_tool("lantern_worker_result",
                                           {"dispatch_id": dispatch_id, "offset": offset})
            self.assertLess(len(raw), proxy.MAX_TOOL_RESULT)
            self.assertNotIn("[truncated]", raw)
            page = json.loads(raw)
            raw_pages.append(page["text"])
            if not page["has_more"]:
                break
            offset = page["offset"] + page["length"]
        self.assertEqual("".join(raw_pages), answer)

        # The inline status answer is bounded too, with a pointer to the rest.
        status = proxy.lantern_status(dispatch_id, refresh=False)
        self.assertEqual(len(status["answer"]), proxy.MAX_RESULT_PAGE)
        self.assertTrue(status["answer_truncated"])
        self.assertEqual(status["result_length"], len(answer))
        self.assertIn("lantern_worker_result", status["next"])

    def test_execution_success_is_distinct_from_assignment_outcome(self):
        failed_turn = self.registry.create(surface="workbench", message="commissioned work")
        self.registry.update(
            failed_turn, status="completed",
            answer='The precondition could not be met.\n\n{"outcome": "failed", "reason": "no evidence"}',
        )
        status = proxy.lantern_status(failed_turn)
        self.assertEqual(status["execution"], "succeeded")   # the worker turn ran and produced a result
        self.assertEqual(status["assignment"], "failed")     # its own report says the assignment failed
        self.assertEqual(status["outcome"], "failed")

        unreported = self.registry.create(surface="workbench", message="commissioned work")
        self.registry.update(unreported, status="completed", answer="Here is a plain report with no structured field.")
        status = proxy.lantern_status(unreported)
        self.assertEqual(status["execution"], "succeeded")
        self.assertEqual(status["assignment"], "unreported")  # success is never invented
        self.assertIsNone(status["outcome"])

        labelled = self.registry.create(surface="workbench", message="commissioned work")
        self.registry.update(labelled, status="completed", answer="Done.\n\nOutcome: verified and completed")
        self.assertEqual(proxy.lantern_status(labelled)["assignment"], "succeeded")

        transport_failure = self.registry.create(surface="workbench", message="commissioned work")
        self.registry.update(transport_failure, status="failed", error="the worker host refused the turn")
        status = proxy.lantern_status(transport_failure)
        self.assertEqual(status["execution"], "failed")
        self.assertEqual(status["assignment"], "unreported")
        self.assertEqual(status["error"], "the worker host refused the turn")

    def test_dispatch_status_text_is_compact_and_registry_only(self):
        _insert(self.db_path, "d" * 32, surface="ide", status="running", message="investigate lantern", created=100.0)
        with patch.object(proxy.WORKER, "request",
                          side_effect=AssertionError("status text must not touch the worker")):
            text = proxy.dispatch_status_text()
        self.assertIn("Delegated tasks", text)
        self.assertIn("d" * 32, text)
        self.assertIn("investigate lantern", text)
        self.assertIn("lantern_worker_result", text)
        self.assertEqual(len(text.splitlines()), 3)


class DispatchTimingTests(unittest.TestCase):
    """Dispatch timing is the host's own, recorded once; contact is never progress."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = proxy.Dispatches(Path(tmp.name) / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", self.registry)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.db_path = self.registry.path

    def _ide(self, **fields):
        dispatch_id = self.registry.create(surface="ide", message="task",
                                          conversation_id="c-1", session_id="s-1")
        if fields:
            self.registry.update(dispatch_id, **fields)
        return dispatch_id

    def test_created_is_immutable(self):
        dispatch_id = self._ide()
        original = self.registry.get(dispatch_id)["created"]
        # update() refuses `created`: a dispatch's origin cannot be rewritten later.
        self.registry.update(dispatch_id, created=1.0, status="running")
        self.assertEqual(self.registry.get(dispatch_id)["created"], original)
        self.assertEqual(proxy.lantern_status(dispatch_id, refresh=False)["created"], original)

    def test_host_time_and_first_observation_are_recorded_once(self):
        dispatch_id = self._ide()
        host = FakeWorkerHost(turns={("c-1", "s-1"): {
            "state": "complete", "answer": "done\nOutcome: success", "error": None,
            "provenance": {"completedAt": "2026-01-02T03:04:05+00:00"}}})
        with patch.object(proxy.WORKER, "turn", host.turn):
            first = proxy.lantern_status(dispatch_id)
        self.assertEqual(first["status"], "completed")
        self.assertTrue(first["terminal"])
        self.assertEqual(first["executed_at"], parse_timestamp("2026-01-02T03:04:05+00:00"))
        observed = first["terminal_observed_at"]
        self.assertIsNotNone(observed)
        # A later refresh, with a different host time, moves neither: each was recorded once.
        host.turns = {("c-1", "s-1"): dict(host.turns[("c-1", "s-1")],
                                           provenance={"completedAt": "2026-05-06T07:08:09+00:00"})}
        with patch.object(proxy.WORKER, "turn", host.turn):
            second = proxy.lantern_status(dispatch_id)
        self.assertEqual(second["executed_at"], first["executed_at"])
        self.assertEqual(second["terminal_observed_at"], observed)

    def test_contract_chain_records_the_last_turns_host_time(self):
        dispatch_id = self._ide()
        host = FakeWorkerHost(turns={
            ("c-1", "s-1"): {"id": "s-1", "state": "complete", "answer": "Checkpoint handoff.",
                             "terminal": False,
                             "continuation": {"state": "started", "owner": "host", "sessionId": "s-2"},
                             "provenance": {"completedAt": 100.0}},
            ("c-1", "s-2"): {"id": "s-2", "state": "complete", "answer": "Final.\nOutcome: success",
                             "terminal": True, "continuation": None, "provenance": {"completedAt": 200.0}},
        })
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(dispatch_id)
        self.assertEqual(status["status"], "completed")
        self.assertEqual(status["current_turn_id"], "s-2")
        # The host's own time for the chain's last turn, not the intermediate one.
        self.assertEqual(status["executed_at"], 200.0)

    def test_host_time_is_never_fabricated(self):
        dispatch_id = self._ide()
        host = FakeWorkerHost(turns={("c-1", "s-1"): {
            "state": "complete", "answer": "done", "error": None}})
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(dispatch_id)
        self.assertEqual(status["status"], "completed")
        self.assertIsNone(status["executed_at"])
        self.assertEqual(status["executed_jst"], "unknown")

    def test_successful_contact_is_recorded_and_is_not_progress(self):
        dispatch_id = self._ide()
        host = FakeWorkerHost(turns={("c-1", "s-1"): {
            "state": "running", "answer": "", "activity": "editing proxy.py"}})
        before = time.time()
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(dispatch_id)
        self.assertEqual(status["status"], "running")
        self.assertEqual(status["host_status"], "contacted")
        self.assertGreaterEqual(status["last_contact_at"], before)
        self.assertEqual(status["last_activity"], "editing proxy.py")
        # Contact says the host answered; it carries no host_note implying activity.
        self.assertNotIn("host_note", status)

    def test_unreachable_host_is_reported_as_no_progress(self):
        dispatch_id = self._ide()
        host = FakeWorkerHost(turn_failure=ControlRoomError(503, "Control Room is unreachable."))
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(dispatch_id)
        self.assertEqual(status["host_status"], "unreachable")
        self.assertIn("not progress", status["host_note"])
        self.assertIsNone(status["last_contact_at"])
        self.assertIn("live refresh unavailable", status["refresh_note"])

    def test_historical_rows_keep_timing_null_and_read_as_unknown(self):
        _insert(self.db_path, "e" * 32, surface="ide", status="completed", answer="old report",
                session_id="s-0", conversation_id="c-0", created=100.0)
        status = proxy.lantern_status("e" * 32, refresh=False)
        self.assertIsNone(status["executed_at"])
        self.assertEqual(status["executed_jst"], "unknown")
        self.assertIsNone(status["terminal_observed_at"])
        self.assertEqual(status["terminal_observed_jst"], "unknown")
        self.assertIsNone(status["last_contact_at"])
        self.assertIsNone(status["last_activity"])
        self.assertEqual(status["host_status"], "settled")

    def test_status_text_shows_jst_times_and_host_state_on_one_line(self):
        dispatch_id = self._ide()
        self.registry.note_contact(dispatch_id, activity="long\nrunning\nactivity")
        text = proxy.dispatch_status_text()
        lines = text.splitlines()
        self.assertEqual(len(lines), 3)  # header + one record line + footer
        self.assertIn("host=contacted", lines[1])
        self.assertIn("created=", lines[1])
        self.assertIn("JST", lines[1])
        self.assertIn("ws=unreported", lines[1])
        self.assertIn("activity=long running activity", lines[1])

    def test_status_text_shows_observed_and_executed_once_terminal(self):
        dispatch_id = self._ide()
        self.registry.update(dispatch_id, status="completed", answer="done",
                             executed_at=1_700_000_000.0)
        lines = proxy.dispatch_status_text().splitlines()
        self.assertEqual(len(lines), 3)
        self.assertIn("host=settled", lines[1])
        self.assertIn("observed=", lines[1])
        self.assertIn("executed=", lines[1])


class AuxiliaryGuardTests(unittest.TestCase):
    """A chat turn keeps Mercury's tools even when its card offers none of its own."""

    def _capture(self, payload):
        seen = {}

        def fake_upstream(body):
            seen.update(body)
            return {"choices": [{"message": {"content": "ok"}}]}

        with patch.object(proxy, "_upstream", side_effect=fake_upstream):
            proxy.run_chat(payload)
        return seen

    def test_tool_free_chat_turn_still_gets_mercury_tools(self):
        seen = self._capture({
            "model": "m",
            "messages": [{"role": "system", "content": "You are a card."},
                         {"role": "user", "content": "status?"}],
        })
        names = {tool["function"]["name"] for tool in seen["tools"]}
        self.assertIn("lantern_worker_status", names)
        self.assertIn("lantern_worker_result", names)
        self.assertIn("lantern_worker_dispatches", names)
        self.assertIn(proxy.MERCURY_PROMPT, seen["messages"][0]["content"])

    def test_auxiliary_completions_still_pass_through_untouched(self):
        summary = self._capture({
            "model": "m",
            "messages": [{"role": "system",
                          "content": "You maintain a running summary of a conversation to save context."},
                         {"role": "user", "content": "user: hi"}],
        })
        self.assertNotIn("tools", summary)
        self.assertNotIn(proxy.MERCURY_PROMPT, summary["messages"][0]["content"])

        writer = self._capture({
            "model": "m",
            "messages": [{"role": "system",
                          "content": "Extract durable memory claims supported by the supplied conversation."},
                         {"role": "user", "content": "{}"}],
        })
        self.assertNotIn("tools", writer)

        packing = self._capture({
            "model": "m", "max_tokens": 3000,
            "messages": [{"role": "system", "content": "Group related memory records for retrieval."},
                         {"role": "user", "content": "records"}],
        })
        self.assertNotIn("tools", packing)


class FakeCores:
    def resolve_selected(self, scope, *, key=None):
        if scope == "worker":
            return {"id": "worker-card-1", "name": "Worker Core", "provider": "openai-compatible",
                    "cli": "oh-my-pi", "model": "m"}
        if scope == "local":
            return {"id": "local-card-1", "name": "Local Core", "runtimeId": "r1", "cli": "r1",
                    "provider": "configured"}
        raise AssertionError(scope)


class FakeClient:
    def personal_ai(self, timeout=None):
        return {"id": "mind-1", "name": "Hermes"}

    def request(self, method, path, body=None, timeout=None):
        if "/events?after=" in path:
            return {"events": [], "cursor": 0, "status": "running"}
        raise AssertionError(path)


class StatusCommandTests(unittest.IsolatedAsyncioTestCase):
    """`/status` reports delegated dispatches without depending on a worker."""

    def make_runner(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        workspace = root / "workspace"
        workspace.mkdir()
        registry = proxy.Dispatches(root / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", registry)
        patcher.start()
        self.addCleanup(patcher.stop)
        config = {
            "state_db": str(root / "state.sqlite3"),
            "personal_root": str(root / "unused"),
            "personal_port": 8877,
            "local_workspace_path": str(workspace),
            "local_workspace_id": "w1",
        }
        service = MercuryTaskService(config, client=FakeClient(), cores=FakeCores())
        service.ensure_watcher = lambda *args, **kwargs: None

        class Adapter:
            def __init__(self):
                self.sent = []

            async def send(self, chat_id, content, reply_to=None, metadata=None, **kw):
                self.sent.append(content)

        class Runner:
            def __init__(self):
                self.adapter = Adapter()
                self._mercury_task_service = service

            def _delivery_adapter_for(self, source):
                return self.adapter

        return Runner(), service, registry

    def source(self):
        return SimpleNamespace(platform="discord", chat_id="c", thread_id=None,
                               user_id="u", message_id="m")

    def status_event(self):
        return SimpleNamespace(text="/status", media_urls=[], media_types=[],
                               media_filenames=[], message_id="t")

    async def test_chat_mode_status_includes_delegated_tasks(self):
        runner, _, registry = self.make_runner()
        dispatch_id = registry.create(surface="workbench", message="review the lantern line")
        registry.update(dispatch_id, status="completed", answer='{"outcome": "succeeded"}')
        with patch.object(proxy.WORKER, "request",
                          side_effect=AssertionError("/status must not touch a worker")):
            reply = await handle_mercury_inbound(runner, self.status_event(), self.source(), False)
        self.assertIn("No task selected", reply)
        self.assertIn("Delegated tasks", reply)
        self.assertIn(dispatch_id, reply)
        self.assertIn("lantern_worker_result", reply)

    async def test_active_local_task_status_includes_delegated_tasks(self):
        runner, service, registry = self.make_runner()
        thread_key = _thread_key(self.source())
        task = service.store.create_task(
            thread_key=thread_key, objective="Read probe", agreed_scope="read only",
            completion_criteria="report token", originating_conversation_id="conv",
            authorization_reference="auth", workspace_id="w1", runtime_id="r1",
        )
        service.store.update(task["task_id"], state="LOCAL_TASK_ACTIVE",
                             session_id="session-1", task_conversation_id="conv-native-1")
        dispatch_id = registry.create(surface="ide", message="delegated while local task runs")
        reply = await handle_mercury_inbound(runner, self.status_event(), self.source(), False)
        self.assertIn("Read probe", reply)
        self.assertIn("Delegated tasks", reply)
        self.assertIn(dispatch_id, reply)


class CapabilityValidationTests(unittest.TestCase):
    """A dispatch is admitted for the target named, or refused with what it can do."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = proxy.Dispatches(Path(tmp.name) / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", self.registry)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.host = FakeWorkerHost()
        for target, value in (("WORKER", self.host), ("SURFACES", proxy.Surfaces(self.host)),
                              ("_resolve_worker_card", lambda core=None: CARD)):
            patcher = patch.object(proxy, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _settle(self, dispatch_id, timeout=5.0):
        """Wait out the workbench route's background thread before teardown.

        The synchronous card chat runs in its own thread, so a test that starts
        one must not tear the registry down while that thread still writes.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            record = self.registry.get(dispatch_id)
            if record["status"] != "running":
                return record
            time.sleep(0.01)
        self.fail("the workbench dispatch never left the running state")

    def test_workbench_refuses_repository_shell_and_git_work_before_any_inference(self):
        for capability in ("repository_edit", "shell", "git"):
            with self.subTest(capability=capability):
                result = proxy.lantern_start("Do the work", surface="workbench", requires=[capability])
                self.assertNotIn("dispatch_id", result)
                self.assertEqual(result["surface"], "workbench")
                self.assertEqual(result["missing"], [capability])
                self.assertEqual(result["capabilities"], ["research"])
                self.assertIn(f"workbench surface cannot {capability}", result["error"])
                self.assertIn("Nothing was started", result["error"])
        # Nothing was created and no worker was ever asked to run a turn.
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(self.host.questions, [])
        self.assertEqual(self.host.started(), [])

    def test_explicitly_capable_targets_are_admitted(self):
        ide = proxy.lantern_start("Edit the repository", surface="ide",
                                  requires=["repository_edit", "shell", "git"])
        self.assertEqual(ide["surface"], "ide")
        self.assertEqual(self.registry.get(ide["dispatch_id"])["surface"], "ide")
        self.assertEqual(len(self.host.started()), 1)

        workbench = proxy.lantern_start("Read the design notes", surface="workbench", requires=["research"])
        self.assertEqual(workbench["surface"], "workbench")
        settled = self._settle(workbench["dispatch_id"])
        self.assertEqual(settled["surface"], "workbench")
        self.assertEqual(settled["status"], "completed")
        self.assertEqual(settled["answer"], "ok")

    def test_refusal_never_reroutes_to_another_surface(self):
        result = proxy.lantern_start("Edit the repository", surface="workbench", requires=["repository_edit"])
        self.assertIn("error", result)
        self.assertNotIn("dispatch_id", result)
        self.assertEqual(self.registry.list(), [])
        # The caller's surface is reported back, and no other target was started.
        self.assertEqual(result["surface"], "workbench")
        self.assertEqual(self.host.started(), [])
        self.assertEqual(self.host.questions, [])

    def test_ide_refused_when_the_workspace_or_runtime_is_not_available(self):
        ungranted = FakeWorkerHost(workspaces=[{"id": "other", "name": "Other"}])
        with patch.object(proxy, "SURFACES", proxy.Surfaces(ungranted)):
            result = proxy.lantern_start("Edit the repository", surface="ide", requires=["repository_edit"])
        self.assertEqual(result["missing"], ["repository_edit"])
        self.assertIn("not granted", result["note"])
        self.assertEqual(result["capabilities"], [])

        unavailable = FakeWorkerHost(runtimes=[{"id": "oh-my-pi", "name": "oh-my-pi", "available": False}])
        with patch.object(proxy, "SURFACES", proxy.Surfaces(unavailable)):
            result = proxy.lantern_start("Edit the repository", surface="ide", requires=["repository_edit"])
        self.assertEqual(result["capabilities"], [])
        self.assertIn("unavailable", result["note"])
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(self.host.started(), [])

    def test_capability_declaration_is_required_and_closed(self):
        missing = proxy.lantern_start("Do the work", surface="workbench")
        self.assertIn("requires", missing["error"])
        unknown = proxy.lantern_start("Do the work", surface="workbench", requires=["telepathy"])
        self.assertIn("Unknown required capability", unknown["error"])
        self.assertNotIn("dispatch_id", unknown)
        self.assertEqual(self.registry.list(), [])

    def test_the_declared_schema_requires_the_surface(self):
        schema = next(t for t in TOOLS if t["function"]["name"] == "lantern_worker_start")
        parameters = schema["function"]["parameters"]
        self.assertIn("surface", parameters["required"])
        self.assertEqual(parameters["properties"]["surface"]["enum"], ["workbench", "ide"])

    def test_a_request_without_a_named_surface_is_refused_and_starts_nothing(self):
        for surface in (None, "", "  ", "deck"):
            with self.subTest(surface=surface):
                result = proxy.lantern_start("Do the work", surface=surface, requires=["research"])
                self.assertEqual(result["error"], "surface is required: name workbench or ide")
                self.assertNotIn("dispatch_id", result)
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(self.host.questions, [])
        self.assertEqual(self.host.started(), [])
        self.assertEqual(self.host.paths, [])

    def test_the_tool_boundary_refuses_a_start_that_omits_surface(self):
        result = json.loads(proxy._run_internal_tool(
            "lantern_worker_start", {"message": "Do the work", "requires": ["research"]}))
        self.assertEqual(result["error"], "surface is required: name workbench or ide")
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(self.host.paths, [])

    def test_surface_report_comes_from_control_room_configuration(self):
        report = proxy.lantern_surfaces()
        surfaces = {row["surface"]: row for row in report["surfaces"]}
        self.assertEqual(surfaces["workbench"]["capabilities"], ["research"])
        self.assertEqual(surfaces["ide"]["capabilities"],
                         ["research", "repository_edit", "shell", "git"])
        self.assertEqual(surfaces["ide"]["workspace"]["id"], proxy.WORKER_WORKSPACE)
        self.assertEqual(surfaces["ide"]["core"]["name"], CARD["name"])
        self.assertEqual(report["required_capabilities"], list(proxy.REQUIRED_CAPABILITIES))

        with patch.object(proxy, "SURFACES", proxy.Surfaces(FakeWorkerHost(workspaces=[]))):
            report = json.loads(proxy._run_internal_tool("lantern_worker_surfaces", {}))
        surfaces = {row["surface"]: row for row in report["surfaces"]}
        self.assertEqual(surfaces["ide"]["capabilities"], [])
        self.assertIn("not granted", surfaces["ide"]["note"])


class ResultCaptureTests(unittest.TestCase):
    """The stored artefact is the worker's whole report, captured before presentation."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = proxy.Dispatches(Path(tmp.name) / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", self.registry)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.dispatch_id = self.registry.create(surface="ide", message="long assignment",
                                                session_id="s-1", conversation_id="c-1")

    def test_long_report_round_trips_byte_identically_through_pagination(self):
        report = _long_report()
        self.assertGreater(len(report), proxy.MAX_RESULT_PAGE * 2)
        host = FakeWorkerHost(turns={("c-1", "s-1"): {"state": "complete", "answer": report, "error": None}})
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(self.dispatch_id)
            stored = self.registry.get(self.dispatch_id)["answer"]
            self.assertEqual(stored.encode("utf-8"), report.encode("utf-8"))
            self.assertEqual(status["status"], "completed")
            self.assertEqual(status["execution"], "succeeded")
            self.assertEqual(status["assignment"], "succeeded")
            self.assertEqual(status["result_length"], len(report))
            # The inline view is a bounded presentation of the stored whole.
            self.assertEqual(status["answer"], report[:proxy.MAX_RESULT_PAGE])
            self.assertTrue(status["answer_truncated"])

            pages, offset = [], 0
            while True:
                raw = proxy._run_internal_tool("lantern_worker_result",
                                               {"dispatch_id": self.dispatch_id, "offset": offset})
                self.assertLess(len(raw), proxy.MAX_TOOL_RESULT)
                self.assertNotIn("[truncated]", raw)
                page = json.loads(raw)
                self.assertEqual(page["total_length"], len(report))
                pages.append(page["text"])
                if not page["has_more"]:
                    break
                offset = page["offset"] + page["length"]
        self.assertGreaterEqual(len(pages), 3)
        self.assertEqual("".join(pages), report)

    def test_running_turn_is_never_captured_as_the_result(self):
        host = FakeWorkerHost(turns={("c-1", "s-1"): {"state": "running", "answer": "half a sen",
                                                      "error": None}})
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(self.dispatch_id)
        self.assertEqual(status["status"], "running")
        self.assertIsNone(self.registry.get(self.dispatch_id)["answer"])
        self.assertEqual(status["result_length"], 0)
        self.assertFalse(status["result_available"])
        self.assertIn("still running", status["refresh_note"])
        self.assertEqual(proxy.lantern_result(self.dispatch_id)["total_length"], 0)
        # The event stream is never the source: only Control Room's turn row is.
        self.assertNotIn("/events", "".join(path for _, path in host.paths))

    def test_turn_row_missing_or_unreachable_is_a_note_not_a_failure(self):
        host = FakeWorkerHost()
        with patch.object(proxy.WORKER, "turn", host.turn):
            absent = proxy.lantern_status(self.dispatch_id)
        self.assertEqual(absent["id"], self.dispatch_id)
        self.assertEqual(absent["status"], "running")
        self.assertIn("no record of this turn", absent["refresh_note"])

        busy = FakeWorkerHost(turn_failure=ControlRoomError(409, "The IDE workspace is occupied."))
        with patch.object(proxy.WORKER, "turn", busy.turn):
            occupied = proxy.lantern_status(self.dispatch_id)
        self.assertEqual(occupied["status"], "running")
        self.assertIsNone(occupied.get("error"))
        self.assertIn("live refresh unavailable", occupied["refresh_note"])

    def test_finished_dispatch_is_reconciled_with_the_whole_turn_row(self):
        report = _long_report()
        # What the old event-stream capture stored: the report's tail, its head
        # dropped by the 256-event window — the historical 7be0301 row's shape.
        self.registry.update(self.dispatch_id, status="completed", answer=report[1000:])
        host = FakeWorkerHost(turns={("c-1", "s-1"): {"state": "complete", "answer": report, "error": None}})
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(self.dispatch_id)
            stored = self.registry.get(self.dispatch_id)["answer"]
            fetched = proxy.lantern_result(self.dispatch_id)
        self.assertEqual(stored.encode("utf-8"), report.encode("utf-8"))
        self.assertEqual(status["status"], "completed")
        self.assertEqual(status["assignment"], "succeeded")
        self.assertEqual(fetched["total_length"], len(report))
        self.assertEqual(fetched["text"].encode("utf-8"),
                         report[:proxy.MAX_RESULT_PAGE].encode("utf-8"))

    def test_finished_dispatch_read_survives_an_unreachable_host(self):
        self.registry.update(self.dispatch_id, status="completed", answer="stored report")
        busy = FakeWorkerHost(turn_failure=ControlRoomError(503, "Control Room is unreachable."))
        with patch.object(proxy.WORKER, "turn", busy.turn):
            status = proxy.lantern_status(self.dispatch_id)
        self.assertEqual(status["status"], "completed")
        self.assertEqual(status["answer"], "stored report")
        self.assertIn("live refresh unavailable", status["refresh_note"])
        # List and paginated result stay registry-only reads.
        with patch.object(proxy.WORKER, "turn",
                          side_effect=AssertionError("a registry read must not touch the host")):
            self.assertEqual(proxy.lantern_dispatches()["count"], 1)
            self.assertEqual(proxy.lantern_result(self.dispatch_id)["text"], "stored report")

    def test_historical_queries_stay_available_while_a_turn_runs(self):
        historical = self.registry.create(surface="ide", message="older task",
                                          session_id="s-0", conversation_id="c-0")
        self.registry.update(historical, status="completed", answer=_long_report())
        busy = FakeWorkerHost(turn_failure=ControlRoomError(409, "The IDE workspace is occupied."))
        with patch.object(proxy.WORKER, "turn", busy.turn), \
             patch.object(proxy, "_resolve_worker_card", return_value=CARD), \
             patch.object(proxy, "SURFACES", proxy.Surfaces(busy)):
            listing = proxy.lantern_dispatches()
            active = proxy.lantern_status(self.dispatch_id)
            done = proxy.lantern_status(historical)
            page = proxy.lantern_result(historical, offset=0, length=1000)
            report = proxy.lantern_surfaces()
        self.assertEqual(listing["count"], 2)
        self.assertEqual(active["status"], "running")
        self.assertEqual(done["status"], "completed")
        self.assertEqual(page["total_length"], len(_long_report()))
        self.assertEqual({row["surface"] for row in report["surfaces"]}, {"workbench", "ide"})


class OutcomeMarkerTests(unittest.TestCase):
    """A finished turn is never read as a successful assignment."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = proxy.Dispatches(Path(tmp.name) / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", self.registry)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_new_dispatch_instructs_the_worker_to_end_with_the_marker(self):
        host = FakeWorkerHost()
        with patch.object(proxy, "WORKER", host), \
             patch.object(proxy, "SURFACES", proxy.Surfaces(host)), \
             patch.object(proxy, "_resolve_worker_card", lambda core=None: CARD):
            started = proxy.lantern_start("Fix the parser", surface="ide", requires=["repository_edit"])
            question = self.registry.get(started["dispatch_id"])["message"]
        self.assertEqual(question, host.questions[0])
        self.assertIn("Outcome: success", question)
        self.assertIn("Outcome: failed", question)

    def test_marker_distinguishes_success_failure_and_no_report(self):
        cases = {
            "Done.\n\nOutcome: success": ("succeeded", "succeeded"),
            "Outcome: failed - no evidence found": ("succeeded", "failed"),
            "Here is a plain report with no marker.": ("succeeded", "unreported"),
        }
        for answer, (execution, assignment) in cases.items():
            with self.subTest(answer=answer):
                dispatch_id = self.registry.create(surface="workbench", message="commissioned work")
                self.registry.update(dispatch_id, status="completed", answer=answer)
                status = proxy.lantern_status(dispatch_id)
                self.assertEqual(status["execution"], execution)
                self.assertEqual(status["assignment"], assignment)
                # The marker line stays part of the stored report.
                self.assertEqual(self.registry.get(dispatch_id)["answer"], answer)

    def test_captured_turn_report_keeps_its_marker_for_the_registry(self):
        dispatch_id = self.registry.create(surface="ide", message="commissioned work",
                                           session_id="s-1", conversation_id="c-1")
        host = FakeWorkerHost(turns={("c-1", "s-1"): {
            "state": "complete", "answer": "Worked through it.\n\nOutcome: failed - two tests still red",
            "error": None}})
        with patch.object(proxy.WORKER, "turn", host.turn):
            status = proxy.lantern_status(dispatch_id)
        self.assertEqual(status["execution"], "succeeded")
        self.assertEqual(status["assignment"], "failed")
        self.assertIn("two tests still red", self.registry.get(dispatch_id)["answer"])


class WorkspaceSelectionTests(unittest.TestCase):
    """An IDE dispatch may name the workspace it runs in; the choice is validated or refused.

    The granted set is read from Control Room at call time, so the same workspace may be
    named by its exact id or its exact name — and nothing else is ever substituted.
    """

    # The three workspaces Control Room granted in the observed deployment, by id and name.
    CONTROL_ROOM = {"id": "d568a805f6db99783c068393", "name": "Control-Room"}
    MERCURY = {"id": "0720230b2835776086d526ca", "name": "mercury"}
    SANCTUARY = {"id": "9e3cdbc3392e109be211035a", "name": "Sanctuary"}
    GRANTED = [CONTROL_ROOM, MERCURY, SANCTUARY]

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = proxy.Dispatches(Path(tmp.name) / "dispatch.sqlite3")
        patcher = patch.object(proxy, "DISPATCHES", self.registry)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.host = FakeWorkerHost(workspaces=list(self.GRANTED))
        for target, value in (("WORKER", self.host), ("SURFACES", proxy.Surfaces(self.host)),
                              ("_resolve_worker_card", lambda core=None: CARD)):
            patcher = patch.object(proxy, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _start(self, workspace=None, requires=("repository_edit",)):
        return proxy.lantern_start("Edit the repository", surface="ide",
                                  requires=list(requires), workspace=workspace)

    def test_selection_by_exact_name_and_id_runs_there_and_is_recorded(self):
        named = self._start(self.SANCTUARY["name"])
        self.assertEqual(named["workspace"], {"id": self.SANCTUARY["id"], "name": self.SANCTUARY["name"]})
        self.assertEqual(self.host.bodies[-1]["workspaceId"], self.SANCTUARY["id"])
        record = self.registry.get(named["dispatch_id"])
        self.assertEqual(record["workspace_id"], self.SANCTUARY["id"])
        self.assertEqual(record["workspace_name"], self.SANCTUARY["name"])

        by_id = self._start(self.MERCURY["id"])
        self.assertEqual(self.host.bodies[-1]["workspaceId"], self.MERCURY["id"])
        record = self.registry.get(by_id["dispatch_id"])
        self.assertEqual((record["workspace_id"], record["workspace_name"]),
                         (self.MERCURY["id"], self.MERCURY["name"]))

        # Both are exposed by the listing and by single-dispatch status.
        listing = {row["id"]: row["workspace"] for row in proxy.lantern_dispatches()["dispatches"]}
        self.assertEqual(listing[by_id["dispatch_id"]], {"id": self.MERCURY["id"], "name": "mercury"})
        self.assertEqual(proxy.lantern_status(by_id["dispatch_id"], refresh=False)["workspace"],
                         {"id": self.MERCURY["id"], "name": "mercury"})
        self.assertEqual(proxy.lantern_result(by_id["dispatch_id"])["workspace"],
                         {"id": self.MERCURY["id"], "name": "mercury"})

    def test_unknown_selection_is_refused_with_the_granted_list_and_never_substituted(self):
        for value in ("nope", "merc"):  # prefixes are not accepted
            with self.subTest(value=value):
                result = self._start(value)
                self.assertIn("error", result)
                self.assertNotIn("dispatch_id", result)
                self.assertEqual(result["granted_workspaces"], self.GRANTED)
                self.assertIn(self.CONTROL_ROOM["id"], result["error"] + json.dumps(result))
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(self.host.started(), [])
        self.assertEqual(self.host.bodies, [])

    def test_ambiguous_name_is_refused_with_candidates(self):
        twin = {"id": "ws-twin", "name": "mercury"}
        host = FakeWorkerHost(workspaces=list(self.GRANTED) + [twin])
        with patch.object(proxy, "WORKER", host), patch.object(proxy, "SURFACES", proxy.Surfaces(host)):
            result = self._start("mercury")
        self.assertIn("Ambiguous", result["error"])
        self.assertEqual({row["id"] for row in result["candidates"]},
                         {self.MERCURY["id"], "ws-twin"})
        self.assertEqual(result["granted_workspaces"], list(self.GRANTED) + [twin])
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(host.started(), [])

    def test_selection_on_a_surface_with_no_workspace_is_refused(self):
        result = proxy.lantern_start("Read the notes", surface="workbench", requires=["research"],
                                     workspace=self.MERCURY["name"])
        self.assertIn("no workspace", result["error"])
        self.assertNotIn("dispatch_id", result)
        self.assertEqual(result["granted_workspaces"], self.GRANTED)
        self.assertEqual(self.registry.list(), [])
        self.assertEqual(self.host.questions, [])

    def test_capability_mismatch_with_a_selection_is_refused_not_substituted(self):
        unavailable = FakeWorkerHost(workspaces=list(self.GRANTED),
                                     runtimes=[{"id": "oh-my-pi", "name": "oh-my-pi", "available": False}])
        with patch.object(proxy, "SURFACES", proxy.Surfaces(unavailable)):
            result = self._start(self.CONTROL_ROOM["name"])
        self.assertEqual(result["missing"], ["repository_edit"])
        # The refusal reports the target the caller chose, never the bound workspace.
        self.assertEqual(result["workspace"], self.CONTROL_ROOM)
        self.assertIn("unavailable", result["note"])
        self.assertEqual(result["granted_workspaces"], self.GRANTED)
        self.assertNotIn("dispatch_id", result)
        self.assertEqual(unavailable.started(), [])
        self.assertEqual(self.registry.list(), [])

    def test_no_selection_keeps_the_bound_workspace_and_names_it(self):
        host = FakeWorkerHost()  # grants only the bound workspace
        with patch.object(proxy, "WORKER", host), patch.object(proxy, "SURFACES", proxy.Surfaces(host)):
            started = self._start(None)
        self.assertEqual(host.bodies[0]["workspaceId"], proxy.WORKER_WORKSPACE)
        record = self.registry.get(started["dispatch_id"])
        self.assertEqual(record["workspace_id"], proxy.WORKER_WORKSPACE)
        self.assertEqual(record["workspace_name"], "mercury")

    def test_the_tool_plumbs_the_selection_and_enumerates_the_granted_set(self):
        surfaces = json.loads(proxy._run_internal_tool("lantern_worker_surfaces", {}))
        self.assertEqual(surfaces["workspaces"], self.GRANTED)
        self.assertEqual(surfaces["bound_workspace"], proxy.WORKER_WORKSPACE)
        started = json.loads(proxy._run_internal_tool("lantern_worker_start", {
            "message": "Edit the repository", "surface": "ide",
            "requires": ["repository_edit"], "workspace": self.CONTROL_ROOM["id"]}))
        self.assertEqual(self.host.bodies[-1]["workspaceId"], self.CONTROL_ROOM["id"])
        self.assertEqual(self.registry.get(started["dispatch_id"])["workspace_name"], "Control-Room")

    def test_workspace_stays_visible_while_the_worker_is_busy(self):
        busy = FakeWorkerHost(workspaces=list(self.GRANTED),
                              turn_failure=ControlRoomError(409, "The IDE workspace is occupied."))
        with patch.object(proxy, "WORKER", busy), patch.object(proxy, "SURFACES", proxy.Surfaces(busy)):
            started = self._start(self.CONTROL_ROOM["name"])
            status = proxy.lantern_status(started["dispatch_id"])
        self.assertIn("live refresh unavailable", status["refresh_note"])
        self.assertEqual(status["workspace"], {"id": self.CONTROL_ROOM["id"], "name": "Control-Room"})


class WorkspacePersistenceTests(unittest.TestCase):
    """The registry change is additive on an existing database; old rows stay unassigned."""

    def test_legacy_rows_read_as_unassigned_and_are_never_back_filled(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db_path = Path(tmp.name) / "dispatch.sqlite3"
        registry = proxy.Dispatches(db_path)
        _insert(db_path, "e" * 32, surface="ide", status="completed", message="old task")
        record = registry.get("e" * 32)
        self.assertIsNone(record["workspace_id"])
        self.assertIsNone(record["workspace_name"])
        with patch.object(proxy, "DISPATCHES", registry):
            brief = proxy.lantern_dispatches()["dispatches"][0]
            status = proxy.lantern_status("e" * 32, refresh=False)
            text = proxy.dispatch_status_text()
        self.assertIsNone(brief["workspace"])
        self.assertIsNone(status["workspace"])
        self.assertIn("ws=unreported", text)

    def test_existing_database_gains_the_columns_without_losing_rows(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db_path = Path(tmp.name) / "legacy.sqlite3"
        with sqlite3.connect(db_path) as db:  # the pre-change schema, without workspace columns
            db.execute("""CREATE TABLE dispatches(
                id TEXT PRIMARY KEY, surface TEXT NOT NULL, status TEXT NOT NULL,
                worker_mind TEXT, conversation_id TEXT, session_id TEXT,
                message TEXT, answer TEXT, error TEXT, created REAL, updated REAL, core_id TEXT)""")
            db.execute("INSERT INTO dispatches(id,surface,status,message,created,updated,core_id) "
                       "VALUES('legacy','ide','completed','kept',1.0,1.0,'core-1')")
        registry = proxy.Dispatches(db_path)
        with registry._connect() as db:
            columns = {row["name"] for row in db.execute("PRAGMA table_info(dispatches)")}
        self.assertLessEqual({"workspace_id", "workspace_name"}, columns)
        legacy = registry.get("legacy")
        self.assertEqual(legacy["message"], "kept")
        self.assertIsNone(legacy["workspace_id"])
        created = registry.create(surface="ide", message="new", workspace_id="ws-1", workspace_name="One")
        self.assertEqual(registry.get(created)["workspace_name"], "One")


if __name__ == "__main__":
    unittest.main()
