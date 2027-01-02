import asyncio
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mercury import activity, gateway, local_tasks
from mercury.control_room import KIND_DRAINING, ControlRoomError
from mercury.local_tasks import (DELIVERY_MAX_ATTEMPTS, RECONCILE_MISSES_BEFORE_FAILURE,
                                 WATCH_NOTICE_AFTER, LocalStore, MercuryTaskService,
                                 _host_is_away, _structured_report)
from mercury.gateway import handle_mercury_inbound, _thread_key


class QueueAdapter:
    """A recording outbound adapter whose send can be rejected the way Discord rejects one."""

    def __init__(self, *, success=True):
        self.sent = []
        self.success = success

    async def send(self, chat_id, content, reply_to=None, metadata=None, **kwargs):
        self.sent.append((chat_id, content, reply_to))
        return SimpleNamespace(success=self.success, message_id="sent" if self.success else None,
                               error=None if self.success else "discord is disconnected")


class ActivityAdapter:
    """An outbound adapter with an editable message: the surface P1's activity rail needs.

    ``send`` returns a numeric message id so the rail edits the one bubble in place rather than
    sending a second; ``edit_message`` records each in-place edit."""

    def __init__(self):
        self.sent = []
        self.edited = []

    async def send(self, chat_id, content, reply_to=None, metadata=None, **kwargs):
        message_id = str(len(self.sent) + 1)
        self.sent.append((chat_id, content, reply_to))
        return SimpleNamespace(success=True, message_id=message_id, error=None)

    async def edit_message(self, chat_id, message_id, content, **kwargs):
        self.edited.append((chat_id, message_id, content))
        return SimpleNamespace(success=True)


async def _noop_async(*args, **kwargs):
    return None


class QueueRunner:
    """The runner the queued recovery path sees.

    A queued row is now dispatched by the shared dispatcher, which reaches the runner for the task
    service, the historical-review service and the completion notifier; the latter two are inert
    here so recovery exercises only the queue and the delivery path."""

    def __init__(self, adapter, service=None):
        self.adapter = adapter
        self._mercury_task_service = service
        self._mercury_review_service = SimpleNamespace(recover=lambda: None,
                                                       pending_request=lambda text: None,
                                                       pending_notice=lambda: None)
        self._mercury_notifier = SimpleNamespace(deliver_receipts=_noop_async,
                                                 bind_requests=_noop_async)

    def _delivery_adapter_for(self, source):
        return self.adapter


class RecordingChat:
    """The turn runner the queued path uses: it counts inference, not sends."""

    def __init__(self, reply="the answer"):
        self.sent = []
        self.reply = reply

    def send(self, thread_key, text, files):
        self.sent.append(text)
        return {"reply": self.reply}

    def record_provenance(self, answer):
        """A diagnostic-only host write (``handle_mercury_event``): nothing to record here."""
        return


def _queue_row(store, queue_id):
    with store._db() as db:
        return dict(db.execute("SELECT * FROM local_task_queue WHERE id=?", (queue_id,)).fetchone())


def _release_delivery_backoff(store, queue_id):
    """Skip the backoff wait the way an elapsed retry would: no production API advances a clock."""
    with store._db() as db:
        db.execute("UPDATE local_task_queue SET delivery_next_at=0 WHERE id=?", (queue_id,))


class FakeCores:
    def resolve_selected(self, scope, *, key=None):
        if scope == "local":
            if key and key != "local-card":
                raise ControlRoomError(400, "Unknown local core card")
            return {"id": "local-card-1", "name": "Local Core", "runtimeId": "r1",
                    "cli": "r1", "provider": "configured"}
        if scope == "worker":
            if key and key != "worker-card":
                raise ControlRoomError(400, "Unknown worker core card")
            return {"id": "worker-card-1", "name": "Worker Core", "model": "m",
                    "provider": "openai-compatible", "cli": "oh-my-pi"}
        raise AssertionError(scope)


class FakeClient:
    def __init__(self):
        self.calls = []
        self.steer_error = None
        self.start_session = "session-1"
        self.events = {"events": [], "cursor": 0, "status": "running"}

    def personal_ai(self, timeout=None):
        return {"id": "mind-1", "name": "Hermes"}

    def turn(self, mind_id, conversation_id, turn_id, timeout=30):
        """The host's own turn row: live unless a test says otherwise (``_recorded_turn_status``)."""
        return {"state": "running"}

    def request(self, method, path, body=None, timeout=None):
        self.calls.append((method, path, body))
        if path.endswith("/native/start"):
            return {"sessionId": self.start_session, "turnId": self.start_session,
                    "conversationId": "conv-native-1"}
        if path.endswith("/steer"):
            if self.steer_error:
                raise self.steer_error
            return {"status": "running", "pending": 1}
        if path.endswith("/ripcord"):
            return {"status": "requested"}
        if path.endswith("/cancel"):
            return {"status": "cancelling"}
        if path.endswith(("/decide", "/answer")):
            return {"status": "running"}
        if "/events?after=" in path:
            return self.events
        if path.endswith("/rollover"):
            return {"ready": True}
        raise AssertionError(path)


class ScriptedClient:
    """A host whose each call is answered by a small script, so one watcher poll at a time can be
    observed. Each script list is consumed one entry per call and its last entry repeats."""

    def __init__(self):
        self.calls = []
        self.events_script = []  # callables: ``(path) -> result`` or raise ``ControlRoomError``
        self.turn_script = []    # callables: ``(mind, conversation, turn) -> row`` or None
        self.polls = 0
        self.turn_reads = 0

    def personal_ai(self, timeout=None):
        return {"id": "mind-1", "name": "Hermes"}

    def turn(self, mind_id, conversation_id, turn_id, timeout=30):
        self.calls.append(("turn", conversation_id, turn_id))
        handler = self.turn_script[min(self.turn_reads, len(self.turn_script) - 1)] \
            if self.turn_script else None
        self.turn_reads += 1
        if handler is None:
            return {"state": "running"}  # the host still records the turn as live
        return handler(mind_id, conversation_id, turn_id)

    def request(self, method, path, body=None, timeout=None):
        self.calls.append((method, path, body))
        if "/events?after=" in path:
            self.polls += 1
            handler = self.events_script[min(self.polls - 1, len(self.events_script) - 1)] \
                if self.events_script else None
            if handler is None:
                return {"events": [], "cursor": 0, "status": "running"}
            return handler(path)
        if path.endswith("/cancel"):
            return {"status": "cancelling"}
        raise AssertionError(path)


class LocalStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = LocalStore(Path(self.tmp.name) / "state.sqlite3")

    def tearDown(self):
        self.tmp.cleanup()

    def test_request_task_state_queue_and_steer(self):
        rid = self.store.record_request("question", "objective", "scope", "criteria")
        pending = self.store.pending_request("question")
        self.assertEqual(pending["id"], rid)
        self.store.consume_request(rid, "thread")
        task = self.store.create_task(
            thread_key="thread", objective="objective", agreed_scope="scope",
            completion_criteria="criteria", originating_conversation_id="conv",
            authorization_reference="auth", workspace_id="w", runtime_id="r",
        )
        self.assertEqual(task["state"], "STARTING_LOCAL_TASK")
        self.assertIsNotNone(self.store.active_task("thread"))
        with self.assertRaises(RuntimeError):
            self.store.create_task(
                thread_key="thread", objective="o", agreed_scope="s", completion_criteria="c",
                originating_conversation_id="conv", authorization_reference="a",
                workspace_id="w", runtime_id="r",
            )
        self.store.update(task["task_id"], state="CHAT", final_status="completed")
        self.assertIsNone(self.store.active_task("thread"))
        queue_id = self.store.enqueue("thread", "queued question", [], "m1", "u1")
        self.assertEqual(self.store.queue_count("thread"), 1)
        self.assertEqual(self.store.queued_head("thread")["id"], queue_id)
        # Exactly once: the claim takes the row, a second claimer gets nothing, and settling a
        # failed turn leaves the queue empty rather than retrying it forever.
        claimed = self.store.claim_queued("thread")
        self.assertEqual(claimed["id"], queue_id)
        self.assertIsNotNone(claimed["started_at"])
        self.assertIsNone(self.store.claim_queued("thread"))
        # A row this process still holds is no stale claim: only a dead host's started row is replayed.
        self.assertEqual(self.store.started_queued("thread"), [])
        self.store.finish_queued(queue_id, error="retry", status="failed")
        self.assertEqual(self.store.queue_count("thread"), 0)
        self.assertEqual(self.store.started_queued("thread"), [])
        steer_id = self.store.add_steer(task["task_id"], "steer text")
        self.assertEqual(self.store.next_steer(task["task_id"])["id"], steer_id)
        self.store.mark_steer(steer_id)
        self.assertIsNone(self.store.next_steer(task["task_id"]))
        self.assertTrue(self.store.claim_completion(task["task_id"]))
        self.assertFalse(self.store.claim_completion(task["task_id"]))

    def test_a_processed_row_left_queued_is_reconciled_and_never_claimed(self):
        """A1: the added ``status`` column defaulted an already-processed row to ``queued``, so a
        later drain could run a settled input again. The upgrade reconciles it, and no claim reads
        a processed row."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "state.sqlite3"
        with sqlite3.connect(path) as db:  # the pre-``status`` schema, one settled and one pending
            db.execute("""CREATE TABLE local_task_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT, thread_key TEXT NOT NULL, text TEXT NOT NULL,
                files_json TEXT, message_id TEXT, user_id TEXT, created_at REAL NOT NULL,
                processed INTEGER NOT NULL DEFAULT 0, error TEXT)""")
            db.execute("INSERT INTO local_task_queue(thread_key,text,created_at,processed) "
                       "VALUES('thread','already run',1.0,1)")
            db.execute("INSERT INTO local_task_queue(thread_key,text,created_at,processed) "
                       "VALUES('thread','never run',2.0,0)")

        store = LocalStore(path)

        with store._db() as db:
            statuses = {row["text"]: row["status"]
                        for row in db.execute("SELECT text, status FROM local_task_queue")}
        self.assertEqual(statuses, {"already run": "done", "never run": "queued"})
        self.assertEqual(store.queued_head("thread")["text"], "never run")
        self.assertEqual(store.claim_queued("thread")["text"], "never run")
        self.assertIsNone(store.claim_queued("thread"))
        self.assertEqual(store.started_queued("thread"), [])

    def test_structured_report_parses_labels(self):
        text = "Done.\n\nOutcome: token local-ok-42\nVerified: read probe.txt\nOutstanding: none"
        parsed = _structured_report(text)
        self.assertEqual(parsed["outcome"], "token local-ok-42")
        self.assertEqual(parsed["verified"], "read probe.txt")
        self.assertEqual(parsed["outstanding"], "none")


class ActivityLineTests(unittest.TestCase):
    """P1: host tool events render through the inherited rail's own formatters."""

    def test_host_names_map_to_the_inherited_rail_and_an_unmapped_one_keeps_its_label(self):
        self.assertIn("Running ls", activity.tool_line("Command", "ls"))
        self.assertIn("Writing mercury/gateway.py", activity.tool_line("File changes",
                                                                       "mercury/gateway.py"))
        self.assertIn("Searching the web", activity.tool_line("Web search", "discord activity"))
        # An unmapped host tool is never dropped: it keeps its own name and detail.
        unmapped = activity.tool_line("zvec_grep_search", "activity rail")
        self.assertIn("zvec_grep_search", unmapped)
        self.assertIn("activity rail", unmapped)

    def test_acp_previews_use_only_display_arguments(self):
        cases = [
            ("skill_view", '{"name":"release","file_path":"notes.md"}', "other",
             "📚 Reading skill release → notes.md"),
            ("Read", '/tmp/main.py\n{"offset":3,"limit":5}', "read", "📖 Reading main.py L3-7"),
            ("Read", "/skills/release/SKILL.md", "read", "📚 Reading skill release"),
            ("Edit", '{"file_path":"main.py","new_string":"private"}', "edit", "🔧 Editing main.py"),
            ("Write", 'new.py\n{"content":"truncated', "edit", "✍️ Writing new.py"),
            ("zvec_grep_search", '{"pattern":"answer"}', "search", "🔎 Searching files for answer"),
            ("Bash", '{"command":"ls","id":"internal"}', "run", "💻 Running ls"),
            ("Other", '{"sessionId":"internal"}', "other", "⚙️ Other"),
        ]
        for name, detail, category, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(activity.tool_line(name, detail, category), expected)

    def test_consecutive_repeats_collapse_and_a_different_line_resets_the_run(self):
        text = activity.append_line("", "Running ls")
        text = activity.append_line(text, "Running ls")
        text = activity.append_line(text, "Running ls")
        self.assertEqual(text, "Running ls (x3)")
        text = activity.append_line(text, "Writing a.py")
        text = activity.append_line(text, "Running ls")  # not consecutive with the run: a new line
        self.assertEqual(text.splitlines(), ["Running ls (x3)", "Writing a.py", "Running ls"])


class ServiceUnitTests(unittest.IsolatedAsyncioTestCase):
    def make_service(self, client=None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        workspace = root / "workspace"
        workspace.mkdir()
        config = {
            "state_db": str(root / "state.sqlite3"),
            "personal_root": str(root / "unused"),
            "personal_port": 8877,
            "local_workspace_path": str(workspace),
            "local_workspace_id": "w1",
        }
        client = client or FakeClient()
        service = MercuryTaskService(config, client=client, cores=FakeCores())
        service.ensure_watcher = lambda *args, **kwargs: None
        return service, client, root

    async def test_validation_start_and_steer_fallback(self):
        service, client, _ = self.make_service()
        service.record_request("origin", "objective", "scope", "criteria")
        request = service.store.pending_request("origin")
        source = SimpleNamespace(platform="discord", chat_id="c", thread_id=None,
                                 user_id="u", message_id="m")
        task = await service.start_requested_task(None, source, "discord|c||u", request, "conv-chat")
        self.assertEqual(task["state"], "HOST_NOTIFY")
        self.assertEqual(task["session_id"], "session-1")
        self.assertEqual(task["task_conversation_id"], "conv-native-1")
        self.assertEqual(task["originating_conversation_id"], "conv-chat")
        self.assertEqual(task["core_id"], "local-card-1")
        start_call = next(call for call in client.calls if call[1].endswith("/native/start"))
        self.assertEqual(start_call[2].get("presetId"), "local-card-1")
        self.assertNotIn("runtimeId", start_call[2])
        self.assertEqual(start_call[2]["continuationOwner"], "host")
        self.assertIsNone(service.store.active_task("discord|c||u"))
        # A caller-owned task accepted before the upgrade retains its fallback.
        service.store.update(task["task_id"], state="LOCAL_TASK_ACTIVE")
        client.steer_error = ControlRoomError(400, "This runtime does not support mid-turn steering.")
        result = await service.steer(None, source, "discord|c||u", "be brief")
        self.assertIn("queued that instruction", result)
        self.assertIsNotNone(service.store.next_steer(task["task_id"]))

    async def test_decide_and_cancel_cleanup(self):
        service, _client, _ = self.make_service()
        task = service.store.create_task(
            thread_key="thread", objective="o", agreed_scope="s", completion_criteria="c",
            originating_conversation_id="conv", authorization_reference="a",
            workspace_id="w1", runtime_id="r1",
        )
        service.store.update(task["task_id"], state="LOCAL_TASK_ACTIVE",
                             session_id="session-1", task_conversation_id="conv-native-1",
                             approval_request_id="req-1", approval_detail="ls")
        result = await service.decide(None, None, "thread", "approve")
        self.assertIn("approved", result)
        self.assertIsNone(service.store.get_task(task["task_id"])["approval_request_id"])

    def _source(self):
        return SimpleNamespace(platform="discord", chat_id="c", thread_id=None,
                               user_id="u", message_id="m")

    async def test_only_a_never_run_row_replays_once_across_two_recoveries(self):
        """A1: one settled row the added ``status`` column left ``queued`` and one that never ran,
        through two boots and an idle drain: only the never-run row executes, exactly once."""
        service, _client, root = self.make_service()
        thread_key = "discord|c||u"
        settled = service.store.enqueue(thread_key, "already run", [], "m1", "u1")
        service.store.claim_queued(thread_key)
        service.store.finish_queued(settled)
        with service.store._db() as db:  # settled, but its added status column still said queued
            db.execute("UPDATE local_task_queue SET status='queued' WHERE id=?", (settled,))
        service.store.enqueue(thread_key, "never run", [], "m2", "u1")

        chat = RecordingChat()
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)
        source = self._source()
        with patch("mercury.gateway.MercuryChat", lambda: chat):
            await service.recover_queued(runner, source, thread_key)
            service.store = LocalStore(root / "state.sqlite3")  # a second boot over the same rows
            await service.recover_queued(runner, source, thread_key)

        self.assertEqual(chat.sent, ["never run"])
        self.assertEqual([text for _c, text, _r in adapter.sent], ["the answer"])
        self.assertEqual(service.store.queue_count(thread_key), 0)

    async def test_a_failed_queued_reply_is_resent_without_rerunning_the_turn(self):
        """A2: a rejected send leaves the STORED reply owed; the retry re-sends it and never runs
        the turn again."""
        service, _client, _root = self.make_service()
        thread_key = "discord|c||u"
        queue_id = service.store.enqueue(thread_key, "queued question", [], "m1", "u1")
        chat = RecordingChat()
        adapter = QueueAdapter(success=False)
        runner = QueueRunner(adapter, service)
        source = self._source()

        with patch("mercury.gateway.MercuryChat", lambda: chat):
            await service.recover_queued(runner, source, thread_key)
            row = _queue_row(service.store, queue_id)
            self.assertEqual(chat.sent, ["queued question"])
            self.assertEqual((row["status"], row["reply"], row["processed"]),
                             ("delivery", "the answer", 0))
            self.assertEqual(row["delivery_attempts"], 1)

            adapter.success = True
            _release_delivery_backoff(service.store, queue_id)
            await service.recover_queued(runner, source, thread_key)

        self.assertEqual(chat.sent, ["queued question"])  # inference ran exactly once
        self.assertEqual([text for _c, text, _r in adapter.sent], ["the answer", "the answer"])
        row = _queue_row(service.store, queue_id)
        self.assertEqual((row["status"], row["processed"]), ("done", 1))

    async def test_a_permanently_failing_queued_reply_retires_after_the_bound(self):
        service, _client, _root = self.make_service()
        thread_key = "discord|c||u"
        queue_id = service.store.enqueue(thread_key, "queued question", [], "m1", "u1")
        chat = RecordingChat()
        adapter = QueueAdapter(success=False)
        runner = QueueRunner(adapter, service)
        source = self._source()

        with patch("mercury.gateway.MercuryChat", lambda: chat):
            for _ in range(DELIVERY_MAX_ATTEMPTS):
                _release_delivery_backoff(service.store, queue_id)
                await service.recover_queued(runner, source, thread_key)

            self.assertEqual(len(adapter.sent), DELIVERY_MAX_ATTEMPTS)
            row = _queue_row(service.store, queue_id)
            self.assertEqual((row["status"], row["processed"]), ("failed", 1))
            self.assertEqual(row["reply"], "the answer")  # kept for an explicit recovery

            await service.recover_queued(runner, source, thread_key)  # never sent again

        self.assertEqual(chat.sent, ["queued question"])
        self.assertEqual(len(adapter.sent), DELIVERY_MAX_ATTEMPTS)

    async def test_a_completion_notice_that_fails_keeps_the_task_finalizing(self):
        """A2: a rejected completion notice must not return the task to chat as if it were sent."""
        service, _client, _root = self.make_service()
        task = service.store.create_task(
            thread_key="thread", objective="o", agreed_scope="s", completion_criteria="c",
            originating_conversation_id="conv", authorization_reference="a",
            workspace_id="w1", runtime_id="r1")
        service.store.update(task["task_id"], state="FINALIZING_LOCAL_TASK", final_status="completed")
        adapter = QueueAdapter(success=False)
        runner = QueueRunner(adapter, service)
        source = self._source()

        async def _no_replay(runner, source, thread_key):
            return

        service.recover_queued = _no_replay

        await service._finalize(runner, source, task["task_id"])
        row = service.store.get_task(task["task_id"])
        self.assertEqual((row["state"], row["completion_sent"]), ("FINALIZING_LOCAL_TASK", 0))

        adapter.success = True
        await service._finalize(runner, source, task["task_id"])
        self.assertEqual(service.store.get_task(task["task_id"])["state"], "CHAT")
        self.assertEqual(len(adapter.sent), 2)


class GatewayCommandUnitTests(unittest.IsolatedAsyncioTestCase):
    def make_runner(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        workspace = root / "workspace"
        workspace.mkdir()
        config = {
            "state_db": str(root / "state.sqlite3"),
            "personal_root": str(root / "unused"),
            "personal_port": 8877,
            "local_workspace_path": str(workspace),
            "local_workspace_id": "w1",
        }
        client = FakeClient()
        service = MercuryTaskService(config, client=client, cores=FakeCores())
        service.ensure_watcher = lambda *args, **kwargs: None

        class Adapter:
            def __init__(self): self.sent = []
            async def send(self, chat_id, content, reply_to=None, metadata=None, **kw):
                self.sent.append(content)

        class Runner:
            def __init__(self):
                self.adapter = Adapter()
                self._mercury_task_service = service
            def _delivery_adapter_for(self, source):
                return self.adapter

        return Runner(), service, client

    def source(self):
        return SimpleNamespace(platform="discord", chat_id="c", thread_id=None,
                               user_id="u", message_id="m")

    async def test_chat_mode_commands_do_not_reach_native_or_chat(self):
        runner, _service, _ = self.make_runner()
        event = SimpleNamespace(text="/status", media_urls=[], media_types=[],
                                media_filenames=[], message_id="m")
        with patch("mercury.gateway.MercuryChat") as chat:
            reply = await handle_mercury_inbound(runner, event, self.source(), False)
        self.assertIn("No task selected", reply)
        chat.assert_not_called()

    async def test_active_task_queues_ordinary_messages_and_answers_commands(self):
        runner, service, _client = self.make_runner()
        task = service.store.create_task(
            thread_key=_thread_key(self.source()), objective="Read probe", agreed_scope="read only",
            completion_criteria="report token", originating_conversation_id="conv",
            authorization_reference="auth", workspace_id="w1", runtime_id="r1",
        )
        service.store.update(task["task_id"], state="LOCAL_TASK_ACTIVE",
                             session_id="session-1", task_conversation_id="conv-native-1")
        event = SimpleNamespace(text="An unrelated chat message", media_urls=[], media_types=[],
                                media_filenames=[], message_id="q")
        with patch("mercury.gateway.MercuryChat") as chat:
            reply = await handle_mercury_inbound(runner, event, self.source(), False)
        self.assertIn("Queued", reply)
        self.assertEqual(service.store.queue_count(_thread_key(self.source())), 1)
        chat.assert_not_called()
        steer = SimpleNamespace(text="/steer be brief", media_urls=[], media_types=[],
                                media_filenames=[], message_id="s")
        self.assertIn("Steer sent", await handle_mercury_inbound(runner, steer, self.source(), False))
        status = SimpleNamespace(text="/status", media_urls=[], media_types=[],
                                 media_filenames=[], message_id="t")
        reply = await handle_mercury_inbound(runner, status, self.source(), False)
        self.assertIn("Read probe", reply)
        self.assertIn("Queued chat messages: 1", reply)


class LifecycleRecoveryTests(unittest.IsolatedAsyncioTestCase):
    """Task 4: one authoritative host-owned lifecycle.

    A5 — a superseded turn's watcher settles nothing, and a cancellation of a host-owned session is
    a request to the host, not a local settlement. A6 — a host that is away keeps the task ACTIVE
    (reported once, and once on recovery), and a host that answers but has no turn row is reconciled
    before the task is ever failed. A7 — a restart holds every row it cannot deliver, reports (never
    re-runs) a row a dead process started, resumes an accepted task by identity, and lets an accepted
    task own its own queue until it ends.
    """

    def make_service(self, client=None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        workspace = root / "workspace"
        workspace.mkdir()
        config = {
            "state_db": str(root / "state.sqlite3"),
            "personal_root": str(root / "unused"),
            "personal_port": 8877,
            "local_workspace_path": str(workspace),
            "local_workspace_id": "w1",
        }
        service = MercuryTaskService(config, client=client or ScriptedClient(), cores=FakeCores())
        service.ensure_watcher = lambda *args, **kwargs: None
        return service, root

    def _source(self, chat_id="c"):
        return SimpleNamespace(platform="discord", chat_id=chat_id, thread_id=None,
                               user_id="u", message_id="m")

    def _active_task(self, service, thread_key="discord|c||u", **fields):
        task = service.store.create_task(
            thread_key=thread_key, objective="Read probe", agreed_scope="read only",
            completion_criteria="report token", originating_conversation_id="conv",
            authorization_reference="auth", workspace_id="w1", runtime_id="r1")
        active = {"state": "LOCAL_TASK_ACTIVE", "session_id": "s1", "turn_id": "t1",
                  "task_conversation_id": "conv-native-1"}
        active.update(fields)
        service.store.update(task["task_id"], **active)
        return service.store.get_task(task["task_id"])

    def _texts(self, adapter):
        return [content for _chat_id, content, _reply_to in adapter.sent]

    def test_host_is_away_is_silence_not_a_refusal(self):
        for error in (ControlRoomError(503, "unavailable"), ControlRoomError(504, "timeout"),
                      ControlRoomError(500, "boom"),
                      ControlRoomError(409, "draining", kind=KIND_DRAINING)):
            self.assertTrue(_host_is_away(error), error)
        for error in (ControlRoomError(404, "no such turn"), ControlRoomError(400, "bad request"),
                      ControlRoomError(409, "conflict")):
            self.assertFalse(_host_is_away(error), error)

    # -- P1: the activity rail; P3: the host's own answer ------------------------
    async def test_activity_keeps_recent_lines_in_one_message_during_overlapping_publish(self):
        service, _ = self.make_service()
        task = self._active_task(service)
        adapter = ActivityAdapter()
        runner = QueueRunner(adapter, service)
        events = [dict(type="tool", category="read", name="Read", id=str(i),
                       detail=f"/tmp/{i}.txt", cursor=i) for i in range(1, 101)]
        service._apply_events(task, events, 100)
        send = adapter.send

        async def slow_send(*args, **kwargs):
            await asyncio.sleep(0)
            return await send(*args, **kwargs)

        adapter.send = slow_send
        await asyncio.gather(*(service._publish_activity(runner, self._source(), task["task_id"])
                               for _ in range(2)))
        self.assertEqual(len(adapter.sent), 1)
        text = adapter.sent[0][1]
        self.assertLess(len(text), 2000)
        self.assertNotIn("Reading 1.txt", text)
        self.assertTrue(text.endswith("📖 Reading 100.txt"))

    async def test_skill_and_web_activity_share_one_bubble_outside_the_answer(self):
        service, _ = self.make_service()
        adapter = ActivityAdapter()
        runner = QueueRunner(adapter, service)
        chat = RecordingChat()
        event = SimpleNamespace(text="/skill release", media_urls=[], media_types=[], media_filenames=[])
        lookup = {"kind": "search", "label": "release notes", "id": "internal"}
        with patch.object(gateway, "MercuryChat", return_value=chat), \
             patch.object(gateway, "_skill_command", return_value="private instructions"), \
             patch.object(gateway, "_notify_turn_claim", return_value="the answer"), \
             patch.object(chat, "send", return_value={"reply": "the answer",
                          "webActivity": [lookup, lookup]}) as send:
            reply = await gateway._chat_command(runner, event, self._source(), "skill", "release")
        send.assert_called_once()
        self.assertEqual(reply, "the answer")
        self.assertEqual(adapter.sent, [("c", "📚 Reading skill release", None)])
        self.assertEqual(adapter.edited, [("c", "1", "📚 Reading skill release\n"
                                          "🔍 Searching the web for release notes (x2)")])

    async def test_tool_events_drive_one_activity_bubble_edited_in_place(self):
        """P1: host ``phase``/``tool`` events accumulate into one bubble that is edited, not
        re-sent; a repeated tool id renders once; the settled bubble carries the terminal marker."""
        service, _root = self.make_service()
        client = service.client
        task = self._active_task(service)
        adapter = ActivityAdapter()
        runner = QueueRunner(adapter, service)

        def first(_path):
            return {"events": [
                {"type": "phase", "phase": "thinking", "cursor": 1},
                {"type": "tool", "id": "t1", "name": "Command", "detail": "ls",
                 "status": "started", "cursor": 2},
                {"type": "tool", "id": "t1", "name": "Command", "detail": "ls",
                 "status": "completed", "cursor": 3},   # same id: renders nothing
            ], "cursor": 3, "status": "running"}

        def second(_path):
            return {"events": [
                {"type": "tool", "id": "t2", "name": "Command", "detail": "ls",
                 "status": "started", "cursor": 4},     # same line, new id: a repeat run
            ], "cursor": 4, "status": "running"}

        client.events_script.extend([first, second,
                                     lambda _path: {"events": [], "cursor": 4,
                                                    "status": "completed"}])
        with patch.object(local_tasks, "WATCH_POLL_INTERVAL", 0):
            await service._watch(runner, self._source(), task["task_id"])

        # One activity bubble (sent once, then edited) plus the one completion notice.
        self.assertEqual(len(adapter.sent), 2)
        self.assertIn("Running ls", adapter.sent[0][1])
        activity_edits = [content for _chat_id, _message_id, content in adapter.edited]
        self.assertIn("Running ls (x2)", activity_edits[0])          # edited in place, not re-sent
        self.assertEqual(activity_edits[-1], activity.final_line("completed"))

    async def test_the_settled_outcome_is_the_hosts_own_answer(self):
        """P3: completion reads the host turn row's recorded answer, never the narration Mercury
        watched go by."""
        service, _root = self.make_service()
        client = service.client
        task = self._active_task(service)
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)

        def events(_path):
            return {"events": [{"type": "message", "text": "narration delta", "cursor": 5}],
                    "cursor": 5, "status": "completed"}

        client.events_script.append(events)
        client.turn_script.append(lambda *_args: {"state": "completed",
                                                  "answer": "The host's recorded answer."})
        await service._watch(runner, self._source(), task["task_id"])

        row = service.store.get_task(task["task_id"])
        self.assertEqual(row["outcome"], "The host's recorded answer.")
        self.assertNotIn("narration delta", row["outcome"])
        self.assertEqual(self._texts(adapter), ["Local task done: The host's recorded answer."
                                                " Full report: /status."])

    # -- A5: cancellation and stale watchers -------------------------------------
    async def test_a_watcher_of_a_superseded_turn_settles_nothing(self):
        service, _root = self.make_service()
        client = service.client
        task = self._active_task(service)
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)
        seen = []

        def events(_path):
            seen.append(service.store.get_task(task["task_id"])["state"])
            # A successor turn (a rollover, a steer or a resume) now owns the conversation.
            service.store.update(task["task_id"], session_id="s2", turn_id="t2", state="CHAT")
            return {"events": [{"type": "message", "text": "superseded answer", "cursor": 9}],
                    "cursor": 9, "status": "completed"}

        client.events_script.append(events)
        await service._watch(runner, self._source(), task["task_id"])

        row = service.store.get_task(task["task_id"])
        self.assertEqual(seen, ["LOCAL_TASK_ACTIVE"])  # the successor had not replaced it yet
        self.assertEqual(row["answer"] or "", "")      # the stale read settled nothing
        self.assertIsNone(row["final_status"])
        self.assertEqual(adapter.sent, [])             # and no completion notice went out

    async def test_cancel_with_a_live_session_waits_for_the_host(self):
        service, _root = self.make_service()
        task = self._active_task(service)
        armed = []
        service.ensure_watcher = lambda runner, source, task_id: armed.append(task_id)

        reply = await service.cancel(None, self._source(), "discord|c||u")

        row = service.store.get_task(task["task_id"])
        self.assertIn("Cancelling", reply)
        self.assertEqual(row["cancel_requested"], 1)
        self.assertEqual(row["state"], "LOCAL_TASK_ACTIVE")  # never settled before the host confirms
        self.assertEqual(armed, [task["task_id"]])           # the watcher keeps watching for it
        self.assertTrue(any(path.endswith("/s1/cancel")
                            for _method, path, _body in service.client.calls))

    async def test_cancel_of_a_checkpointed_turn_clears_it_and_asks_the_host(self):
        service, _root = self.make_service()
        task = self._active_task(service, awaiting_user=1, checkpoint_turn_id="ck-1",
                                 checkpoint_state="awaiting_user")
        armed = []
        service.ensure_watcher = lambda runner, source, task_id: armed.append(task_id)

        reply = await service.cancel(None, self._source(), "discord|c||u")

        row = service.store.get_task(task["task_id"])
        self.assertIn("Cancelling", reply)
        self.assertEqual(row["awaiting_user"], 0)
        self.assertIsNone(row["checkpoint_turn_id"])
        self.assertEqual(row["cancel_requested"], 1)
        self.assertEqual(armed, [task["task_id"]])
        self.assertTrue(any(path.endswith("/s1/cancel")
                            for _method, path, _body in service.client.calls))

    async def test_cancel_without_a_session_ends_the_task_at_once(self):
        service, _root = self.make_service()
        task = self._active_task(service, session_id=None, turn_id=None)
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)

        reply = await service.cancel(runner, self._source(), "discord|c||u")

        row = service.store.get_task(task["task_id"])
        self.assertIn("Returning to chat", reply)
        self.assertEqual((row["state"], row["final_status"]), ("CHAT", "cancelled"))
        self.assertFalse(any(path.endswith("/cancel")
                             for _method, path, _body in service.client.calls))

    # -- A6: host outage ---------------------------------------------------------
    async def test_a_host_outage_keeps_the_task_running_and_is_reported_once(self):
        service, _root = self.make_service()
        client = service.client
        task = self._active_task(service)
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)
        states = []

        def away(_path):
            states.append(service.store.get_task(task["task_id"])["state"])
            raise ControlRoomError(503, "Control Room is unavailable")

        def done(_path):
            states.append(service.store.get_task(task["task_id"])["state"])
            return {"events": [], "cursor": 0, "status": "completed"}

        client.events_script.extend([away, away, away, done])
        with patch.object(local_tasks, "WATCH_POLL_INTERVAL", 0), \
                patch.object(local_tasks, "WATCH_BACKOFF_BASE_SECONDS", 0):
            await service._watch(runner, self._source(), task["task_id"])

        # Every pass — including each away failure — saw the task still ACTIVE.
        self.assertEqual(states, ["LOCAL_TASK_ACTIVE"] * 4)
        self.assertEqual(sum("not answering" in text for text in self._texts(adapter)), 1)
        self.assertEqual(sum("answering again" in text for text in self._texts(adapter)), 1)
        row = service.store.get_task(task["task_id"])
        self.assertEqual((row["state"], row["final_status"]), ("CHAT", "completed"))
        self.assertEqual(client.polls, 4)
        self.assertGreaterEqual(WATCH_NOTICE_AFTER, 1)

    async def test_a_404_with_a_live_turn_row_never_fails_the_task(self):
        service, _root = self.make_service()
        client = service.client
        task = self._active_task(service)
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)

        def missing(_path):
            raise ControlRoomError(404, "no such turn")

        client.events_script.extend([missing, missing,
                                     lambda _path: {"events": [], "cursor": 0,
                                                    "status": "cancelled"}])
        with patch.object(local_tasks, "WATCH_POLL_INTERVAL", 0):
            await service._watch(runner, self._source(), task["task_id"])

        row = service.store.get_task(task["task_id"])
        self.assertEqual((row["state"], row["final_status"]), ("CHAT", "cancelled"))
        # Two reconciles against the host's own (live) row, then P3's one read of that row for the
        # recorded answer when the terminal turn settles.
        self.assertEqual(client.turn_reads, 3)

    async def test_a_404_with_no_turn_row_fails_only_after_the_reconcile_bound(self):
        service, _root = self.make_service()
        client = service.client
        task = self._active_task(service)
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)

        def missing(_path):
            raise ControlRoomError(404, "no such turn")

        client.events_script.append(missing)
        client.turn_script.append(lambda *_args: None)  # the host has no row for this turn at all
        with patch.object(local_tasks, "WATCH_POLL_INTERVAL", 0):
            await service._watch(runner, self._source(), task["task_id"])

        row = service.store.get_task(task["task_id"])
        self.assertEqual((row["state"], row["final_status"]), ("CHAT", "failed"))
        self.assertEqual(client.polls, RECONCILE_MISSES_BEFORE_FAILURE)
        self.assertEqual(client.turn_reads, RECONCILE_MISSES_BEFORE_FAILURE)

    # -- A7: restart recovery ----------------------------------------------------
    async def test_a_missing_transport_holds_every_owed_row(self):
        service, _root = self.make_service()
        thread_key = "discord|c||u"
        queue_id = service.store.enqueue(thread_key, "queued", [], "m1", "u1")

        await service.recover_queued(QueueRunner(None, service), self._source(), thread_key)

        row = _queue_row(service.store, queue_id)
        self.assertEqual((row["status"], row["processed"]), ("queued", 0))

    async def test_a_row_a_dead_process_started_is_reported_once_and_never_rerun(self):
        service, root = self.make_service()
        thread_key = "discord|c||u"
        queue_id = service.store.start_inflight(thread_key, "half-actioned", [], "m9", "u1")
        service.store = LocalStore(root / "state.sqlite3")  # a restart: the claiming process is gone
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)
        chat = RecordingChat()

        with patch("mercury.gateway.MercuryChat", lambda: chat):
            await service.recover_queued(runner, self._source(), thread_key)

        row = _queue_row(service.store, queue_id)
        self.assertEqual((row["status"], row["processed"]), ("interrupted", 1))
        self.assertEqual(chat.sent, [])  # the turn was never run again
        self.assertEqual(sum("partly actioned" in text for text in self._texts(adapter)), 1)

    async def test_the_boot_replay_resumes_an_accepted_task_by_identity(self):
        service, _root = self.make_service()
        task_key = "discord|task||u"
        chat_key = "discord|chat||u"
        task = self._active_task(service, thread_key=task_key)
        behind = service.store.enqueue(task_key, "behind the task", [], "m1", "u1")
        service.store.enqueue(chat_key, "queued one", [], "m2", "u1")
        service.store.enqueue(chat_key, "queued two", [], "m3", "u1")
        armed = []
        service.ensure_watcher = lambda runner, source, task_id: armed.append(task_id)

        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)
        chat = RecordingChat()
        with patch.object(gateway, "QUEUE_REPLAY_STARTUP_DELAY", 0), \
                patch.object(gateway, "QUEUE_REPLAY_RETRY_DELAY", 0), \
                patch("mercury.gateway.MercuryChat", lambda: chat):
            await gateway._replay_queued_input(runner)

        self.assertEqual(armed, [task["task_id"]])          # the accepted task resumed by identity
        self.assertEqual(chat.sent, ["queued one", "queued two"])  # only the chat rows ran
        self.assertEqual(_queue_row(service.store, behind)["status"], "queued")  # the task owns it
        self.assertEqual(service.store.queue_count(chat_key), 0)

    async def test_an_accepted_task_owns_its_queue_and_drains_it_when_it_ends(self):
        service, _root = self.make_service()
        thread_key = "discord|c||u"
        task = self._active_task(service, thread_key=thread_key)
        service.store.enqueue(thread_key, "behind the task", [], "m1", "u1")
        adapter = QueueAdapter()
        runner = QueueRunner(adapter, service)
        chat = RecordingChat()

        with patch("mercury.gateway.MercuryChat", lambda: chat):
            await service.recover_queued(runner, self._source(), thread_key)
            self.assertEqual(chat.sent, [])  # held for the task's own end-of-task drain
            self.assertEqual(service.store.queue_count(thread_key), 1)
            service.store.update(task["task_id"], state="CHAT", final_status="completed")
            await service.recover_queued(runner, self._source(), thread_key)

        self.assertEqual(chat.sent, ["behind the task"])
        self.assertEqual(service.store.queue_count(thread_key), 0)


if __name__ == "__main__":
    unittest.main()
