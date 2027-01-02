import datetime
import json
import multiprocessing
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mercury.gateway import MercuryChat, handle_mercury_event
from mercury.provenance import (DIAGNOSTIC_RETENTION_DAYS, diagnostics_journal, footer,
                                read_turn_provenance, record)

MIND = "59733dfb61c64179a76447754278e401"
OTHER_MIND = "0123456789abcdef0123456789abcdef"
REPLY = "attrib-probe-3"

# Mirrors the host's own store (personal/conversations.py): card-chat turns in ``turns``
# and their host-recorded snapshot in ``turn_provenance``.
_TURNS_DDL = (
    "CREATE TABLE turns(id TEXT PRIMARY KEY, chat TEXT NOT NULL, created TEXT NOT NULL, "
    "question TEXT NOT NULL, answer TEXT, error TEXT, core TEXT NOT NULL, state TEXT NOT NULL, "
    "capture INTEGER NOT NULL, evidence TEXT NOT NULL DEFAULT '[]', "
    "steers TEXT NOT NULL DEFAULT '[]')")
_PROVENANCE_DDL = "CREATE TABLE turn_provenance(turn TEXT PRIMARY KEY, snapshot TEXT NOT NULL)"


def _snapshot(**overrides):
    snap = {"core": "Mercury · DeepSeek", "runtime": "card-chat", "runtimeName": "Mercury · DeepSeek",
            "provider": "openai-compatible", "modelProvider": "Mercury Upstream",
            "model": "deepseek/deepseek-v4.1-flash-1214",
            "presetId": "2a5faefab02f4c639970589466ff676d", "sessionId": "be0aa2cd"}
    snap.update(overrides)
    return json.dumps(snap)


def _write_store(root, rows, *, mind=MIND):
    """The host's own store: card-chat turns in ``turns`` and their snapshot in ``turn_provenance``."""
    path = Path(root) / f"chat-{mind}.sqlite3"
    db = sqlite3.connect(path)
    db.execute(_TURNS_DDL)
    db.execute(_PROVENANCE_DDL)
    for row in rows:
        db.execute(
            "INSERT INTO turns(id, chat, created, question, answer, error, core, state, capture) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            (row["id"], "c1", "2026-01-01T00:00:00+00:00", "q", row.get("answer"), None,
             row.get("core", "card-chat"), "done", 1))
        if row.get("snapshot") is not None:
            db.execute("INSERT INTO turn_provenance(turn, snapshot) VALUES(?,?)",
                       (row["id"], row["snapshot"]))
    db.commit()
    db.close()
    return path


class ProvenanceReadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def _write(self, rows, *, mind=MIND):
        return _write_store(self.root, rows, mind=mind)

    def test_reads_the_snapshot_recorded_for_the_exact_reply(self):
        self._write([{"id": "t1", "answer": REPLY, "snapshot": _snapshot()}])
        recorded = read_turn_provenance(self.root, MIND, REPLY)
        self.assertEqual(recorded["model"], "deepseek/deepseek-v4.1-flash-1214")
        self.assertEqual(recorded["presetId"], "2a5faefab02f4c639970589466ff676d")

    def test_unknown_reply_returns_none(self):
        self._write([{"id": "t1", "answer": REPLY, "snapshot": _snapshot()}])
        self.assertIsNone(read_turn_provenance(self.root, MIND, "some other reply"))

    def test_non_card_chat_turn_is_not_attributed(self):
        self._write([{"id": "t1", "answer": REPLY, "core": "chat", "snapshot": _snapshot()}])
        self.assertIsNone(read_turn_provenance(self.root, MIND, REPLY))

    def test_missing_store_returns_none(self):
        self.assertIsNone(read_turn_provenance(self.root, MIND, REPLY))
        # An existing store for a different mind must not be attributed either.
        self.assertIsNone(read_turn_provenance(self.root, OTHER_MIND, REPLY))

    def test_malformed_mind_id_returns_none_without_touching_the_store(self):
        self._write([{"id": "t1", "answer": REPLY, "snapshot": _snapshot()}])
        self.assertIsNone(read_turn_provenance(self.root, "not-a-mind", REPLY))
        self.assertIsNone(read_turn_provenance(self.root, None, REPLY))

    def test_turn_recorded_without_provenance_returns_none(self):
        self._write([{"id": "t1", "answer": REPLY, "snapshot": None}])
        self.assertIsNone(read_turn_provenance(self.root, MIND, REPLY))

    def test_newest_matching_turn_wins(self):
        self._write([
            {"id": "old", "answer": REPLY, "snapshot": _snapshot(model="stale/model")},
            {"id": "new", "answer": REPLY, "snapshot": _snapshot(model="fresh/model")},
        ])
        self.assertEqual(read_turn_provenance(self.root, MIND, REPLY)["model"], "fresh/model")


class FooterTests(unittest.TestCase):
    def _recorded(self, **overrides):
        return json.loads(_snapshot(**overrides))

    def test_names_the_host_recorded_core_and_model(self):
        recorded = self._recorded()
        selected = {"id": recorded["presetId"], "name": "Mercury · DeepSeek",
                    "model": recorded["model"]}
        text = footer(selected, recorded)
        self.assertIn("Mercury host-recorded provenance:", text)
        self.assertIn("Mercury · DeepSeek", text)
        self.assertIn(recorded["model"], text)
        self.assertIn("2a5faefa", text)
        self.assertNotIn("discrepancy", text)
        self.assertNotIn("unavailable", text)

    def test_reports_a_routing_discrepancy_against_the_selected_card(self):
        recorded = self._recorded()
        selected = {"id": "deadbeef0000000000000000000000ff", "name": "Mercury · Other",
                    "model": "openai/gpt-5"}
        text = footer(selected, recorded)
        self.assertIn("Mercury routing discrepancy:", text)
        self.assertIn("Mercury · Other", text)
        self.assertIn("openai/gpt-5", text)
        self.assertIn("authoritative", text)

    def test_states_explicitly_when_the_host_recorded_nothing(self):
        text = footer({"id": "x", "name": "Mercury · DeepSeek", "model": "m"}, None)
        self.assertIn("Mercury provenance unavailable:", text)
        self.assertNotIn("host-recorded provenance:", text)


class GatewayReplyProvenanceTests(unittest.IsolatedAsyncioTestCase):
    """The operator's reply carries what the model produced; the host record stays internal."""

    def _source(self):
        return SimpleNamespace(platform="discord", chat_id="c", thread_id=None,
                               user_id="u", message_id="m")

    def _event(self):
        return SimpleNamespace(text="hi", media_urls=[], media_types=[],
                               media_filenames=[], message_id="m")

    async def test_host_provenance_is_recorded_internally_and_never_appended_to_the_reply(self):
        recorded = []

        class Chat:
            def send(self, thread_key, text, files=None, new_conversation=False):
                # A memory warning makes Mercury append a note the host never recorded.
                return {"reply": "host answer", "memoryWarning": True}

            def record_provenance(self, reply):
                recorded.append(reply)

        class Runner:
            _mercury_task_service = SimpleNamespace(
                store=SimpleNamespace(pending_request=lambda text: None),
            )

        with patch("mercury.gateway.MercuryChat", Chat):
            reply = await handle_mercury_event(Runner(), self._event(), self._source())

        # The record is taken from the host's own answer text, not Mercury's notes…
        self.assertEqual(recorded, ["host answer"])
        # …and a routine memory warning stays out of the channel: the operator sees the answer.
        self.assertEqual(reply, "host answer")
        self.assertNotIn("provenance", reply.lower())


class GatewayAttachmentNoticeTests(unittest.IsolatedAsyncioTestCase):
    """A withheld image is announced to the operator, never silently dropped."""

    def _source(self):
        return SimpleNamespace(platform="discord", chat_id="c", thread_id=None,
                               user_id="u", message_id="m")

    def _event(self):
        return SimpleNamespace(text="look at this", media_urls=[], media_types=[],
                               media_filenames=[], message_id="m")

    async def test_withheld_image_notice_is_delivered(self):
        notice = "The attached image was not sent to this model, which is set to text only."

        class Chat:
            def send(self, thread_key, text, files=None, new_conversation=False):
                return {"reply": "I can't see the image.", "attachmentNotice": notice}

            def record_provenance(self, reply):
                pass

        class Runner:
            _mercury_task_service = SimpleNamespace(
                store=SimpleNamespace(pending_request=lambda text: None),
            )

        with patch("mercury.gateway.MercuryChat", Chat):
            reply = await handle_mercury_event(Runner(), self._event(), self._source())

        self.assertIn("I can't see the image.", reply)
        self.assertIn(notice, reply)



def _record_many(state_db, mind, count):
    for _ in range(count):
        record(state_db, reply="concurrent", recorded=None, selected_card=None, mind=mind)
class DiagnosticsJournalTests(unittest.TestCase):
    """``MercuryChat.record_provenance`` keeps the host record for operations only."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.state_db = self.root / "mercury.sqlite3"
        self.journal = diagnostics_journal(self.state_db)
        self.chat = MercuryChat.__new__(MercuryChat)  # no host client or dispatch store needed
        self.chat.config = {"personal_root": str(self.root), "state_db": str(self.state_db)}
        self.chat.last_mind_id = MIND
        self.chat.last_core = json.loads(_snapshot())

    def _entries(self):
        return [json.loads(line) for line in self.journal.read_text(encoding="utf-8").splitlines()]

    def test_records_the_host_snapshot_and_its_rendered_detail(self):
        _write_store(self.root, [{"id": "t1", "answer": REPLY, "snapshot": _snapshot()}])

        entry = self.chat.record_provenance(REPLY)

        self.assertEqual(entry["recorded"]["model"], "deepseek/deepseek-v4.1-flash-1214")
        self.assertEqual(entry["mind"], MIND)
        self.assertEqual(entry["answerChars"], len(REPLY))
        self.assertTrue(entry["detail"].startswith("Mercury host-recorded provenance:"), entry["detail"])
        self.assertEqual(self._entries(), [entry])

    def test_an_unattributable_reply_is_recorded_as_such_rather_than_dropped(self):
        entry = self.chat.record_provenance(REPLY)  # no host store at all

        self.assertIsNone(entry["recorded"])
        self.assertIn("Mercury provenance unavailable:", entry["detail"])

    def test_entries_older_than_the_retention_window_are_pruned(self):
        now = datetime.datetime.now(datetime.UTC)
        stale = {"loggedAt": (now - datetime.timedelta(days=DIAGNOSTIC_RETENTION_DAYS + 2)).isoformat(),
                 "detail": "stale"}
        fresh = {"loggedAt": (now - datetime.timedelta(days=1)).isoformat(), "detail": "fresh"}
        self.journal.parent.mkdir(parents=True)
        self.journal.write_text("\n".join(json.dumps(item) for item in (fresh, stale)) + "\n",
                                encoding="utf-8")

        self.chat.record_provenance(REPLY)

        details = [item["detail"] for item in self._entries()]
        self.assertNotIn("stale", details)
        self.assertIn("fresh", details)
        self.assertEqual(len(details), 2)

    def test_a_failed_journal_write_does_not_fail_the_turn(self):
        self.journal.parent.mkdir(parents=True)
        self.journal.mkdir()  # a directory where the journal file belongs

        self.assertIsNone(self.chat.record_provenance(REPLY))
    def test_concurrent_processes_keep_every_record_when_pruning(self):
        now = datetime.datetime.now(datetime.UTC)
        stale = {"loggedAt": (now - datetime.timedelta(days=DIAGNOSTIC_RETENTION_DAYS + 2)).isoformat(),
                 "detail": "stale"}
        fresh = {"loggedAt": (now - datetime.timedelta(days=1)).isoformat(), "detail": "fresh"}
        self.journal.parent.mkdir(parents=True)
        self.journal.write_text("\n".join(json.dumps(item) for item in (stale, fresh)) + "\n",
                                encoding="utf-8")
        workers = [multiprocessing.get_context("fork").Process(
            target=_record_many, args=(str(self.state_db), f"worker-{index}", 5))
            for index in range(4)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
            self.assertEqual(worker.exitcode, 0)
        entries = self._entries()
        details = [item["detail"] for item in entries]
        self.assertNotIn("stale", details)
        self.assertIn("fresh", details)
        self.assertEqual(len(entries), 21)  # fresh + 4 workers x 5
        self.assertEqual({item.get("mind") for item in entries if item.get("mind")},
                         {f"worker-{index}" for index in range(4)})

    def test_damaged_lines_keep_valid_records_and_private_original(self):
        now = datetime.datetime.now(datetime.UTC)
        fresh = {"loggedAt": (now - datetime.timedelta(days=1)).isoformat(), "detail": "fresh"}
        self.journal.parent.mkdir(parents=True)
        damaged = (json.dumps(fresh) + '\n"detail": "secret"}\n\xff\nnull\n').encode("utf-8")
        self.journal.write_bytes(damaged)
        with self.assertLogs("mercury.provenance", level="WARNING") as logs:
            self.assertIsNotNone(self.chat.record_provenance(REPLY))
        self.assertNotIn("secret", "\n".join(logs.output))
        backup, = self.journal.parent.glob("provenance.damaged-*")
        self.assertEqual(backup.read_bytes(), damaged)
        self.assertEqual(backup.stat().st_mode & 0o777, 0o600)
        details = [item["detail"] for item in self._entries()]
        self.assertIn("fresh", details)
        self.assertEqual(len(details), 2)

    def test_interrupted_prune_publication_preserves_existing_records(self):
        now = datetime.datetime.now(datetime.UTC)
        stale = {"loggedAt": (now - datetime.timedelta(days=DIAGNOSTIC_RETENTION_DAYS + 2)).isoformat(),
                 "detail": "stale"}
        fresh = {"loggedAt": (now - datetime.timedelta(days=1)).isoformat(), "detail": "fresh"}
        self.journal.parent.mkdir(parents=True)
        self.journal.write_text("\n".join(json.dumps(item) for item in (stale, fresh)) + "\n",
                                encoding="utf-8")
        before = self.journal.read_bytes()
        with patch("mercury.provenance.os.replace", side_effect=OSError("disk full")):
            self.assertIsNone(self.chat.record_provenance(REPLY))
        self.assertEqual(self.journal.read_bytes(), before)
        self.assertEqual(list(self.journal.parent.glob(".provenance-*")), [])


if __name__ == "__main__":
    unittest.main()
