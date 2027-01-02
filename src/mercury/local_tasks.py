"""Local task submission, delivery and recovery.

Control Room owns every new task and its continuations. Mercury stores delivery
subscriptions and a per-sender selection. The caller-owned watcher remains for
tasks accepted by earlier gateways until those specific chains settle.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import threading
import time
from pathlib import Path
from uuid import uuid4
from weakref import WeakValueDictionary

from . import activity, proxy
from .control_room import (KIND_DRAINING, KIND_TIMEOUT, KIND_UNAVAILABLE, ControlRoomClient,
                           ControlRoomError, turn_core_fields)
from .cores import CoreDirectory
from .notify import delivery_evidence, mention_for, origin_from_source, publish_activity

logger = logging.getLogger(__name__)
HOME = Path.home()
CONFIG_PATH = HOME / ".local/share/mercury/config.json"
DEFAULT_STATE_DB = HOME / ".local/share/mercury/mercury.sqlite3"
ACTIVE_STATES = ("STARTING_LOCAL_TASK", "LOCAL_TASK_ACTIVE", "FINALIZING_LOCAL_TASK")
RESUME_QUESTION = "Resume from your verified checkpoint."
# Control Room's continuation ownership. A local task's continuation is Mercury's own ripcord
# resume, so Mercury declares itself the owner of every rollover it asks for; a Control Room that
# does not carry the field is never sent it.
CALLER_OWNER = "caller"
# Host-outage handling (A6). Control Room is a hard dependency: while it is away the task keeps
# running and the watcher keeps watching rather than settling it as failed. One mind lookup is
# bounded and cached briefly, so a poll never holds the event loop and never asks the host for the
# mind on every pass; polls are bounded too. ``WATCH_NOTICE_AFTER`` consecutive away failures earn
# one notice to the operator (the conversation stays quiet until the host answers again), and the
# poll backoff grows exponentially to ``WATCH_BACKOFF_MAX_SECONDS``.
MIND_LOOKUP_TIMEOUT = 30
MIND_CACHE_SECONDS = 30
WATCH_POLL_TIMEOUT = 30
WATCH_POLL_INTERVAL = 1.5
WATCH_NOTICE_AFTER = 3
WATCH_BACKOFF_BASE_SECONDS = 2.0
WATCH_BACKOFF_MAX_SECONDS = 60.0
# A host that answers but has no record of the turn may simply be behind (its turn row not yet
# written): only this many consecutive reconciled misses mean the turn is genuinely gone.
RECONCILE_MISSES_BEFORE_FAILURE = 5
# A queued turn's reply is delivered as a separate, bounded, receipt-checked step: the reply is
# stored before any send, a failure is retried a few times without re-running the turn, and an
# attempt a dead process left in flight is reconciled against the adapter's own evidence before it
# is re-sent. A task's own completion notice is retried on the same terms.
DELIVERY_MAX_ATTEMPTS = 5
DELIVERY_BACKOFF_BASE_SECONDS = 5.0
DELIVERY_BACKOFF_MAX_SECONDS = 300.0
COMPLETION_MAX_ATTEMPTS = 5
# The delivery states of a queue row: ``queued`` waits for its turn, ``started``/``delivering`` are
# claimed work (a turn running, or a claim a process may have died inside), ``delivery`` holds a
# finished reply awaiting its send, and ``done``/``failed``/``interrupted`` are settled.


def _now():
    return time.time()


def load_config():
    data = {}
    try:
        data = json.loads(Path(os.environ.get("MERCURY_CONFIG", CONFIG_PATH)).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        pass
    return {
        "personal_root": os.environ.get("MERCURY_PERSONAL_ROOT") or data.get("personal_root")
        or str(HOME / ".local/share/mercury/mycelium"),
        "personal_port": int(os.environ.get("MERCURY_PERSONAL_PORT") or data.get("personal_port") or 8877),
        "worker_root": os.environ.get("MERCURY_WORKER_ROOT") or data.get("worker_root")
        or str(HOME / ".local/share/control-room/personal"),
        "worker_port": int(os.environ.get("MERCURY_WORKER_PORT") or data.get("worker_port") or 8765),
        "local_workspace_path": os.environ.get("MERCURY_LOCAL_WORKSPACE_PATH") or data.get("local_workspace_path")
        or str(HOME / ".local/share/mercury-local-workspace"),
        "local_workspace_id": os.environ.get("MERCURY_LOCAL_WORKSPACE_ID") or data.get("local_workspace_id") or "",
        "state_db": os.environ.get("MERCURY_STATE_DB") or data.get("state_db") or str(DEFAULT_STATE_DB),
    }


class LocalStore:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self._inflight: set = set()  # queue rows this process claimed and has not settled
        with self._db() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS local_task_requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                origin_question TEXT NOT NULL,
                objective TEXT NOT NULL,
                agreed_scope TEXT NOT NULL,
                completion_criteria TEXT NOT NULL,
                authorization_reference TEXT,
                created_at REAL NOT NULL,
                consumed INTEGER NOT NULL DEFAULT 0,
                thread_key TEXT
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS local_tasks (
                task_id TEXT PRIMARY KEY,
                thread_key TEXT NOT NULL,
                state TEXT NOT NULL,
                objective TEXT NOT NULL,
                agreed_scope TEXT NOT NULL,
                completion_criteria TEXT NOT NULL,
                originating_conversation_id TEXT,
                authorization_reference TEXT,
                workspace_id TEXT,
                runtime_id TEXT,
                core_id TEXT,
                core_snapshot TEXT,
                task_conversation_id TEXT,
                session_id TEXT,
                turn_id TEXT,
                cursor INTEGER NOT NULL DEFAULT 0,
                answer TEXT NOT NULL DEFAULT '',
                outcome TEXT,
                verified_results TEXT,
                outstanding_items TEXT,
                final_status TEXT,
                error TEXT,
                checkpoint_turn_id TEXT,
                checkpoint_state TEXT,
                approval_request_id TEXT,
                approval_detail TEXT,
                approval_kind TEXT,
                approval_notified INTEGER NOT NULL DEFAULT 0,
                awaiting_user INTEGER NOT NULL DEFAULT 0,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                completion_sent INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                finished_at REAL
            )""")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS local_tasks_one_active
                ON local_tasks(thread_key) WHERE state IN
                ('STARTING_LOCAL_TASK','LOCAL_TASK_ACTIVE','FINALIZING_LOCAL_TASK')""")
            columns = {row["name"] for row in db.execute("PRAGMA table_info(local_tasks)")}
            for name, definition in (
                ("approval_request_id", "TEXT"), ("approval_detail", "TEXT"),
                ("approval_kind", "TEXT"), ("approval_notified", "INTEGER NOT NULL DEFAULT 0"),
                ("core_id", "TEXT"),
                # The exact registry execution fields the task started with, re-sent verbatim on
                # every rollover/resume: a registry edit mid-task must not change its execution.
                ("core_snapshot", "TEXT"),
                # Completion is delivered with its own bounded claim (see ``claim_completion``);
                # this counts the sends so a permanently failing transport retires rather than
                # blocking the task's return to chat forever.
                ("completion_attempts", "INTEGER NOT NULL DEFAULT 0"),
                # The Discord activity rail (P1): one bubble a task edits in place, the line text
                # accumulated into it, and the host tool ids already consumed — the host re-emits
                # the same tool id on its started and completed events, so an id renders once.
                ("activity_message_id", "TEXT"), ("activity_text", "TEXT"), ("activity_ids", "TEXT"),
            ):
                if name not in columns:
                    db.execute(f"ALTER TABLE local_tasks ADD COLUMN {name} {definition}")
            db.execute("""CREATE TABLE IF NOT EXISTS local_task_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                thread_key TEXT NOT NULL,
                text TEXT NOT NULL,
                files_json TEXT,
                message_id TEXT,
                user_id TEXT,
                created_at REAL NOT NULL,
                processed INTEGER NOT NULL DEFAULT 0,
                error TEXT
            )""")
            queue_columns = {row["name"] for row in db.execute("PRAGMA table_info(local_task_queue)")}
            for name, definition in (
                ("status", "TEXT NOT NULL DEFAULT 'queued'"), ("started_at", "REAL"),
                # A finished turn's reply is stored before its send, so a failed or ambiguous
                # delivery is retried without running the turn again; these track that one send and
                # the terminal label to settle with it.
                ("reply", "TEXT"), ("final_status", "TEXT"),
                ("delivery_attempts", "INTEGER NOT NULL DEFAULT 0"),
                ("delivery_claim_at", "REAL"), ("delivery_next_at", "REAL"),
            ):
                if name not in queue_columns:
                    db.execute(f"ALTER TABLE local_task_queue ADD COLUMN {name} {definition}")
            # A row the older schema settled (``processed=1``) while the added ``status`` column
            # left it non-terminal — the defect this repairs had one Dec 17 row as
            # ``processed=1, status='queued'`` — is reconciled to ``done`` here, and every claim
            # below also filters ``processed=0``. Conservative: the input is never replayed, only
            # marked settled, so a processed instruction cannot run a second time.
            db.execute("UPDATE local_task_queue SET status='done' "
                       "WHERE processed=1 AND status IN ('queued','started')")
            db.execute("""CREATE TABLE IF NOT EXISTS local_task_steers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                text TEXT NOT NULL,
                created_at REAL NOT NULL,
                delivered INTEGER NOT NULL DEFAULT 0
            )""")

    def _db(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        return db

    def record_request(self, origin_question, objective, agreed_scope, completion_criteria,
                       authorization_reference=""):
        """Record one commissioned local task from the model's declared intent and the host's origin.

        The record is joint: the model states what it understood the commission to be
        (``objective``) and the host supplies the originating commission (``origin_question``,
        injected from the operator's own trailing chat message). A scope or completion criterion
        the model left out is the operator's own commissioned text — so an explicit commission is
        never lost to an omitted field, and nothing is invented. Only the origin and the objective
        are required: the origin proves a real commission, the objective that the model recognised
        it as one.
        """
        origin = str(origin_question or "").strip()
        intent = str(objective or "").strip()
        if not origin or not intent:
            raise ValueError("Local task request needs the originating question and an objective.")
        scope = str(agreed_scope or "").strip() or origin
        criteria = str(completion_criteria or "").strip() or origin
        with self.lock, self._db() as db:
            cur = db.execute(
                "INSERT INTO local_task_requests(origin_question,objective,agreed_scope,completion_criteria,"
                "authorization_reference,created_at) VALUES(?,?,?,?,?,?)",
                (origin, intent, scope, criteria, str(authorization_reference or "")[:2000], _now()),
            )
        return cur.lastrowid

    def pending_request(self, question):
        with self.lock, self._db() as db:
            row = db.execute(
                "SELECT * FROM local_task_requests WHERE origin_question=? AND consumed=0 "
                "AND created_at >= ? ORDER BY id DESC LIMIT 1",
                (str(question or ""), _now() - 900),
            ).fetchone()
        return dict(row) if row else None

    def consume_request(self, request_id, thread_key):
        with self.lock, self._db() as db:
            db.execute("UPDATE local_task_requests SET consumed=1, thread_key=? WHERE id=?",
                       (thread_key, request_id))

    def create_task(self, *, thread_key, objective, agreed_scope, completion_criteria,
                    originating_conversation_id, authorization_reference, workspace_id, runtime_id,
                    core_id=None, core_snapshot=None, shared=False):
        task_id = uuid4().hex
        now = _now()
        with self.lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            active = db.execute(
                "SELECT task_id FROM local_tasks WHERE thread_key=? AND state IN (?,?,?) LIMIT 1",
                (thread_key, *ACTIVE_STATES),
            ).fetchone()
            if active and not shared:
                db.rollback()
                raise RuntimeError("An active local task already owns this conversation.")
            db.execute(
                "INSERT INTO local_tasks(task_id,thread_key,state,objective,agreed_scope,completion_criteria,"
                "originating_conversation_id,authorization_reference,workspace_id,runtime_id,core_id,"
                "core_snapshot,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (task_id, thread_key, "HOST_SUBMIT" if shared else "STARTING_LOCAL_TASK", objective, agreed_scope, completion_criteria,
                 originating_conversation_id, authorization_reference, workspace_id, runtime_id, core_id,
                 core_snapshot, now, now),
            )
        return self.get_task(task_id)

    def get_task(self, task_id):
        with self._db() as db:
            row = db.execute("SELECT * FROM local_tasks WHERE task_id=?", (str(task_id or ""),)).fetchone()
        return dict(row) if row else None

    def active_task(self, thread_key):
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM local_tasks WHERE thread_key=? AND state IN (?,?,?) ORDER BY created_at DESC LIMIT 1",
                (thread_key, *ACTIVE_STATES),
            ).fetchone()
        return dict(row) if row else None

    def latest_task(self, thread_key):
        """The newest task row for a conversation, whatever its state.

        ``/status`` in chat mode reads a finished task's full report back from this row (P5): the
        channel gets one concise sentence, the detail is never lost.
        """
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM local_tasks WHERE thread_key=? ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (thread_key,)).fetchone()
        return dict(row) if row else None

    def subscriptions(self):
        with self._db() as db:
            return [dict(row) for row in db.execute(
                "SELECT * FROM local_tasks WHERE state IN ('HOST_NOTIFY','HOST_SUBMIT')")]

    def list_active(self):
        with self._db() as db:
            rows = db.execute("SELECT * FROM local_tasks WHERE state IN (?,?,?)", ACTIVE_STATES).fetchall()
        return [dict(row) for row in rows]

    def recorded_turn(self):
        """A task turn Control Room can be asked about, newest first, or None.

        Used only to learn whether the personal Control Room carries the checkpoint continuation
        contract: a task that recorded both a conversation and a turn is one Control Room can be
        asked for by id, and its row answers whether the field exists on that host.
        """
        with self._db() as db:
            row = db.execute(
                "SELECT task_conversation_id, turn_id FROM local_tasks "
                "WHERE task_conversation_id IS NOT NULL AND task_conversation_id <> '' "
                "AND turn_id IS NOT NULL AND turn_id <> '' "
                "ORDER BY created_at DESC LIMIT 1").fetchone()
        return dict(row) if row else None

    def update(self, task_id, **fields):
        allowed = {
            "state", "answer", "outcome", "verified_results", "outstanding_items", "final_status",
            "error", "checkpoint_turn_id", "checkpoint_state", "approval_request_id", "approval_detail",
            "approval_kind", "approval_notified", "awaiting_user", "cancel_requested",
            "completion_sent", "task_conversation_id", "session_id", "turn_id", "cursor", "finished_at",
            "runtime_id", "core_id", "core_snapshot",
            "activity_message_id", "activity_text", "activity_ids",
        }
        values = {key: value for key, value in fields.items() if key in allowed}
        if not values:
            return
        values["updated_at"] = _now()
        assignments = ", ".join(f"{key}=?" for key in values)
        with self.lock, self._db() as db:
            db.execute(f"UPDATE local_tasks SET {assignments} WHERE task_id=?", (*values.values(), task_id))

    def append_answer(self, task_id, text, cursor):
        with self.lock, self._db() as db:
            db.execute("UPDATE local_tasks SET answer=COALESCE(answer,'') || ?, cursor=?, updated_at=? WHERE task_id=?",
                       (text, cursor, _now(), task_id))

    def claim_completion(self, task_id):
        with self.lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT completion_sent, state FROM local_tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None or row["completion_sent"]:
                db.rollback()
                return False
            db.execute("UPDATE local_tasks SET completion_sent=1, "
                       "completion_attempts=completion_attempts+1, "
                       "state='FINALIZING_LOCAL_TASK', updated_at=? WHERE task_id=?",
                       (_now(), task_id))
        return True

    def release_completion(self, task_id):
        """Release a completion claim whose send failed, for a bounded later retry.

        The task has already happened; only its final notice is owed, so releasing the claim keeps
        the row in ``FINALIZING_LOCAL_TASK`` (a later :meth:`MercuryTaskService._finalize` re-sends
        the same notice) until the bounded attempts are spent, after which it stays settled and
        returns to chat. Returns False when the bound is reached (retire).
        """
        with self.lock, self._db() as db:
            row = db.execute("SELECT completion_attempts FROM local_tasks WHERE task_id=?",
                             (task_id,)).fetchone()
            attempts = int(row["completion_attempts"] or 0) if row else 0
            if attempts >= COMPLETION_MAX_ATTEMPTS:
                return False
            db.execute("UPDATE local_tasks SET completion_sent=0, updated_at=? WHERE task_id=?",
                       (_now(), task_id))
        return True

    def enqueue(self, thread_key, text, files, message_id, user_id):
        with self.lock, self._db() as db:
            cur = db.execute(
                "INSERT INTO local_task_queue(thread_key,text,files_json,message_id,user_id,created_at) "
                "VALUES(?,?,?,?,?,?)",
                (thread_key, text, json.dumps(files or [], ensure_ascii=False), message_id, user_id, _now()),
            )
        return cur.lastrowid

    def start_inflight(self, thread_key, text, files, message_id, user_id):
        """Record a message that is about to start a turn, already claimed (``started``).

        A busy follow-up is recorded before it waits and claimed when its turn runs
        (:meth:`claim_queued`); the message that STARTS a turn used to leave no local trace, so a
        host that died inside it could not tell an interrupted turn from one that never ran. The row
        goes in ``started`` — never ``queued`` — so no claimer takes it for a run and this message
        can never be delivered twice; a restart reports it interrupted (:meth:`started_queued`)
        instead of re-running it.
        """
        with self.lock, self._db() as db:
            cur = db.execute(
                "INSERT INTO local_task_queue(thread_key,text,files_json,message_id,user_id,created_at,"
                "status,started_at) VALUES(?,?,?,?,?,?,'started',?)",
                (thread_key, text, json.dumps(files or [], ensure_ascii=False), message_id, user_id,
                 _now(), _now()),
            )
            self._inflight.add(cur.lastrowid)
        return cur.lastrowid

    def queued_head(self, thread_key):
        """The oldest message still queued for *thread_key* (read-only; the claim follows it)."""
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM local_task_queue WHERE thread_key=? AND processed=0 "
                "AND status='queued' ORDER BY id LIMIT 1",
                (thread_key,),
            ).fetchone()
        return dict(row) if row else None

    def claim_queued(self, thread_key, queue_id=None):
        """Claim one queued message for *thread_key*: the named row, or the oldest.

        The write lock is held across the read and the claim, so two claimers — a conversation's
        next turn and the restart replay — can never both claim the same row. ``None`` means it was
        not claimable: another claimer took it, it was already settled, or it does not exist.
        """
        with self.lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            if queue_id is None:
                head = db.execute(
                    "SELECT id FROM local_task_queue WHERE thread_key=? AND processed=0 "
                    "AND status='queued' ORDER BY id LIMIT 1",
                    (thread_key,)).fetchone()
                queue_id = head["id"] if head else None
            if queue_id is None:
                db.rollback()
                return None
            claimed = db.execute(
                "UPDATE local_task_queue SET status='started', started_at=? "
                "WHERE id=? AND thread_key=? AND processed=0 AND status='queued'",
                (_now(), queue_id, thread_key)).rowcount
            if claimed != 1:
                db.rollback()
                return None
            row = db.execute("SELECT * FROM local_task_queue WHERE id=?", (queue_id,)).fetchone()
            self._inflight.add(queue_id)
        return dict(row) if row else None

    def finish_queued(self, queue_id, error=None, status="done"):
        """Settle a claimed message. ``interrupted`` marks one the host died inside — reported,
        never re-run; a failed turn is settled too, so it is not retried forever."""
        with self.lock, self._db() as db:
            db.execute("UPDATE local_task_queue SET status=?, processed=1, error=? WHERE id=? AND status='started'",
                       (status, error, queue_id))
        self._inflight.discard(queue_id)

    def record_queued_reply(self, queue_id, reply, final_status="done"):
        """Store a finished turn's reply and hand its row to the delivery state.

        The reply is persisted before any send, so a failed or ambiguous delivery is retried
        without running the turn again. ``final_status`` is the terminal label the row settles
        with once its reply is acknowledged (``failed`` for a turn that produced only an error
        notice).
        """
        with self.lock, self._db() as db:
            db.execute("UPDATE local_task_queue SET reply=?, status='delivery', final_status=?, "
                       "delivery_claim_at=NULL, delivery_next_at=NULL WHERE id=? AND status='started'",
                       (str(reply), str(final_status or "done"), queue_id))

    def claim_queued_delivery(self, thread_key, queue_id=None):
        """Claim one reply delivery for *thread_key*: the named row, or the oldest waiting.

        A ``delivering`` row is a send a process started; one THIS process still holds is left
        alone, one a dead process left is returned with ``delivery_ambiguous`` so the caller
        reconciles it against the adapter's own evidence before re-sending. Attempts beyond the
        bound settle the row as failed, keeping the reply.
        """
        now = _now()
        with self.lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            query = ("SELECT * FROM local_task_queue WHERE processed=0 "
                     "AND status IN ('delivery','delivering') AND COALESCE(delivery_next_at,0) <= ? "
                     "AND ")
            params: list = [now]
            if queue_id is not None:
                query += "id=? "
                params.append(queue_id)
            else:
                query += "thread_key=? "
                params.append(thread_key)
            query += "ORDER BY id"
            for row in db.execute(query, params).fetchall():
                ambiguous = row["status"] == "delivering"
                if ambiguous and row["id"] in self._inflight:
                    continue  # this process's own in-flight send: never re-claim it
                attempts = int(row["delivery_attempts"] or 0) + 1
                if attempts > DELIVERY_MAX_ATTEMPTS:
                    db.execute("UPDATE local_task_queue SET status='failed', processed=1, "
                               "error='Reply delivery attempts exhausted', delivery_claim_at=NULL, "
                               "delivery_next_at=NULL WHERE id=?", (row["id"],))
                    self._inflight.discard(row["id"])
                    continue
                db.execute("UPDATE local_task_queue SET status='delivering', delivery_attempts=?, "
                           "delivery_claim_at=? WHERE id=?", (attempts, now, row["id"]))
                self._inflight.add(row["id"])
                claimed = db.execute("SELECT * FROM local_task_queue WHERE id=?",
                                     (row["id"],)).fetchone()
                result = dict(claimed)
                result["delivery_ambiguous"] = ambiguous
                return result
            db.rollback()
            return None

    def ack_queued_delivery(self, queue_id):
        """Record an adapter-confirmed send of a queued reply."""
        with self.lock, self._db() as db:
            db.execute("UPDATE local_task_queue SET status=COALESCE(final_status,'done'), "
                       "processed=1, error=NULL, delivery_claim_at=NULL, delivery_next_at=NULL "
                       "WHERE id=?", (queue_id,))
        self._inflight.discard(queue_id)

    def fail_queued_delivery(self, queue_id, error):
        """Release a failed send for a bounded, backed-off retry, or settle it failed.

        ``delivery_attempts`` was incremented by the claim. A retired row keeps its stored reply
        and its error; nothing re-runs the turn to redeliver text.
        """
        now = _now()
        with self.lock, self._db() as db:
            row = db.execute("SELECT delivery_attempts FROM local_task_queue WHERE id=?",
                             (queue_id,)).fetchone()
            attempts = int(row["delivery_attempts"] or 0) if row else 0
            retired = attempts >= DELIVERY_MAX_ATTEMPTS
            delay = 0.0 if retired else min(
                DELIVERY_BACKOFF_BASE_SECONDS * (2 ** max(attempts - 1, 0)),
                DELIVERY_BACKOFF_MAX_SECONDS)
            # A retired delivery settles as ``failed`` — not the turn's own ``final_status`` — so a
            # reply the transport never carried is never mistaken for one the user received; the
            # stored reply and the error stay on the row for an explicit hand recovery.
            db.execute(
                "UPDATE local_task_queue SET status=CASE WHEN ? THEN 'failed' ELSE 'delivery' END, "
                "processed=?, error=?, delivery_claim_at=NULL, delivery_next_at=? WHERE id=?",
                (1 if retired else 0, 1 if retired else 0, str(error)[:2000], now + delay, queue_id))
        self._inflight.discard(queue_id)

    def started_queued(self, thread_key):
        """Messages claimed by a process that then died: started, and not claimed by this one."""
        with self._db() as db:
            rows = db.execute("SELECT * FROM local_task_queue WHERE thread_key=? AND processed=0 "
                              "AND status='started' ORDER BY id",
                              (thread_key,)).fetchall()
        return [dict(row) for row in rows if row["id"] not in self._inflight]

    def queued_thread_keys(self):
        """Conversations still owed a queued turn (the restart replay reads this)."""
        with self._db() as db:
            rows = db.execute(
                "SELECT DISTINCT thread_key FROM local_task_queue WHERE processed=0 ORDER BY thread_key"
            ).fetchall()
        return [row["thread_key"] for row in rows]

    def queue_count(self, thread_key):
        with self._db() as db:
            row = db.execute("SELECT COUNT(*) FROM local_task_queue WHERE thread_key=? AND processed=0",
                             (thread_key,)).fetchone()
        return int(row[0]) if row else 0

    def add_steer(self, task_id, text):
        with self.lock, self._db() as db:
            cur = db.execute("INSERT INTO local_task_steers(task_id,text,created_at) VALUES(?,?,?)",
                             (task_id, text, _now()))
        return cur.lastrowid

    def next_steer(self, task_id):
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM local_task_steers WHERE task_id=? AND delivered=0 ORDER BY id LIMIT 1",
                (task_id,),
            ).fetchone()
        return dict(row) if row else None

    def mark_steer(self, steer_id):
        with self.lock, self._db() as db:
            db.execute("UPDATE local_task_steers SET delivered=1 WHERE id=?", (steer_id,))


def _checkpoint_question(answer):
    match = re.search(r"Waiting for your reply:\s*(.+)$", answer or "", re.DOTALL)
    return match.group(1).strip() if match else ""


def _first_line(text):
    """The first non-blank line of *text* (the one-sentence completion notice's detail)."""
    for line in str(text or "").splitlines():
        if line.strip():
            return line.strip()
    return ""


def _structured_report(answer):
    text = str(answer or "").strip()
    fields = {}
    for label in ("Outcome", "Verified", "Outstanding"):
        match = re.search(
            rf"(?ims)^\s*{label}\s*:\s*(.*?)(?=^\s*(?:Outcome|Verified|Outstanding)\s*:|\Z)",
            text,
        )
        if match:
            value = match.group(1).strip()
            if value:
                fields[label.lower()] = value
    return fields


def _host_is_away(error):
    """Whether a Control Room failure means the host is away, not that the record is gone.

    A refusal (including a 404) is the host answering about this request; an unreachable host, a
    timeout, a draining host or a 5xx is the host (or the network) not answering — a condition the
    task survives by waiting and retrying rather than being settled as failed.
    """
    if getattr(error, "kind", None) in (KIND_UNAVAILABLE, KIND_TIMEOUT, KIND_DRAINING):
        return True
    return int(getattr(error, "status", 0) or 0) >= 500


class MercuryTaskService:
    def __init__(self, config=None, client=None, cores=None):
        self.config = config or load_config()
        self.store = LocalStore(self.config["state_db"])
        self.client = client or ControlRoomClient(self.config["personal_root"], port=self.config["personal_port"])
        self.cores = cores or CoreDirectory(config=self.config, personal=self.client)
        self.watchers = {}
        self.focus = {}
        self._activity_locks = WeakValueDictionary()
        self._mind_cache = {}

    def _mind(self):
        mind = self.client.personal_ai(timeout=MIND_LOOKUP_TIMEOUT)
        if not mind:
            raise ControlRoomError(503, "The personal mind has not been created on the dedicated personal host.")
        return mind

    def _mind_id(self):
        """The personal mind id, cached for ``MIND_CACHE_SECONDS``. Blocking: run it off the loop.

        The mind is created once and rarely changes, and a watcher polls often, so the lookup is
        cached briefly rather than repeated on every pass — while a lookup that fails simply does
        not extend the entry, so the next caller asks the host again. Never call this directly from
        the event loop: use :meth:`_mind_scope`.
        """
        cached_at = self._mind_cache.get("at")
        if cached_at is not None and (time.time() - cached_at) < MIND_CACHE_SECONDS:
            return self._mind_cache["id"]
        mind_id = self._mind()["id"]
        self._mind_cache.update({"id": mind_id, "at": time.time()})
        return mind_id

    async def _mind_scope(self):
        """The personal mind id, resolved off the event loop (a host read must never block it)."""
        return await asyncio.to_thread(self._mind_id)

    def _local_core(self):
        """Resolve the explicitly selected local core card; no automatic fallback."""
        try:
            return self.cores.resolve_selected("local")
        except ControlRoomError as error:
            if error.status == 503:
                raise ControlRoomError(503, "Personal Control Room is unavailable; local tasks cannot start. Mercury chat is temporarily unavailable until the personal instance is restored. (" + str(error) + ")") from None
            raise ValueError(f"Local work needs an explicit local core selection: {error}")

    def _host_key(self):
        """The personal Control Room this service talks to, as the capability cache key."""
        return f"{self.config['personal_root']}:{self.config['personal_port']}"

    def _host_continuation(self):
        """Whether this host is known to carry the continuation contract: True/False/None.

        ``None`` is "not known right now" — no evidence yet, or a verdict old enough to re-check —
        and every caller then keeps the previous behaviour: no field this Mercury has not seen the
        host speak is ever sent to it.
        """
        known = proxy.DISPATCHES.host_capability(self._host_key())
        if known is None:
            return None
        supported, checked = known
        if supported or (time.time() - checked) < proxy.CONTINUATION_RETRY_AFTER:
            return supported
        return None

    def _learn_host_continuation(self):
        """Settle this host's verdict from one recorded turn row. Blocking: run it off the loop."""
        verdict = self._host_continuation()
        if verdict is not None:
            return verdict
        recorded = self.store.recorded_turn()
        if recorded is None:
            return None
        try:
            turn = self.client.turn(self._mind_id(), recorded["task_conversation_id"],
                                    recorded["turn_id"])
        except ControlRoomError:
            return None
        if turn is None:
            return None
        supported = proxy.carries_contract(turn)
        proxy.DISPATCHES.set_host_capability(self._host_key(), supported)
        return supported

    def _note_host_contract(self, response):
        """Positive evidence from a start or rollover response: the host reports continuationOwner.

        Only a Control Room that carries the continuation contract reports that key, and its absence
        is no evidence at all, so this only ever records a host as supporting it.
        """
        if not isinstance(response, dict) or "continuationOwner" not in response:
            return
        if self._host_continuation() is True:
            return
        proxy.DISPATCHES.set_host_capability(self._host_key(), True)

    def _native_start_body(self, task, question, *, conversation_id=None, rollover=True, resume_from=None):
        """One Control Room start body for a Mercury-managed local task.

        Mercury drives this task's own continuation — the ripcord resume below — so every request
        that asks for a rollover declares Mercury the continuation owner: the host never arms a
        competing continuation of its own for these turns. The owner travels only with a rollover
        or resumeFrom request (Control Room refuses an owner without one) and only to a host that
        has shown it knows the field.
        """
        route = {"workspaceId": self.config["local_workspace_id"]}
        if task.get("core_id"):
            route["presetId"] = task["core_id"]
        elif task.get("runtime_id") and task.get("runtime_id") != "local-fallback":
            route.update({"runtimeId": task["runtime_id"], "provider": "configured"})
        else:
            raise ValueError("The local task has no recorded core.")
        body = {**route, "question": question, "rollover": bool(rollover)}
        stored = task.get("core_snapshot")
        if stored:
            try:
                fields = json.loads(stored)
            except ValueError:
                raise ValueError("The local task's recorded core snapshot is unreadable; reselect the local core.")
            if not isinstance(fields, dict):
                raise ValueError("The local task's recorded core snapshot is unreadable; reselect the local core.")
            body.update(fields)
        if conversation_id:
            body["conversationId"] = conversation_id
        if resume_from:
            body["resumeFrom"] = resume_from
        if (body["rollover"] or resume_from) and self._host_continuation() is True:
            body["continuationOwner"] = CALLER_OWNER
        return body

    def _native_path(self, scope, suffix=""):
        return f"/api/mycelia/{scope}/native/{suffix}"

    # -- request and transition from chat ---------------------------------------
    def record_request(self, origin_question, objective, agreed_scope, completion_criteria,
                       authorization_reference=""):
        return self.store.record_request(origin_question, objective, agreed_scope, completion_criteria,
                                         authorization_reference)

    async def start_requested_task(self, runner, source, thread_key, request, originating_conversation_id):
        objective = request["objective"].strip()
        scope = request["agreed_scope"].strip()
        criteria = request["completion_criteria"].strip()
        if not objective or not scope or not criteria:
            raise ValueError("Local task request is incomplete.")
        if not self.config["local_workspace_id"]:
            raise ValueError("The Mercury local workspace is not configured.")
        workspace = Path(self.config["local_workspace_path"])
        if not workspace.is_dir() or workspace.is_symlink():
            raise ValueError("The Mercury local workspace is unavailable.")
        card = await asyncio.to_thread(self._local_core)
        scope_id = await self._mind_scope()
        core_fields = turn_core_fields(card)
        auth = request.get("authorization_reference") or (
            f"{getattr(source, 'platform', 'local')} message {getattr(source, 'message_id', '') or ''} by {source.user_id} in {source.chat_id}")
        task = self.store.create_task(
            shared=True, thread_key=thread_key, objective=objective, agreed_scope=scope,
            completion_criteria=criteria, originating_conversation_id=originating_conversation_id,
            authorization_reference=auth, workspace_id=self.config["local_workspace_id"],
            runtime_id=card.get("runtimeId") or card.get("cli") or "", core_id=card["id"],
            core_snapshot=json.dumps(core_fields, ensure_ascii=False, sort_keys=True) if core_fields else None,
        )
        question = (
            "[Mercury local maintenance task]\n"
            f"Objective: {objective}\n"
            f"Agreed scope: {scope}\n"
            f"Completion criteria: {criteria}\n"
            f"Authorization reference: {auth}\n\n"
            "This is a deliberate local agentic task in Mercury's disposable local workspace. "
            "The granted workspace is mounted at /workspace and is your working directory. "
            "Work only within the agreed scope and do not expand permissions or objective. "
            "Use the ripcord tool if you need a verified handoff to fresh context. "
            "End your final reply with labelled lines exactly: "
            "Outcome: ... / Verified: ... / Outstanding: ... (write none if nothing remains)."
        )
        body = dict(workspaceId=task["workspace_id"], presetId=card["id"],
                    question=question, rollover=True, continuationOwner="host", **core_fields)
        try:
            response = await asyncio.to_thread(
                self.client.request, "POST", self._native_path(scope_id, "start"), body, timeout=60)
        except ControlRoomError as error:
            self.store.update(task["task_id"], state="CHAT", final_status="failed",
                              error=str(error), outcome=f"Local task could not start: {error}",
                              finished_at=_now(), completion_sent=1)
            if "id" in request:
                self.store.consume_request(request["id"], thread_key)
            raise
        if "id" in request:
            self.store.consume_request(request["id"], thread_key)
        self.store.update(
            task["task_id"], state="HOST_NOTIFY",
            task_conversation_id=response.get("conversationId"),
            session_id=response.get("sessionId"), turn_id=response.get("turnId"),
        )
        task = self.store.get_task(task["task_id"])
        self.ensure_watcher(runner, source, task["task_id"])
        return task

    # -- event handling / watcher ------------------------------------------------
    def ensure_watcher(self, runner, source, task_id):
        current = self.watchers.get(task_id)
        if current is not None and not current.done():
            return current
        row = self.store.get_task(task_id)
        watch = self._observe if row and row["state"] == "HOST_NOTIFY" else self._watch
        task = asyncio.create_task(watch(runner, source, task_id),
                                   name=f"mercury-local-task-{task_id[:8]}")
        self.watchers[task_id] = task
        task.add_done_callback(lambda _task: self.watchers.pop(task_id, None))
        return task

    async def _observe(self, runner, source, task_id):
        """Follow host-owned turns for notifications only, including after restart."""
        from .task_focus import public_text
        while True:
            await asyncio.sleep(3)
            task = self.store.get_task(task_id)
            if not task or task["state"] != "HOST_NOTIFY":
                return
            chat, turn = task["task_conversation_id"], task["turn_id"]
            try:
                scope = await self._mind_scope()
                feed = await asyncio.to_thread(self.client.active_tasks, scope)
                active = next((t for t in feed["tasks"] if t["turnId"] == turn), None)
                if active and active["live"] and not active.get("decisionId"):
                    if "approval" in active["states"] and not task.get("approval_notified"):
                        if await self._send(runner, source, f"Task {chat[:8]} needs approval in Control Room."):
                            self.store.update(task_id, approval_notified=1)
                    elif "approval" not in active["states"] and task.get("approval_notified"):
                        self.store.update(task_id, approval_notified=0)
                    continue
                row = await asyncio.to_thread(self.client.turn, scope, chat, turn)
            except (ControlRoomError, OSError):
                continue
            if not row:
                continue
            chain = row.get("continuation") or {}
            if chain.get("sessionId"):
                if self.focus.get(task["thread_key"]) == (scope, chat, turn):
                    self.focus[task["thread_key"]] = (scope, chat, chain["sessionId"])
                self.store.update(task_id, turn_id=chain["sessionId"], session_id=chain["sessionId"],
                                  checkpoint_turn_id=None, approval_notified=0)
                continue
            decision = row.get("pendingDecision")
            if decision:
                if task.get("checkpoint_turn_id") != turn:
                    question = public_text(decision["question"])
                    if await self._send(runner, source, f"Task {chat[:8]} is waiting. /join {chat[:8]} to answer.\n{question}"):
                        self.store.update(task_id, checkpoint_turn_id=turn)
                continue
            if row.get("terminal") is False or row["state"] == "running" or chain.get("state") in (
                    "pending", "starting", "waiting", "awaiting_decision"):
                continue
            status = {"complete": "completed", "canceled": "cancelled"}.get(row["state"], row["state"])
            if chain.get("state") == "failed":
                status = "failed"
            detail = public_text(chain.get("message") or row.get("error") or row.get("answer"))
            if "[MYCELIUM_CHECKPOINT]" in (row.get("answer") or "") and status == "completed":
                status, detail = "failed", "The host could not continue the checkpoint."
            if self.focus.get(task["thread_key"]) == (scope, chat, turn):
                self.focus.pop(task["thread_key"], None)
            delivered = await self._send(runner, source, f"Task {chat[:8]} {status}. {detail[:1450]}")
            if not delivered:
                with self.store._db() as db:
                    db.execute("UPDATE local_tasks SET completion_attempts=completion_attempts+1 WHERE task_id=?",
                               (task_id,))
                if task["completion_attempts"] + 1 < COMPLETION_MAX_ATTEMPTS:
                    continue
            self.store.update(task_id, state="CHAT", final_status=status, outcome=detail,
                              completion_sent=int(delivered), finished_at=_now())
            return

    async def _send(self, runner, source, text, *, reply_to=None, metadata=None):
        """Send one local-task notice and report whether the adapter confirmed it.

        Returns True only on an adapter-confirmed send: a raised exception or a ``SendResult`` that
        reports a failure is a not-delivered notice, and the caller (a bounded retry, or the
        completion claim) must keep it owed. ``metadata={'notify': True}`` marks it as the turn's
        final reply so the adapter records it in its own recovery ledger (the evidence a later
        ambiguous send is reconciled against); *metadata* adds to that (the completion notice's
        allowed-mentions restriction), never replaces it.
        """
        if not text:
            return False
        adapter = runner._delivery_adapter_for(source)
        if adapter is None:
            return False
        send_metadata = {"notify": True}
        if getattr(source, "thread_id", None):
            send_metadata["thread_id"] = source.thread_id
        if metadata:
            send_metadata.update(metadata)
        try:
            result = await adapter.send(source.chat_id, text, reply_to=reply_to,
                                        metadata=send_metadata)
        except Exception:
            logger.exception("Mercury local task notification delivery failed")
            return False
        if getattr(result, "success", True) is False:
            logger.warning("Mercury local task notification rejected: %s",
                           getattr(result, "error", None))
            return False
        return True

    def _apply_events(self, task, events, cursor):
        """Fold one page of host events into the task row; True when a tool line was added.

        The host's ``tool``/``phase`` events (F3) drive the Discord activity rail: each new tool
        renders one line, a repeated tool id (the host emits the same id on ``started`` and
        ``completed``) renders nothing the second time, and a repeat that ends failed/declined/
        interrupted earns a marked line. The accumulated text is stored on the row; the caller
        edits the one bubble in place with it.
        """
        task_id = task["task_id"]
        answer_addition = []
        state = {
            "cursor": cursor,
        }
        activity_text = str(task.get("activity_text") or "")
        activity_ids = dict.fromkeys(json.loads(task.get("activity_ids") or "[]") or [])
        activity_changed = False
        for event in events:
            event_type = event.get("type")
            if event_type == "message":
                answer_addition.append(str(event.get("text") or ""))
                state["cursor"] = max(state["cursor"], int(event.get("cursor") or 0))
            elif event_type == "error":
                self.store.update(task_id, error=str(event.get("message") or "")[:2000])
            elif event_type == "approval":
                state["approval_request_id"] = str(event.get("requestId") or "")
                state["approval_detail"] = str(event.get("detail") or "")[:4000]
                state["approval_kind"] = str(event.get("kind") or "")[:200]
                state["approval_notified"] = 0
            elif event_type == "rollover":
                stage = event.get("stage")
                state["checkpoint_state"] = stage
                if stage in ("checkpoint", "awaiting_user"):
                    state["checkpoint_turn_id"] = event.get("turnId") or task["turn_id"]
                    if stage == "awaiting_user":
                        state["awaiting_user"] = 1
                elif stage == "requested":
                    state["checkpoint_state"] = "requested"
            elif event_type == "phase":
                # Only ever seeds the bubble's first line: a turn that thinks and never runs a
                # tool publishes no bubble at all (activity_changed stays False).
                seed = activity.phase_line(event.get("phase"))
                if seed and not activity_text:
                    activity_text = seed
            elif event_type == "tool":
                tool_id = str(event.get("id") or "")
                line = activity.tool_line(event.get("name"), event.get("detail"), event.get("category"))
                if tool_id and tool_id in activity_ids:
                    if str(event.get("status") or "") in activity.FAILED_TOOL_STATES:
                        marked = f"{line} ({event.get('status')})"
                        merged = activity.append_line(activity_text, marked)
                        if merged != activity_text:
                            activity_text = merged
                            activity_changed = True
                else:
                    if tool_id:
                        activity_ids[tool_id] = None
                    activity_text = activity.append_line(activity_text, line)
                    activity_changed = True
            state["cursor"] = max(state["cursor"], int(event.get("cursor") or 0))
        if activity_text:
            state["activity_text"] = activity.compact(activity_text)
            state["activity_ids"] = json.dumps(activity.prune_ids(activity_ids))
        if answer_addition:
            self.store.append_answer(task_id, "".join(answer_addition), state["cursor"])
            state.pop("cursor", None)
        self.store.update(task_id, **state)
        return activity_changed

    async def _apply_and_publish(self, runner, source, task_id, task, events, cursor):
        if self._apply_events(task, events, cursor):
            await self._publish_activity(runner, source, task_id)

    async def _publish_activity(self, runner, source, task_id):
        """Send the task's activity bubble once, then edit that one bubble in place (P1).

        Presentation only: the bubble carries no notify metadata (it is not the turn's reply) and
        a chat surface whose adapter cannot edit messages is skipped silently, so a surface with
        no activity rail never gets one message per tool instead.
        """
        # A /status refresh and the watcher may both reach the first send before it returns.
        async with self._activity_locks.setdefault(task_id, asyncio.Lock()):
            task = self.store.get_task(task_id)
            if not task or task["state"] != "LOCAL_TASK_ACTIVE":
                return
            message_id = str(task.get("activity_message_id") or "")
            sent_id = await publish_activity(runner, source, task.get("activity_text"), message_id)
            if sent_id and not message_id:
                self.store.update(task_id, activity_message_id=sent_id)

    async def _finalize_activity(self, runner, source, task_id, status):
        """Edit only an existing bubble once the host settles the task."""
        async with self._activity_locks.setdefault(task_id, asyncio.Lock()):
            task = self.store.get_task(task_id)
            if task and task.get("activity_message_id"):
                await publish_activity(runner, source, activity.final_line(status), task["activity_message_id"])

    async def _maybe_rollover(self, runner, source, task):
        turn_id = task.get("checkpoint_turn_id")
        if not turn_id:
            return False
        scope = await self._mind_scope()
        workspace = self.config["local_workspace_id"]
        for attempt in range(30):
            current = self.store.get_task(task["task_id"])
            if current is None or current.get("cancel_requested"):
                return False
            try:
                result = await asyncio.to_thread(
                    self.client.request, "POST", self._native_path(scope, f"{turn_id}/rollover"),
                    {"workspaceId": workspace}, timeout=30,
                )
            except ControlRoomError as error:
                if attempt < 3:
                    await asyncio.sleep(1)
                    continue
                self.store.update(task["task_id"], error=f"Ripcord verification failed: {error}")
                return False
            if result.get("ready") is True:
                self._note_host_contract(result)
                if self._host_continuation() is None:
                    await asyncio.to_thread(self._learn_host_continuation)
                try:
                    resume = self._native_start_body(
                        current, RESUME_QUESTION,
                        conversation_id=current.get("task_conversation_id"),
                        rollover=True, resume_from=turn_id,
                    )
                except ValueError as error:
                    self.store.update(task["task_id"], error=f"Ripcord resume failed: {error}")
                    return False
                try:
                    started = await asyncio.to_thread(
                        self.client.request, "POST", self._native_path(scope, "start"), resume, timeout=60
                    )
                except ControlRoomError as error:
                    self.store.update(task["task_id"], error=f"Ripcord resume failed: {error}")
                    return False
                self._note_host_contract(started)
                self.store.update(
                    task["task_id"], session_id=started.get("sessionId"), turn_id=started.get("turnId"),
                    cursor=0, answer="", checkpoint_turn_id=None, checkpoint_state="resumed",
                    awaiting_user=0, error=None, activity_text="", activity_ids="[]",
                )
                await self._send(runner, source, "Ripcord checkpoint verified. Resumed the same local task in a fresh context.")
                return True
            if result.get("ready") is False:
                await asyncio.sleep(1)
                continue
            self.store.update(task["task_id"], error="Ripcord checkpoint verification returned an invalid response.")
            return False
        self.store.update(task["task_id"], error="Ripcord checkpoint was not sealed before verification timeout.")
        return False

    async def _maybe_decide(self, runner, source, task):
        request_id = task.get("approval_request_id")
        if not request_id:
            return False
        detail = str(task.get("approval_detail") or "")
        safe_internal = detail.startswith("python3 /runtime/ripcord.py")
        if safe_internal:
            scope = await self._mind_scope()
            try:
                await asyncio.to_thread(
                    self.client.request, "POST", self._native_path(scope, f"{task['session_id']}/decide"),
                    {"requestId": request_id, "decision": "approve"}, timeout=30,
                )
            except ControlRoomError as error:
                self.store.update(task["task_id"], error=f"Could not approve internal ripcord step: {error}")
                return False
            self.store.update(task["task_id"], approval_request_id=None, approval_detail=None,
                              approval_kind=None, approval_notified=0)
            return True
        if not task.get("approval_notified"):
            self.store.update(task["task_id"], approval_notified=1)
            await self._send(runner, source,
                             "Local task needs approval for: " + (detail or "an agent tool") +
                             "\nUse /approve or /deny.")
        return False

    async def _recorded_turn_status(self, task):
        """What the host's own turn row says about this turn: ``(recorded, terminal_label)``.

        Read off the loop: the host call must never block the conversation. ``recorded`` is whether
        the host has a row for the turn at all — a host that is merely behind has none yet, which is
        not evidence the turn failed — and ``terminal_label`` is this service's own label once the
        row is terminal, else None (the host still records the turn as live).
        """
        conversation_id = task.get("task_conversation_id")
        turn_id = task.get("turn_id")
        if not conversation_id or not turn_id:
            return (False, None)
        scope = await self._mind_scope()
        try:
            turn = await asyncio.to_thread(
                self.client.turn, scope, conversation_id, turn_id, timeout=WATCH_POLL_TIMEOUT)
        except ControlRoomError:
            return (False, None)
        if not isinstance(turn, dict):
            return (False, None)
        label = {"complete": "completed", "completed": "completed", "failed": "failed",
                 "canceled": "cancelled", "cancelled": "cancelled",
                 "interrupted": "failed"}.get(str(turn.get("state") or ""))
        return (True, label)

    async def _watch(self, runner, source, task_id):
        """Watch one live local-task turn to its end.

        Control Room is a hard dependency, so a host that is away (unreachable, timing out,
        draining or 5xx) is waited out with exponential backoff — the task stays ACTIVE and the
        watcher keeps watching — rather than settled as failed; one notice marks the outage and its
        recovery is reported. A host that ANSWERS but has no record of the turn is reconciled
        against the host's own turn row before anything is settled. Every read is bound to the
        turn's identity (session, turn): a watcher from a superseded turn can never settle the
        successor that replaced it.
        """
        misses = 0
        away_notified = False
        while True:
            task = self.store.get_task(task_id)
            if task is None:
                return
            if task["state"] == "FINALIZING_LOCAL_TASK":
                await self._finalize(runner, source, task_id)
                return
            if task["state"] not in ("STARTING_LOCAL_TASK", "LOCAL_TASK_ACTIVE"):
                return
            if task.get("awaiting_user"):
                return
            identity = (task.get("session_id"), task.get("turn_id"))
            scope = await self._mind_scope()
            try:
                result = await asyncio.to_thread(
                    self.client.request, "GET",
                    self._native_path(scope, f"{task['session_id']}/events?after={int(task.get('cursor') or 0)}"),
                    None, timeout=WATCH_POLL_TIMEOUT,
                )
            except ControlRoomError as error:
                if _host_is_away(error):
                    misses += 1
                    if misses >= WATCH_NOTICE_AFTER and not away_notified:
                        away_notified = True
                        await self._send(runner, source,
                                         "Control Room is not answering; the local task is still "
                                         "running and I will keep watching.")
                    await asyncio.sleep(min(WATCH_BACKOFF_BASE_SECONDS * (2 ** (misses - 1)),
                                            WATCH_BACKOFF_MAX_SECONDS))
                    continue
                # The host answered, but has no record of this turn: the runtime that owned it is
                # gone. Reconcile against the host's own turn row before calling the task failed.
                current = self.store.get_task(task_id)
                if current is None or (current.get("session_id"), current.get("turn_id")) != identity:
                    continue  # a successor turn owns the conversation now; this watcher is stale
                recorded, terminal = await self._recorded_turn_status(current)
                if not recorded:
                    misses += 1
                    if misses >= RECONCILE_MISSES_BEFORE_FAILURE:
                        self.store.update(task_id, state="FINALIZING_LOCAL_TASK", final_status="failed",
                                          error=f"Local task interrupted: {error}",
                                          outcome=f"Local task interrupted before completion: {error}")
                        await self._finalize(runner, source, task_id)
                        return
                    await asyncio.sleep(WATCH_POLL_INTERVAL)
                    continue
                if terminal is None:
                    misses = 0  # the host still records the turn as live: the events read lagged
                    await asyncio.sleep(WATCH_POLL_INTERVAL)
                    continue
                result = {"events": [], "cursor": current.get("cursor") or 0, "status": terminal}
            if away_notified:
                away_notified = False
                await self._send(runner, source,
                                 "Control Room is answering again; still watching the local task.")
            misses = 0
            events = result.get("events") or []
            cursor = int(result.get("cursor") or task.get("cursor") or 0)
            current = self.store.get_task(task_id)
            if current is None:
                return
            if (current.get("session_id"), current.get("turn_id")) != identity:
                # A successor turn owns the conversation now (a rollover, a steer or a resume
                # replaced this one): this read is stale and must settle nothing.
                continue
            await self._apply_and_publish(runner, source, task_id, current, events, cursor)
            task = self.store.get_task(task_id)
            if task is None:
                return
            if task.get("awaiting_user"):
                question = _checkpoint_question(task.get("answer") or "")
                await self._send(runner, source,
                                 "Local task checkpoint is waiting for your reply.\n\n" + question)
                return
            if task.get("checkpoint_turn_id"):
                resumed = await self._maybe_rollover(runner, source, task)
                if resumed:
                    continue
                task = self.store.get_task(task_id)
                if task and task.get("error"):
                    # Leave the task observable and recoverable; the error is
                    # surfaced on status and the user can cancel or retry.
                    await self._send(runner, source,
                                     "Local task checkpoint needs attention: " + task["error"])
                    return
            if task.get("approval_request_id"):
                decided = await self._maybe_decide(runner, source, task)
                if decided:
                    continue
                task = self.store.get_task(task_id)
            status = result.get("status")
            if status in ("completed", "failed", "cancelled"):
                final_status = status
                if task.get("cancel_requested"):
                    final_status = "cancelled"
                pending_steer = self.store.next_steer(task_id)
                if pending_steer is not None and final_status == "completed":
                    try:
                        body = self._native_start_body(
                            task, "User steering for the active local task:\n\n" + pending_steer["text"],
                            conversation_id=task.get("task_conversation_id"), rollover=True,
                        )
                    except ValueError as error:
                        self.store.update(task_id, state="FINALIZING_LOCAL_TASK", final_status="blocked",
                                          error=f"Could not deliver queued steering: {error}")
                        await self._finalize(runner, source, task_id)
                        return
                    try:
                        started = await asyncio.to_thread(
                            self.client.request, "POST", self._native_path(scope, "start"), body, timeout=60
                        )
                    except ControlRoomError as error:
                        self.store.update(task_id, state="FINALIZING_LOCAL_TASK", final_status="blocked",
                                          error=f"Could not deliver queued steering: {error}")
                        await self._finalize(runner, source, task_id)
                        return
                    self.store.mark_steer(pending_steer["id"])
                    # A new turn's activity replaces the old: the bubble is kept (one per task),
                    # its text and consumed ids start again so new tool events render.
                    self.store.update(task_id, session_id=started.get("sessionId"),
                                      turn_id=started.get("turnId"), cursor=0, answer="",
                                      checkpoint_turn_id=None, checkpoint_state=None, error=None,
                                      activity_text="", activity_ids="[]")
                    await self._send(runner, source, "Applied queued steering as the next local-task step.")
                    continue
                await self._settle_terminal(runner, source, task, final_status)
                return
            await asyncio.sleep(WATCH_POLL_INTERVAL)

    # -- on-demand commands ------------------------------------------------------
    async def refresh(self, runner, source, task):
        if task["state"] != "LOCAL_TASK_ACTIVE" or task.get("awaiting_user") or not task.get("session_id"):
            return task
        scope = await self._mind_scope()
        try:
            result = await asyncio.to_thread(
                self.client.request, "GET",
                self._native_path(scope, f"{task['session_id']}/events?after={int(task.get('cursor') or 0)}"),
                None, timeout=30,
            )
        except ControlRoomError:
            return task
        events = result.get("events") or []
        cursor = int(result.get("cursor") or task.get("cursor") or 0)
        if self._apply_events(task, events, cursor):
            await self._publish_activity(runner, source, task["task_id"])
        task = self.store.get_task(task["task_id"])
        if task and task.get("checkpoint_turn_id") and result.get("status") in ("completed", "failed", "cancelled"):
            resumed = await self._maybe_rollover(runner, source, task)
            if resumed:
                return self.store.get_task(task["task_id"])
            task = self.store.get_task(task["task_id"])
        if task and result.get("status") in ("completed", "failed", "cancelled") and not task.get("checkpoint_turn_id"):
            final_status = result["status"]
            if task.get("cancel_requested"):
                final_status = "cancelled"
            await self._settle_terminal(runner, source, task, final_status)
            return self.store.get_task(task["task_id"])
        if task and task["state"] == "LOCAL_TASK_ACTIVE":
            self.ensure_watcher(runner, source, task["task_id"])
        return task

    async def status_text(self, runner, source, thread_key):
        task = self.store.active_task(thread_key)
        if task is None:
            return "No task selected. Use /tasks to see active work."
        task = await self.refresh(runner, source, task)
        state = task.get("state")
        if state == "CHAT":
            return f"Local task finished ({task.get('final_status')}). Back in chat."
        lines = [
            f"Local task: {state.replace('_', ' ').lower()}",
            f"Objective: {task.get('objective')}",
            f"Agreed scope: {task.get('agreed_scope')}",
        ]
        if task.get("checkpoint_state"):
            lines.append(f"Checkpoint: {task.get('checkpoint_state')}")
        if task.get("approval_request_id"):
            lines.append(f"Approval pending: {task.get('approval_detail') or 'agent tool'}")
        if task.get("awaiting_user"):
            lines.append("Waiting for your reply to the checkpoint.")
        if task.get("cancel_requested"):
            lines.append("Cancellation requested.")
        if task.get("outcome"):
            # P5: the full report, verbatim — the channel gets one sentence, /status is where the
            # detail lives, so nothing here is capped away.
            lines.append("Outcome: " + str(task["outcome"]).strip())
            if task.get("verified_results"):
                lines.append("Verified: " + str(task["verified_results"]).strip())
            if task.get("outstanding_items"):
                lines.append("Outstanding: " + str(task["outstanding_items"]).strip())
            if task.get("error"):
                lines.append("Error: " + str(task["error"]).strip())
        else:
            if task.get("error"):
                lines.append(f"Attention: {task.get('error')}")
            if task.get("answer"):
                lines.append("Latest: " + task["answer"][-800:])
        queued = self.store.queue_count(thread_key)
        if queued:
            lines.append(f"Queued chat messages: {queued}")
        return "\n".join(lines)

    def last_report_text(self, thread_key):
        """The newest finished task's full report for ``/status`` in chat mode, or "".

        The completion notice is one sentence and points here; the structured report (P5) is read
        back from the row the task settled in, so the pointer is never a broken promise.
        """
        task = self.store.latest_task(thread_key)
        if task is None or not str(task.get("outcome") or "").strip():
            return ""
        lines = [f"Last local task: {task.get('final_status') or 'finished'}."]
        if task.get("objective"):
            lines.append(f"Objective: {task['objective']}")
        lines.append("Outcome: " + str(task["outcome"]).strip())
        if task.get("verified_results"):
            lines.append("Verified: " + str(task["verified_results"]).strip())
        if task.get("outstanding_items"):
            lines.append("Outstanding: " + str(task["outstanding_items"]).strip())
        if task.get("error"):
            lines.append("Error: " + str(task["error"]).strip())
        return "\n".join(lines)

    async def steer(self, runner, source, thread_key, message):
        task = self.store.active_task(thread_key)
        if task is None:
            return "No active local task to steer."
        if task.get("awaiting_user"):
            return "The local task is waiting for your reply to its checkpoint; send a normal message to continue."
        if task["state"] != "LOCAL_TASK_ACTIVE" or not task.get("session_id"):
            return "The local task is not running."
        scope = await self._mind_scope()
        try:
            await asyncio.to_thread(
                self.client.request, "POST", self._native_path(scope, f"{task['session_id']}/steer"),
                {"message": message}, timeout=30,
            )
        except ControlRoomError as error:
            if "does not support mid-turn steering" in str(error):
                self.store.add_steer(task["task_id"], message)
                return "This runtime does not support mid-turn steering; I queued that instruction for the next local-task step."
            return f"Could not steer the local task: {error}"
        return "Steer sent to the active local task."

    async def decide(self, runner, source, thread_key, decision):
        task = self.store.active_task(thread_key)
        if task is None:
            return "No active local task."
        request_id = task.get("approval_request_id")
        if not request_id or not task.get("session_id"):
            return "No approval is pending for the local task."
        scope = await self._mind_scope()
        try:
            await asyncio.to_thread(
                self.client.request, "POST", self._native_path(scope, f"{task['session_id']}/decide"),
                {"requestId": request_id, "decision": decision}, timeout=30,
            )
        except ControlRoomError as error:
            return f"Could not {decision} the local task approval: {error}"
        self.store.update(task["task_id"], approval_request_id=None, approval_detail=None,
                          approval_kind=None, approval_notified=0)
        self.ensure_watcher(runner, source, task["task_id"])
        return f"Local task approval {decision}d."

    async def ripcord(self, runner, source, thread_key):
        task = self.store.active_task(thread_key)
        if task is None:
            return "No active local task."
        if task.get("awaiting_user"):
            return "The local task is already waiting at a checkpoint."
        if task["state"] != "LOCAL_TASK_ACTIVE" or not task.get("session_id"):
            return "The local task is not running."
        scope = await self._mind_scope()
        try:
            await asyncio.to_thread(
                self.client.request, "POST", self._native_path(scope, f"{task['session_id']}/ripcord"),
                {}, timeout=30,
            )
        except ControlRoomError as error:
            return f"Could not request ripcord: {error}"
        return "Ripcord requested for the active local task."

    async def cancel(self, runner, source, thread_key):
        task = self.store.active_task(thread_key)
        if task is None:
            return "No active local task to cancel."
        if task["state"] == "FINALIZING_LOCAL_TASK":
            return "The local task is already finishing."
        if not task.get("session_id"):
            # Nothing was ever started on a host: the task is Mercury's own to end now.
            self.store.update(task["task_id"], state="FINALIZING_LOCAL_TASK",
                              final_status="cancelled", outcome="Local task cancelled by the user.",
                              cancel_requested=1)
            await self._finalize(runner, source, task["task_id"])
            return "Local task cancelled. Returning to chat."
        if task.get("awaiting_user"):
            # A checkpointed turn has no live turn for ``/cancel`` to reach, so clear the checkpoint
            # it was waiting on; the host still owns the session and must confirm the cancellation
            # before the task returns to chat.
            self.store.update(task["task_id"], awaiting_user=0, checkpoint_turn_id=None,
                              checkpoint_state=None)
        self.store.update(task["task_id"], cancel_requested=1)
        scope = await self._mind_scope()
        try:
            await asyncio.to_thread(
                self.client.request, "POST", self._native_path(scope, f"{task['session_id']}/cancel"),
                {}, timeout=30,
            )
        except ControlRoomError as error:
            self.store.update(task["task_id"], error=str(error))
            return "Cancellation requested; the runtime reported: " + str(error)
        self.ensure_watcher(runner, source, task["task_id"])
        return "Cancelling the active local task. I'll return to chat when it stops."

    async def resume_after_user(self, runner, source, thread_key, text):
        task = self.store.active_task(thread_key)
        if task is None or not task.get("awaiting_user"):
            return None
        scope = await self._mind_scope()
        try:
            body = self._native_start_body(task, text,
                                           conversation_id=task.get("task_conversation_id"),
                                           rollover=True)
        except ValueError as error:
            return f"Could not resume the local task: {error}"
        try:
            started = await asyncio.to_thread(
                self.client.request, "POST", self._native_path(scope, "start"), body, timeout=60
            )
        except ControlRoomError as error:
            self.store.update(task["task_id"], error=f"Could not resume local task: {error}")
            return f"Could not resume the local task: {error}"
        self.store.update(task["task_id"], session_id=started.get("sessionId"), turn_id=started.get("turnId"),
                          cursor=0, answer="", awaiting_user=0, checkpoint_turn_id=None,
                          checkpoint_state=None, error=None, activity_text="", activity_ids="[]")
        self.ensure_watcher(runner, source, task["task_id"])
        return "Continuing the local task with your reply."

    # -- finalization and return to chat ----------------------------------------
    async def recover_queued(self, runner, source, thread_key):
        """Run what the durable queue still holds for this conversation, oldest first.

        Three passes: a reply whose turn already ran is re-sent without re-running inference
        (bounded, receipt-checked); a message the host died inside (claimed, never settled) is
        reported and retired rather than re-run — it may have been partly actioned; and every
        message that never started runs exactly once (each row is claimed atomically before its
        turn). The replies those turns produce are delivered by the same durable path.
        """
        if runner._delivery_adapter_for(source) is None:
            # No transport now: nothing can be delivered, and every owed row keeps its state so a
            # later pass (or boot) delivers it. Not a delivery attempt.
            return
        await self._drain_queued_deliveries(runner, source, thread_key)
        for stale in self.store.started_queued(thread_key):
            await self._send(runner, source,
                             "A message queued before the restart may have been partly actioned, so I "
                             "did not run it again. Send it again if the answer never arrived.")
            self.store.finish_queued(stale["id"], error="Host restarted during this queued message",
                                     status="interrupted")
        # A queued message may itself start a local task (a validated request): that task then owns
        # the conversation, and the rows behind it must stay queued for its own end-of-task drain.
        while self.store.active_task(thread_key) is None:
            queued = self.store.claim_queued(thread_key)
            if queued is None:
                break
            await self._run_queued(runner, source, queued)
        await self._drain_queued_deliveries(runner, source, thread_key)

    async def _run_queued(self, runner, source, queued):
        """Run one claimed queued message's turn, then hand its reply to the delivery path.

        Inference happens exactly once, and the row is dispatched by the SAME dispatcher a live input
        uses — routed by the same live rules (mode, commands, one lifecycle) — so a queued message
        can never take a second, divergent path. The rebuilt event carries the row's durable identity,
        so the dispatcher records no second in-flight row. The reply is STORED before it is sent
        (:meth:`LocalStore.record_queued_reply`), so a failed or ambiguous send is retried by
        re-sending the reply alone — never by running the turn again.
        """
        from .gateway import QueuedInput, dispatch_mercury_input
        event = QueuedInput(queued["text"], json.loads(queued.get("files_json") or "[]"),
                            queued.get("message_id"), queued["id"])
        try:
            reply = str(await dispatch_mercury_input(runner, event, source, {"id": None}, service=self) or "")
            if not reply.strip():
                reply = "I couldn't produce a reply to the queued message. Nothing was claimed as saved."
        except (ControlRoomError, OSError, RuntimeError, ValueError) as error:
            notice = f"I couldn't answer the queued message; it was not saved: {error}"
            if runner._delivery_adapter_for(source) is None:
                self.store.finish_queued(queued["id"], error=str(error)[:2000], status="failed")
                return
            self.store.record_queued_reply(queued["id"], notice, final_status="failed")
            await self._deliver_queued_reply(runner, source, queued["id"])
            return
        self.store.record_queued_reply(queued["id"], reply)
        if runner._delivery_adapter_for(source) is None:
            return  # stays in 'delivery'; a later recovery sends the stored reply
        await self._deliver_queued_reply(runner, source, queued["id"])

    async def _deliver_queued_reply(self, runner, source, queue_id):
        """Claim and deliver one stored reply; True once acknowledged, retired or owned elsewhere."""
        claimed = self.store.claim_queued_delivery(None, queue_id)
        if claimed is None:
            # Already acknowledged, retired, or waiting out its backoff: nothing to send now.
            return True
        return await self._deliver_claimed_queued_reply(runner, source, claimed)

    async def _drain_queued_deliveries(self, runner, source, thread_key):
        """Deliver every stored reply this conversation still owes, oldest first."""
        while True:
            claimed = self.store.claim_queued_delivery(thread_key)
            if claimed is None:
                return
            await self._deliver_claimed_queued_reply(runner, source, claimed)

    async def _deliver_claimed_queued_reply(self, runner, source, claimed):
        """Send one claimed reply, reconciling an ambiguous claim against adapter evidence."""
        adapter = runner._delivery_adapter_for(source)
        reply_to = claimed.get("message_id")
        if claimed.get("delivery_ambiguous") and delivery_evidence(adapter, reply_to):
            # A dead process claimed this send and the adapter attests the reply went out.
            self.store.ack_queued_delivery(claimed["id"])
            return True
        delivered = await self._send(runner, source, str(claimed.get("reply") or ""),
                                     reply_to=reply_to)
        if not delivered:
            self.store.fail_queued_delivery(claimed["id"], "the adapter reported a failed send")
            return False
        self.store.ack_queued_delivery(claimed["id"])
        return True

    async def _final_answer(self, task):
        """The host's own recorded answer for this turn, or the accumulated deltas as a fallback.

        P3: completion is the host's turn row — ``answer`` is the answer the host captured and
        recorded, and the turn's terminal state is the completion — never the concatenated
        assistant narration Mercury watched go by. Control Room owns that record; a host that
        answers without one (or a turn row not yet written) degrades to the deltas Mercury saw.
        """
        conversation_id = task.get("task_conversation_id")
        turn_id = task.get("turn_id")
        if conversation_id and turn_id:
            scope = await self._mind_scope()
            try:
                turn = await asyncio.to_thread(
                    self.client.turn, scope, conversation_id, turn_id, timeout=WATCH_POLL_TIMEOUT)
            except ControlRoomError:
                turn = None
            if isinstance(turn, dict) and isinstance(turn.get("answer"), str) and turn["answer"].strip():
                return turn["answer"]
        return str(task.get("answer") or "")

    async def _settle_terminal(self, runner, source, task, final_status):
        """Settle a terminal turn from the host's own answer, then deliver the notice.

        Shared by the watcher and the on-demand refresh, so the outcome a user sees is the same
        whichever path observed the turn end (P3).
        """
        answer = await self._final_answer(task)
        report = _structured_report(answer)
        self.store.update(task["task_id"], state="FINALIZING_LOCAL_TASK",
                          final_status=final_status,
                          outcome=report.get("outcome") or answer,
                          verified_results=report.get("verified") or task.get("verified_results") or "",
                          outstanding_items=report.get("outstanding") or task.get("outstanding_items") or "")
        await self._finalize(runner, source, task["task_id"])

    async def _finalize(self, runner, source, task_id):
        task = self.store.get_task(task_id)
        if task is None:
            return
        if not self.store.claim_completion(task_id):
            # Another finalizer already sent completion. Still make sure a
            # persisted FINALIZING state returns to CHAT without a second notice.
            if task.get("state") == "FINALIZING_LOCAL_TASK":
                self.store.update(task_id, state="CHAT", finished_at=_now())
            return
        task = self.store.get_task(task_id) or task
        status = task.get("final_status") or "completed"
        # P5: the channel gets one plain sentence; the full structured report (Outcome/Verified/
        # Outstanding/Error) is never truncated away — it is what /status reads back.
        head = {"completed": "Local task done", "cancelled": "Local task cancelled",
                "blocked": "Local task blocked", "failed": "Local task failed"}.get(
                    status, "Local task finished")
        detail = _first_line(task.get("error") if status != "completed" else task.get("outcome"))
        if not detail:
            detail = _first_line(task.get("outcome"))
        mention, allowed = mention_for(origin_from_source(source))
        sentence = f"{head}: {detail.rstrip('.')}." if detail else f"{head}."
        text = f"{mention} {sentence}" if mention else sentence
        text += " Full report: /status."
        delivered = await self._send(
            runner, source, text, metadata={"allowed_mentions": allowed} if allowed else None)
        await self._finalize_activity(runner, source, task_id, status)
        if not delivered and self.store.release_completion(task_id):
            # The task has already happened; only its final notice is owed. Keep the row in
            # FINALIZING_LOCAL_TASK so a later finalize re-sends the same notice (bounded by
            # COMPLETION_MAX_ATTEMPTS) rather than returning to chat on a notice never delivered.
            return
        updates = {"state": "CHAT", "finished_at": _now()}
        if status == "cancelled":
            # A cancelled task is terminal: no decision is pending and no checkpoint will be
            # continued, so none of that state may outlive it in the row a restart reads.
            updates.update(
                approval_request_id=None, approval_detail=None, approval_kind=None,
                approval_notified=0, awaiting_user=0,
                checkpoint_turn_id=None, checkpoint_state=None)
        self.store.update(task_id, **updates)
        await self.recover_queued(runner, source, task["thread_key"])

    async def recover(self, runner, source, thread_key):
        task = self.store.active_task(thread_key)
        if task is None:
            return
        if task["state"] == "STARTING_LOCAL_TASK":
            self.store.update(task["task_id"], state="FINALIZING_LOCAL_TASK", final_status="blocked",
                              outcome="Local task was interrupted during the start transition.",
                              error="Host restarted before the runtime started.", finished_at=_now())
            await self._finalize(runner, source, task["task_id"])
            return
        if task["state"] == "FINALIZING_LOCAL_TASK":
            await self._finalize(runner, source, task["task_id"])
            return
        if task.get("awaiting_user"):
            return
        if task.get("runtime_id") == "local-fallback":
            watcher = self.watchers.get(task["task_id"])
            if watcher is not None and not watcher.done():
                return
            self.store.update(task["task_id"], state="FINALIZING_LOCAL_TASK", final_status="failed",
                              outcome="The obsolete Control Room-down fallback task was interrupted.",
                              error="Personal Control Room is a hard dependency; fallback mode is not run.")
            await self._finalize(runner, source, task["task_id"])
            return
        watcher = self.watchers.get(task["task_id"])
        if watcher is None or watcher.done():
            self.ensure_watcher(runner, source, task["task_id"])
