"""Mercury's conversational tool layer for Control Room's simple-chat card.

Control Room's dedicated personal host owns the established chat lifecycle:
fresh turn, continuation receipts, recall, and Mycelium capture. A card on
that host points its OpenAI-compatible provider at this loopback proxy. The
proxy forwards the model request to the configured upstream model, adds
Mercury's ordinary chat tools (skills, worker memory, Lantern Line worker
dispatch/status/cancel), runs their tool loop locally, and returns a final
message to Control Room so Control Room records the single exchange exactly
as it does for any card.

Worker dispatch is asynchronous and owned by Control Room; this proxy keeps
only an operational dispatch record and checks status on demand.
"""
from __future__ import annotations

import hmac
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

from . import chat_activity, core_routes, identity, workshop
from .control_room import ControlRoomClient, ControlRoomError
from .cores import CoreDirectory, CoreSelectionStore
from .dispatch_view import (MAX_RESULT_PAGE, TERMINAL_STATES, _dispatch_brief,
                            _host_turn_completed_at, _short_question, _status_payload)
from .dispatch_events import EventSubscriptions, identity_columns, validate_lifecycle_kinds
from .tool_surface import MERCURY_PROMPT, TOOLS, _HOST_CONTEXT_TOOLS
from .history import format_jst, parse_timestamp
from .settings import (SettingsError, cores_payload, operator_session, select_core,
                       storage_payload)
from .skills import SkillError, SkillLibrary
from .notifications import NotificationError, validate_event
from .administration import (ADMIN_MAX_BODY, AdminError, SERVICE, admin_describe,
                             admin_operation, admin_secret, notify_secret, validate_operation)

HOME = Path.home()
PERSONAL_ROOT = Path(os.environ.get("MERCURY_PERSONAL_ROOT", HOME / ".local/share/mercury/mycelium"))
WORKER_ROOT = Path(os.environ.get("MERCURY_WORKER_ROOT", HOME / ".local/share/control-room/personal"))
WORKER_PORT = int(os.environ.get("MERCURY_WORKER_PORT", "8765"))
PERSONAL_PORT = int(os.environ.get("MERCURY_PERSONAL_PORT", "8877"))
WORKER_MIND = os.environ.get("MERCURY_WORKER_MIND") or identity.config().get("worker_mind", "")
# The workspace a dispatch runs in when the caller names none: the surface binding's own
# implicit default. A dispatch may name another workspace Control Room granted, and then that
# explicit choice — not this default — is what runs and what the registry records. This is
# never used as a fallback for a refused selection.
WORKER_WORKSPACE = os.environ.get("MERCURY_WORKER_WORKSPACE", "9e3cdbc3392e109be211035a")
SKILLS_CONFIG = HOME / ".local/share/mercury/config.json"

# The identity ledger: one live turn per (mycelium, conversation). It is process-local state and
# deliberately not persisted: see docs/mercury/IDENTITY.md for the restart consequence.
IDENTITY_LEDGER = identity.AdmissionLedger()


def served_mycelium():
    """The mycelium id this proxy serves for Control Room identity claims.

    ``MERCURY_MYCELIUM_ID``, else ``mycelium_id`` in Mercury's config (the personal mind id
    ``scripts/setup_stage_b.py`` provisions). Empty means no mycelium is served, and every
    identity claim fails closed.
    """
    value = os.environ.get("MERCURY_MYCELIUM_ID", "")
    if value:
        return value
    value = identity.config().get("mycelium_id")
    return value if isinstance(value, str) else ""


def verify_identity_request(headers, *, now=None):
    """Verify and admit one request's Control Room identity claim.

    Returns ``None`` for a request that makes no claim (the legacy direct route), the admitted
    :class:`identity.Admission` for a verified one, and raises :class:`identity.IdentityRejection`
    with the HTTP status the proxy answers for anything else. The claim is verified against the
    configured endpoint bearer, refused unless its mycelium is the one this proxy serves, and
    admitted by the live-turn ledger.
    """
    admission = identity.verify(headers, key=identity.configured_bearer(), now=now)
    if admission is None:
        return None
    served = served_mycelium()
    if not served or admission.mycelium != served:
        raise identity.IdentityRejection(
            403, "Mercury refuses a turn from a mycelium this proxy does not serve.")
    IDENTITY_LEDGER.admit(admission, now=now)
    return admission


_ADMISSION = threading.local()


def current_admission():
    """The admitted identity of the request this thread is running, or ``None`` (legacy)."""
    return getattr(_ADMISSION, "value", None)


def _skills_dir():
    if os.environ.get("MERCURY_SKILLS_DIR"):
        return Path(os.environ["MERCURY_SKILLS_DIR"])
    try:
        configured = json.loads(SKILLS_CONFIG.read_text(encoding="utf-8")).get("skills_dir")
        if configured:
            return Path(configured)
    except (OSError, ValueError):
        pass
    return HOME / ".local/share/mercury/skills"


SKILLS_DIR = _skills_dir()
SKILL_HISTORY = Path(os.environ.get("MERCURY_SKILL_HISTORY", HOME / ".local/share/mercury/skill-history"))
UPSTREAM_ENV = Path(os.environ.get("MERCURY_UPSTREAM_ENV", HOME / ".local/share/mercury/upstream.env"))
STATE_DB = Path(os.environ.get("MERCURY_STATE_DB", HOME / ".local/share/mercury/mercury.sqlite3"))
UPSTREAM_BASE = os.environ.get("MERCURY_UPSTREAM_BASE", "https://openrouter.ai/api/v1").rstrip("/")
# The port this proxy listens on; a routed turn that resolves back to it is refused.
PROXY_PORT = int(os.environ.get("MERCURY_PROXY_PORT", "8878"))
MAX_BODY = 8 * 1024 * 1024
NOTIFY_MAX_BODY = 8192
MAX_CATALOG = 4 * 1024 * 1024
MAX_TOOL_RESULT = 24_000
MAX_LOOP = 8
# Ceiling on the page lantern_worker_result will serve; the page budget itself
# (MAX_RESULT_PAGE) and the dispatch vocabulary live in mercury/dispatch_view.py.
MAX_RESULT_PAGE_LIMIT = 16_000
# Capability names a dispatch may declare as needed. The list is closed, so an
# unknown name is rejected instead of silently skipping the check. Which surface
# has which capability is Control Room's configuration, never assumed here.
REQUIRED_CAPABILITIES = ("research", "repository_edit", "shell", "git")
# Control Room's own final turn states, mapped onto this registry's statuses.
# native_runtime finishes a turn as complete/failed/interrupted/canceled and
# writes the whole report into the turn row before any presentation.
TURN_STATES = {"complete": "completed", "failed": "failed",
               "interrupted": "cancelled", "canceled": "cancelled"}
# Control Room's checkpoint continuation, as its native API reports it: a turn carries a computed
# ``continuation`` {state, owner, sessionId, message} and a ``terminal`` flag that is true only
# once that turn's whole successor chain in the same conversation has resolved. Mercury never
# reads continuation progress off a stage event or a state name, only off these fields.
# ``start`` accepts ``continuationOwner`` only together with a rollover (or resume) request, so an
# IDE dispatch asks for host-owned adaptive rollover as one pair.
HOST_OWNER = "host"
# How long a negative capability verdict is trusted before the host is checked again, so a
# Control Room that gains the contract is picked up without restarting Mercury.
CONTINUATION_RETRY_AFTER = 600.0
# Bound on one chain walk. Control Room nests continuations at most 8 deep and the walk stops at
# the first turn without a successor, so this only ever ends a cycle.
CHAIN_LIMIT = 16
# Steering a dispatch, split into two independent facts that are never conflated. ``steer_state``
# is what Control Room did with the request — it took it (accepted), refused it (refused), or its
# live runtime does not offer mid-turn steering (unsupported). ``steer_delivery`` is whether the
# text is confirmed to have landed in the live turn's input; acceptance is not delivery, and
# ``not_attempted`` marks a refusal the host never saw.
STEER_STATES = ("accepted", "refused", "unsupported")
STEER_DELIVERIES = ("not_attempted", "unconfirmed", "confirmed")
# A continuation state in which the successor turn is armed but not yet running: there is no live
# turn to steer, and the predecessor that armed it has already finished.
STEER_UNSTARTED = ("pending", "waiting", "starting")
# Control Room's steer route returns no delivery receipt and exposes no live-input or pending-queue
# read, so Mercury can prove the host accepted a steer but never that it landed in the running
# turn's input. This is the one host-API gap behind the accepted/unconfirmed split, reported
# verbatim rather than faked.
STEER_DELIVERY_NOTE = (
    "Control Room's steer route returns no delivery receipt and exposes no live-input read, so "
    "Mercury reports the host's acceptance and cannot confirm the text landed in the live turn's "
    "input.")
# Answering a durable decision pause. A pause leaves the dispatch running with no result until the
# user's own answer starts the one successor turn that continues the work; the outcome says exactly
# what happened. ``answered`` started that successor, ``duplicate`` means Control Room already had
# the decision answered and returned the same successor without starting a second, ``cancelled``
# the pause was withdrawn, ``unavailable`` the host holds no pending decision with that id for this
# dispatch, ``older_host`` the host carries no decision contract or answer route, and ``refused`` an
# obstacle that stopped the request before the host saw it. Every value but ``answered``/
# ``duplicate`` means this call started no turn, and nothing is ever invented or substituted.
DECISION_OUTCOMES = ("answered", "duplicate", "cancelled", "unavailable", "older_host", "refused")
# The assignment outcome a new dispatch asks the worker to state, so a finished
# turn is never read as a successful assignment. The registry reads the label
# line itself (_report_outcome); this text only asks the worker for it.
OUTCOME_INSTRUCTION = (
    "\n\nEnd your final report with one explicit outcome marker on its own line: "
    "\"Outcome: success\" when the assignment itself succeeded, or "
    "\"Outcome: failed - <one-line reason>\" when it did not. The marker states the "
    "assignment's outcome, not merely that your turn finished."
)
# Control Room's own auxiliary completions (running summary, memory writer and
# reviewer, dream packing) are tool-free one-shot system+user requests. They must
# reach the upstream model untouched, so the proxy passes them straight through.
# Every other request gets Mercury's conversational tools — including a chat turn
# whose card offers no recall or web tool, which has the same message shape and
# used to be mistaken for an auxiliary call, silently dropping Mercury's whole
# tool set for that turn.
AUXILIARY_SYSTEM_PREFIXES = (
    "You maintain a running summary of a conversation",
    "Extract durable memory claims supported by the supplied conversation",
    "Review the candidate memory claims against the supplied conversation",
    "Group related memory records for retrieval",
)


def _load_dotenv_value(path: Path, key: str) -> str:
    try:
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.strip().startswith(key + "="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    except OSError:
        pass
    return ""


def upstream_key() -> str:
    return (os.environ.get("MERCURY_UPSTREAM_API_KEY")
            or _load_dotenv_value(UPSTREAM_ENV, "OPENROUTER_API_KEY")
            or _load_dotenv_value(HOME / ".hermes/.env", "OPENROUTER_API_KEY"))


def _workspace_names(workspaces):
    return ", ".join(str(row.get("name") or row["id"]) for row in workspaces) or "none"


class Surfaces:
    """What each worker surface can actually do, read from Control Room's configuration.

    Control Room owns both channels, and each channel's reach is a property of how
    it runs rather than a guess made here:

    * The workbench channel is Control Room's card chat (``simple-chat``): one
      model exchange whose own tools are memory recall and, when the card allows
      it, the web. It has no workspace, so it can research but cannot edit a
      repository, run a shell or use Git.
    * The IDE channel is a native turn inside a workspace Control Room granted and
      driven by an agent runtime Control Room can launch there, so it can edit
      that repository and run its commands — exactly while that workspace is
      granted and that runtime is available, which Control Room reports. A dispatch
      names the granted workspace it runs in, or leaves it implicit and gets the
      surface binding's bound default.

    This class only reports and validates. It never chooses a surface, core or
    workspace: a dispatch is admitted for the target the caller named, or refused
    with what that target can actually do right now. ``select`` resolves an
    explicit workspace choice and never falls back to the bound one.
    """

    def __init__(self, client, *, workspace_id=WORKER_WORKSPACE):
        self.client = client
        self.workspace_id = workspace_id

    def workspaces(self):
        """Control Room's granted workspace directories (id and name)."""
        rows = self.client.request("GET", "/api/workspaces", timeout=30).get("workspaces") or []
        return [row for row in rows if isinstance(row, dict) and row.get("id")]

    @staticmethod
    def as_selection(row):
        """One granted row as the (id, name) pair the registry records and refusals list."""
        return {"id": row["id"], "name": str(row.get("name") or row["id"])}

    def select(self, value, *, workspaces=None):
        """Resolve an explicit workspace selection to exactly one granted workspace.

        Accepted forms are an exact workspace id and an exact name (compared without
        case): prefixes are NOT accepted, so nothing is ever guessed from a partial
        value. A value that matches more than one granted workspace, or none, is
        refused with the whole granted list — this never falls back to the bound
        workspace. Returns ``(workspace, None)`` or ``(None, refusal_payload)``.
        """
        value = str(value or "").strip()
        rows = self.workspaces() if workspaces is None else workspaces
        granted = [self.as_selection(row) for row in rows]
        if not granted:
            return None, {
                "error": f"Control Room has granted no workspaces, so '{value}' cannot be selected. "
                         "Nothing was started.",
                "selection": value, "granted_workspaces": granted,
            }
        chosen = next((row for row in granted if row["id"] == value), None)
        if chosen is None:
            folded = value.casefold()
            named = [row for row in granted if row["name"].casefold() == folded]
            if len(named) > 1:
                return None, {
                    "error": f"Ambiguous workspace selection '{value}': {len(named)} granted "
                             "workspaces share that name. Use the exact workspace id.",
                    "selection": value, "candidates": named, "granted_workspaces": granted,
                }
            chosen = named[0] if named else None
        if chosen is None:
            return None, {
                "error": f"No Control Room workspace is named or identified by '{value}'. Give a "
                         "granted workspace exactly by id or by name (prefixes are not accepted). "
                         "Nothing was started and the bound workspace was not substituted.",
                "selection": value, "granted_workspaces": granted,
            }
        return chosen, None

    def runtimes(self):
        """Control Room's agent runtimes, as it declares them."""
        rows = self.client.request("GET", "/api/ide-runtimes", timeout=30).get("runtimes") or []
        return [row for row in rows if isinstance(row, dict) and row.get("id")]

    @staticmethod
    def _runtime_for(card, runtimes):
        wanted = {str((card or {}).get("runtimeId") or ""), str((card or {}).get("cli") or "")}
        wanted.discard("")
        return next((row for row in runtimes if row["id"] in wanted), None)

    def describe(self, surface, card=None, *, workspaces=None, runtimes=None, workspace_id=None):
        """One surface's real reach now: capabilities, channel, workspace, runtime.

        ``workspace_id`` names the granted workspace a dispatch targets; omitted, it is
        the binding's bound workspace. The id always comes from the caller — this never
        picks a workspace — and an id Control Room has not granted yields no capability.
        """
        surface = str(surface or "").strip().lower()
        if surface == "workbench":
            return {
                "surface": "workbench", "channel": "simple-chat", "capabilities": ["research"],
                "workspace": None, "runtime": None,
                "note": ("Control Room's card chat runs one model exchange with no workspace, "
                         "so it can research but cannot edit a repository, run a shell or use Git."),
            }
        if surface != "ide":
            raise ControlRoomError(400, f"Unknown worker surface '{surface}'.")
        workspaces = self.workspaces() if workspaces is None else workspaces
        runtimes = self.runtimes() if runtimes is None else runtimes
        wanted = str(workspace_id or self.workspace_id)
        granted = next((row for row in workspaces if row["id"] == wanted), None)
        runtime = self._runtime_for(card, runtimes)
        capabilities, note = [], ""
        if granted is None:
            note = (f"Control Room has not granted workspace {wanted}; "
                    f"granted workspaces: {_workspace_names(workspaces)}.")
        elif runtime is None:
            note = (f"Control Room has no agent runtime for card "
                    f"{(card or {}).get('name') or (card or {}).get('id') or 'the worker core'} "
                    f"(cli/runtime {(card or {}).get('cli') or (card or {}).get('runtimeId') or 'unset'}), "
                    "so it cannot start a turn in this workspace.")
        elif not runtime.get("available"):
            note = f"Control Room reports runtime {runtime.get('name') or runtime['id']} unavailable."
        else:
            capabilities = ["research", "repository_edit", "shell", "git"]
        return {"surface": "ide", "channel": "native", "capabilities": capabilities,
                "workspace": granted, "runtime": runtime, "note": note}

    def summary(self):
        """Every worker surface with its real capabilities and Control Room's workspaces."""
        workspaces = self.workspaces()
        runtimes = self.runtimes()
        surfaces = [self.describe("workbench")]
        try:
            card = _resolve_worker_card(None)
        except ControlRoomError as error:
            card, card_error = None, str(error)
        else:
            card_error = None
        if card is None:
            surfaces.append({"surface": "ide", "channel": "native", "capabilities": [],
                             "workspace": None, "runtime": None,
                             "note": f"the worker core card could not be resolved: {card_error}"})
        else:
            described = self.describe("ide", card, workspaces=workspaces, runtimes=runtimes)
            described["core"] = {"id": card.get("id"), "name": card.get("name")}
            surfaces.append(described)
        return {"surfaces": surfaces, "workspaces": workspaces,
                "bound_workspace": self.workspace_id,
                "required_capabilities": list(REQUIRED_CAPABILITIES),
                "source": "Control Room configuration (/api/workspaces, /api/ide-runtimes, /api/core-presets)"}


class Dispatches(EventSubscriptions):
    def __init__(self, path=STATE_DB):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        with self._connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS dispatches(
                id TEXT PRIMARY KEY, surface TEXT NOT NULL, status TEXT NOT NULL,
                worker_mind TEXT, conversation_id TEXT, session_id TEXT,
                message TEXT, answer TEXT, error TEXT, created REAL, updated REAL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS discord_conversations(
                thread_key TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, updated REAL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS core_conversations(
                thread_key TEXT NOT NULL, core_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
                updated REAL NOT NULL, PRIMARY KEY(thread_key, core_id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS conversation_uids(
                thread_key TEXT PRIMARY KEY, conversation_uid TEXT NOT NULL, updated REAL NOT NULL)""")
            # Completion notifications live in this DB on purpose: they are operational dispatch
            # state, not recallable memory, and the gateway process that delivers them reads the
            # same registry through these tables (mercury/notify.py).
            db.execute("""CREATE TABLE IF NOT EXISTS notify_requests(
                id INTEGER PRIMARY KEY AUTOINCREMENT, dispatch_id TEXT NOT NULL,
                origin_question TEXT NOT NULL, created_at REAL NOT NULL,
                consumed INTEGER NOT NULL DEFAULT 0, thread_key TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS dispatch_watches(
                dispatch_id TEXT NOT NULL, thread_key TEXT NOT NULL,
                platform TEXT, chat_id TEXT, thread_id TEXT, scope_id TEXT, user_id TEXT,
                profile TEXT, message_id TEXT, conversation_uid TEXT, origin_question TEXT,
                requested_at REAL NOT NULL, claimed REAL, delivered REAL, closed INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
                PRIMARY KEY(dispatch_id, thread_key))""")
            self._add_column(db, "message_id", "TEXT", table="dispatch_watches")
            self._add_column(db, "core_id", "TEXT")
            # Additive and safe on an existing database: a row written before this change keeps
            # NULL here and reads as unassigned. It is never back-filled with the bound workspace,
            # which such a dispatch never named.
            self._add_column(db, "workspace_id", "TEXT")
            self._add_column(db, "workspace_name", "TEXT")
            # The continuation a dispatch rides. Control Room owns the chain; these columns keep
            # the one dispatch id Mercury was given and track the turns of that same dispatch as
            # attributes: the turn it is currently following, the continuation the host reported
            # for that turn, and whether the whole chain has resolved. A row written before this
            # change keeps NULL/0 and is read the previous way until a chain read settles it.
            for name, definition in (
                ("current_turn_id", "TEXT"), ("continuation_state", "TEXT"),
                ("continuation_owner", "TEXT"), ("continuation_message", "TEXT"),
                ("chain_terminal", "INTEGER NOT NULL DEFAULT 0"),
                # Dispatch timing and host activity. All nullable and additive: a row written
                # before this change keeps NULL for every one and reads as unknown, and nothing
                # is back-filled. ``executed_at`` is the host's own recorded turn completion time
                # (from the turn's provenance ``completedAt``), ``terminal_observed_at`` when
                # Mercury first saw the dispatch terminal, ``last_contact_at`` the last successful
                # status/refresh call to the host API (contact, not progress) and ``last_activity``
                # the host's own activity text read at that contact.
                ("executed_at", "REAL"), ("terminal_observed_at", "REAL"),
                ("last_contact_at", "REAL"), ("last_activity", "TEXT"),
                # The last steering attempt, with the two facts kept apart: ``steer_state`` what
                # the host did with the request, ``steer_delivery`` whether it is confirmed to
                # have landed in the live turn's input (never claimed without a receipt Control
                # Room does not send). Nullable and additive; a row written before this change
                # reads as never steered.
                ("steer_state", "TEXT"), ("steer_delivery", "TEXT"),
                ("steer_turn_id", "TEXT"), ("steer_at", "REAL"), ("steer_reason", "TEXT"),
                # The durable decision-pause a dispatch is riding, when Control Room holds one.
                # ``decision_id``/``decision_state``/``decision_question`` are the host's own
                # ``pendingDecision`` fields; ``decision_turn_id`` is the paused turn the answer
                # route is addressed by (the decision survives a successor, so the dispatch's
                # ``current_turn_id`` alone cannot address it), ``decision_successor_id`` the one
                # successor an answer started, ``decision_message`` Control Room's own reason text
                # and ``decision_created_at`` the host's ISO stamp. Nullable and additive: a row
                # written before this change reads as never paused, and nothing is back-filled.
                ("decision_id", "TEXT"), ("decision_state", "TEXT"), ("decision_question", "TEXT"),
                ("decision_turn_id", "TEXT"), ("decision_successor_id", "TEXT"),
                ("decision_message", "TEXT"), ("decision_created_at", "TEXT"),
                ("decision_at", "REAL"),
            ):
                self._add_column(db, name, definition)
            db.execute("""CREATE TABLE IF NOT EXISTS host_capabilities(
                host TEXT PRIMARY KEY, continuation INTEGER NOT NULL, checked REAL NOT NULL)""")
            self._init_event_tables(db)
            # The verified Control Room identity that recorded a notification request or a
            # dispatch origin, when the turn that recorded it carried one. Nullable and additive:
            # a legacy row (no identity) keeps NULL in every column and is read by the prompt-text
            # queries exactly as before, while an identity row is read only by its conversation.
            for table in ("notify_requests", "dispatch_origins"):
                self._add_column(db, "mycelium", "TEXT", table=table)
                self._add_column(db, "conversation_id", "TEXT", table=table)
                self._add_column(db, "turn_id", "TEXT", table=table)
            self._add_column(db, "message_id", "TEXT", table="dispatch_origins")

    @staticmethod
    def _add_column(db, name, definition, table="dispatches"):
        """Add an additive column, tolerating a migration that already ran.

        Parallel pytest subprocesses share STATE_DB: the loser of two racing ALTERs sees
        "duplicate column name", which means the column already exists, not a failure.
        """
        try:
            db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
        except sqlite3.OperationalError as exc:
            if "duplicate column name" not in str(exc).lower():
                raise
            return False
        return True

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=8)
        db.row_factory = sqlite3.Row
        return db

    def create(self, *, surface, message, conversation_id=None, session_id=None, core_id=None,
               workspace_id=None, workspace_name=None):
        dispatch_id = uuid4().hex
        now = time.time()
        with self.lock, self._connect() as db:
            # ``created`` is the dispatch's creation time, recorded once here and never written
            # again (``update`` refuses it), so a dispatch's origin cannot be rewritten later.
            db.execute(
                "INSERT INTO dispatches(id,surface,status,worker_mind,conversation_id,session_id,message,"
                "created,updated,core_id,workspace_id,workspace_name) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (dispatch_id, surface, "running", WORKER_MIND, conversation_id, session_id,
                 message[:12000], now, now, core_id, workspace_id, workspace_name))
        return dispatch_id

    def update(self, dispatch_id, **fields):
        """Mutate a dispatch. ``created`` is immutable and never written here.

        When the new status is terminal, Mercury's first observation of that
        terminal state is recorded once and a time the host already supplied is
        kept: a later refresh of an already-terminal dispatch moves neither.
        """
        fields.pop("created", None)
        fields["updated"] = time.time()
        with self.lock, self._connect() as db:
            if fields.get("status") in TERMINAL_STATES:
                row = db.execute("SELECT terminal_observed_at, executed_at FROM dispatches WHERE id=?",
                                 (dispatch_id,)).fetchone()
                if row is not None:
                    if not row["terminal_observed_at"]:
                        fields["terminal_observed_at"] = fields["updated"]
                    # ``executed_at`` is only ever the host's own time: a refresh never
                    # overwrites one already recorded, and a caller that supplies none leaves
                    # the column untouched rather than fabricating it.
                    if fields.get("executed_at") is None or row["executed_at"]:
                        fields.pop("executed_at", None)
            keys = ", ".join(f"{key}=?" for key in fields)
            db.execute(f"UPDATE dispatches SET {keys} WHERE id=?", (*fields.values(), dispatch_id))

    def note_contact(self, dispatch_id, *, activity=None):
        """Record one successful host contact (a status/refresh read) and the host's own
        reported activity, kept distinct from progress. Never fabricates activity."""
        text = None
        if activity:
            text = str(activity).strip()[:2000] or None
        with self.lock, self._connect() as db:
            if text is None:
                db.execute("UPDATE dispatches SET last_contact_at=? WHERE id=?",
                           (time.time(), dispatch_id))
            else:
                db.execute("UPDATE dispatches SET last_contact_at=?, last_activity=? WHERE id=?",
                           (time.time(), text, dispatch_id))

    def get(self, dispatch_id):
        with self._connect() as db:
            row = db.execute("SELECT * FROM dispatches WHERE id=?", (dispatch_id,)).fetchone()
        return dict(row) if row else None

    def host_capability(self, host):
        """``(continuation, checked)`` for one Control Room host, or None when nothing is known."""
        with self._connect() as db:
            row = db.execute("SELECT continuation, checked FROM host_capabilities WHERE host=?",
                             (str(host),)).fetchone()
        return (bool(row["continuation"]), float(row["checked"])) if row else None

    def set_host_capability(self, host, supported):
        """Record whether a Control Room host carries the continuation contract."""
        with self.lock, self._connect() as db:
            db.execute(
                "INSERT INTO host_capabilities(host,continuation,checked) VALUES(?,?,?) "
                "ON CONFLICT(host) DO UPDATE SET continuation=excluded.continuation, "
                "checked=excluded.checked",
                (str(host), 1 if supported else 0, time.time()))

    def list(self, *, limit=10, state=None, surface=None):
        """Recent dispatches, newest first. Read-only; never touches a worker."""
        try:
            limit = max(1, min(int(limit), 50))
        except (TypeError, ValueError):
            limit = 10
        clauses, params = [], []
        if state:
            clauses.append("status=?")
            params.append(str(state))
        if surface:
            clauses.append("surface=?")
            params.append(str(surface))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._connect() as db:
            rows = db.execute(
                f"SELECT * FROM dispatches{where} ORDER BY created DESC, id DESC LIMIT ?",
                (*params, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def resolve(self, value):
        """Resolve an exact dispatch id or a unique id prefix.

        Returns ``(record, candidates)``: the single matching record and an empty
        list, or ``(None, [])`` when nothing matches, or ``(None, candidates)``
        when a prefix is ambiguous. Never picks one of several matches.
        """
        value = str(value or "").strip()
        if not value:
            return None, []
        exact = self.get(value)
        if exact is not None:
            return exact, []
        escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM dispatches WHERE id LIKE ? ESCAPE '\\' ORDER BY created DESC, id DESC",
                (escaped + "%",),
            ).fetchall()
        candidates = [dict(row) for row in rows]
        if len(candidates) == 1:
            return candidates[0], []
        return None, candidates

    def conversation(self, thread_key):
        with self._connect() as db:
            row = db.execute("SELECT conversation_id FROM discord_conversations WHERE thread_key=?", (thread_key,)).fetchone()
        return row["conversation_id"] if row else None

    def set_conversation(self, thread_key, conversation_id, core_id=None):
        with self.lock, self._connect() as db:
            if core_id:
                db.execute(
                    "INSERT INTO core_conversations(thread_key,core_id,conversation_id,updated) VALUES(?,?,?,?) "
                    "ON CONFLICT(thread_key,core_id) DO UPDATE SET conversation_id=excluded.conversation_id, updated=excluded.updated",
                    (thread_key, core_id, conversation_id, time.time()),
                )
                return
            db.execute("INSERT INTO discord_conversations VALUES(?,?,?) "
                       "ON CONFLICT(thread_key) DO UPDATE SET conversation_id=excluded.conversation_id, updated=excluded.updated",
                       (thread_key, conversation_id, time.time()))

    def conversation_for(self, thread_key, core_id):
        with self._connect() as db:
            row = db.execute("SELECT conversation_id FROM core_conversations WHERE thread_key=? AND core_id=?",
                             (thread_key, core_id)).fetchone()
        return row["conversation_id"] if row else None

    def set_conversation_for(self, thread_key, core_id, conversation_id):
        self.set_conversation(thread_key, conversation_id, core_id)

    def thread_uid(self, thread_key):
        with self._connect() as db:
            row = db.execute("SELECT conversation_uid FROM conversation_uids WHERE thread_key=?",
                             (thread_key,)).fetchone()
        return row["conversation_uid"] if row else None

    def set_thread_uid(self, thread_key, conversation_uid):
        with self.lock, self._connect() as db:
            db.execute("INSERT INTO conversation_uids(thread_key,conversation_uid,updated) VALUES(?,?,?) "
                       "ON CONFLICT(thread_key) DO UPDATE SET conversation_uid=excluded.conversation_uid, "
                       "updated=excluded.updated",
                       (thread_key, conversation_uid, time.time()))

    # -- completion notifications ------------------------------------------------
    # A "tell me when it is done" request is durable operational state: the model registers it
    # during a turn (lantern_worker_notify), the gateway process stamps the conversation that asked
    # onto it and posts the notice when the dispatch ends. Nothing here is prose or memory.
    def record_notify_request(self, dispatch_id, origin_question, kinds=None, admission=None):
        """Durably record one chat turn's request to be told when *dispatch_id* ends.

        ``kinds`` is the opt-in lifecycle-event subscription this request also carries, in the
        vocabulary's closed order; NULL is the completion-only default. ``admission`` is the
        request's verified Control Room identity, when it carries one: the row is then stamped with
        the admitted conversation and read back only by that conversation, never by prompt text.
        An admitted request is read back by its conversation id alone, so it needs no origin text;
        only the legacy route, which has nothing but the text to match on, still does.
        """
        text = str(origin_question or "").strip()
        mycelium, conversation_id, turn_id = identity_columns(admission)
        if not text and mycelium is None:
            raise ValueError("A completion-notification request needs the originating chat text.")
        with self.lock, self._connect() as db:
            cursor = db.execute(
                "INSERT INTO notify_requests(dispatch_id,origin_question,created_at,kinds,mycelium,"
                "conversation_id,turn_id) VALUES(?,?,?,?,?,?,?)",
                (str(dispatch_id), text, time.time(),
                 json.dumps(list(kinds)) if kinds else None,
                 mycelium, conversation_id, turn_id))
        return cursor.lastrowid

    def pending_notify_requests(self, question):
        """Requests this LEGACY turn recorded that the current chat turn has not bound yet.

        Identity rows are excluded: they are bound by their admitted conversation
        (:meth:`identity_notify_requests`), never by matching prompt text.
        """
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM notify_requests WHERE origin_question=? AND consumed=0 AND "
                "mycelium IS NULL AND created_at>=? ORDER BY id",
                (str(question or ""), time.time() - 900)).fetchall()
        return [dict(row) for row in rows]

    def identity_notify_requests(self, conversation_id):
        """Unbound notification requests recorded under one admitted conversation, oldest first.

        Read by the conversation that owns *conversation_id*; the row's own conversation column is
        the only key, so a successor turn on the same conversation still finds them.
        """
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM notify_requests WHERE mycelium IS NOT NULL AND conversation_id=? "
                "AND consumed=0 ORDER BY id", (str(conversation_id or ""),)).fetchall()
        return [dict(row) for row in rows]

    def consume_notify_request(self, request_id, thread_key):
        with self.lock, self._connect() as db:
            db.execute("UPDATE notify_requests SET consumed=1, thread_key=? WHERE id=?",
                       (str(thread_key or ""), request_id))

    def bind_watch(self, *, dispatch_id, thread_key, origin, conversation_uid="", origin_question="",
                   requested_at=None, kinds=None, conversation_id=None, chain_turns=None, since=None):
        """Bind one request to the conversation that asked; asking twice keeps ONE watch row.

        ``kinds`` seeds the opt-in lifecycle-event subscription for that same dispatch and
        conversation in the same transaction as the watch, so a crash between the two can never
        leave a watch whose subscription was silently dropped.
        """
        origin = origin or {}
        with self.lock, self._connect() as db:
            db.execute(
                "INSERT INTO dispatch_watches(dispatch_id,thread_key,platform,chat_id,thread_id,scope_id,"
                "user_id,profile,message_id,conversation_uid,origin_question,requested_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(dispatch_id,thread_key) DO NOTHING",
                (str(dispatch_id), str(thread_key), origin.get("platform"), origin.get("chat_id"),
                 origin.get("thread_id"), origin.get("scope_id"), origin.get("user_id"),
                 origin.get("profile"), origin.get("message_id"), str(conversation_uid or "") or None,
                 str(origin_question or ""), float(requested_at if requested_at is not None else time.time())))
            row = db.execute("SELECT * FROM dispatch_watches WHERE dispatch_id=? AND thread_key=?",
                             (str(dispatch_id), str(thread_key))).fetchone()
            if kinds and conversation_id:
                db.execute(
                    "INSERT INTO dispatch_event_subscriptions(dispatch_id,thread_key,kinds,"
                    "conversation_id,chain_turns,cursor,since,subscribed_at) "
                    "VALUES(?,?,?,?,?,0,?,?) ON CONFLICT(dispatch_id,thread_key) DO NOTHING",
                    (str(dispatch_id), str(thread_key), json.dumps(list(kinds)),
                     str(conversation_id), json.dumps(list(chain_turns or [])), since, time.time()))
        return dict(row)

    def pending_watches(self):
        with self._connect() as db:
            rows = db.execute("SELECT * FROM dispatch_watches WHERE delivered IS NULL AND closed=0 "
                              "ORDER BY requested_at, dispatch_id").fetchall()
        return [dict(row) for row in rows]

    def claim_delivery(self, dispatch_id, thread_key, *, stale_before):
        """Atomically claim a watch's single delivery; False when another pass already owns it.

        ``delivered IS NULL`` decides the winner in one statement, so a restart, a second sweep or
        two sweeps can never post the same notice twice. A claim older than *stale_before*
        belonged to a process that died mid-send, and is re-claimable.
        """
        with self.lock, self._connect() as db:
            cursor = db.execute(
                "UPDATE dispatch_watches SET claimed=?, attempts=attempts+1 "
                "WHERE dispatch_id=? AND thread_key=? AND delivered IS NULL AND closed=0 "
                "AND (claimed IS NULL OR claimed<?)",
                (time.time(), str(dispatch_id), str(thread_key), float(stale_before)))
        return cursor.rowcount == 1

    def mark_delivered(self, dispatch_id, thread_key):
        with self.lock, self._connect() as db:
            db.execute("UPDATE dispatch_watches SET delivered=?, claimed=NULL, last_error=NULL "
                       "WHERE dispatch_id=? AND thread_key=?",
                       (time.time(), str(dispatch_id), str(thread_key)))

    def release_delivery(self, dispatch_id, thread_key, error):
        """A failed send stays pending for a later sweep: recoverable, never silently lost."""
        with self.lock, self._connect() as db:
            db.execute("UPDATE dispatch_watches SET claimed=NULL, last_error=? "
                       "WHERE dispatch_id=? AND thread_key=? AND delivered IS NULL",
                       (str(error)[:2000], str(dispatch_id), str(thread_key)))

    def close_watch(self, dispatch_id, thread_key, reason):
        """Retire a watch that can never deliver: the dispatch is gone or retries are spent."""
        with self.lock, self._connect() as db:
            db.execute("UPDATE dispatch_watches SET closed=1, claimed=NULL, last_error=? "
                       "WHERE dispatch_id=? AND thread_key=? AND delivered IS NULL",
                       (str(reason)[:2000], str(dispatch_id), str(thread_key)))


DISPATCHES = Dispatches()
WORKER = ControlRoomClient(WORKER_ROOT, port=WORKER_PORT)
PERSONAL = ControlRoomClient(PERSONAL_ROOT, port=PERSONAL_PORT)
CORE_DIRECTORY = CoreDirectory(personal=PERSONAL, worker=WORKER, store=CoreSelectionStore(STATE_DB))
SURFACES = Surfaces(WORKER)

# The dashboard settings routes build their directory lazily and cache it: a
# proxy that only ever serves model turns never pays for a directory (and its
# store) it does not use, while a settings request builds it once.
SETTINGS_DIRECTORY = None


def settings_directory():
    global SETTINGS_DIRECTORY
    if SETTINGS_DIRECTORY is None:
        SETTINGS_DIRECTORY = CoreDirectory()
    return SETTINGS_DIRECTORY


def _skill_library():
    return SkillLibrary(root=SKILLS_DIR, history=SKILL_HISTORY)


def skills_list(category=""):
    return _skill_library().list(category)


def skill_view(name="", file_path=""):
    return _skill_library().view(name, file_path)


def skill_manage(action="", name="", *, category="", description="", instructions="",
                 old_text="", new_text="", replace_all=False, file_path="", content="",
                 rationale="", evidence="", authorization_reference=""):
    common = {"rationale": rationale, "evidence": evidence,
              "authorization_reference": authorization_reference}
    try:
        library = _skill_library()
        if action == "create":
            return library.create(name, description, instructions, category=category, **common)
        if action == "update":
            return library.update(name, instructions=instructions or None,
                                  description=description or None, **common)
        if action == "patch":
            return library.patch(name, old_text, new_text, replace_all=bool(replace_all), **common)
        if action == "write_file":
            return library.write_file(name, file_path, content, **common)
        if action == "remove_file":
            return library.remove_file(name, file_path, **common)
        return {"error": "Unknown skill_manage action."}
    except (SkillError, OSError, ValueError) as error:
        return {"error": str(error)}


def worker_memory_read(query="", limit=6):
    try:
        limit = max(1, min(int(limit or 6), 12))
        result = WORKER.worker_memory(WORKER_MIND, query, limit=limit)
        memories = result.get("memories", []) if isinstance(result, dict) else []
        entries = []
        for item in memories[:limit]:
            entries.append({k: item.get(k) for k in ("id", "text", "source", "createdAt", "provenance") if k in item})
        return {"count": len(entries), "memories": entries}
    except ControlRoomError as error:
        return {"error": str(error)}


def worker_activity():
    """What the worker mind is working on RIGHT NOW, from Control Room's live activity feed.

    The host merges the mind's live runtime sessions with its durable non-terminal turns, so this
    is current work whatever surface started it — an IDE turn, the workbench, a dispatched worker
    task, or the user's own chat. It is read-only: it commissions, resumes, steers or restarts
    nothing, and it is the only Mercury source for current activity. The operational dispatch
    registry (lantern_worker_dispatches / lantern_worker_status) reports Mercury's own past
    assignments and the memory store (worker_memory_read) reports past memories; neither shows
    what the mind is doing now.
    """
    return mind_activity(WORKER, WORKER_MIND)


def mind_activity(client, mind_id):
    """Read activity from exactly one host and mind, including non-dispatched IDE work."""
    try:
        result = client.active_tasks(mind_id)
    except ControlRoomError as error:
        return {"error": str(error)}
    if not isinstance(result, dict) or not isinstance(result.get("tasks"), list):
        return {"error": "Control Room did not return a valid active task list."}
    tasks = result["tasks"]
    if any(not isinstance(task, dict) for task in tasks):
        return {"error": "Control Room returned an invalid active task."}
    report = {"count": len(tasks), "tasks": [], "recent_terminal_turns": []}
    conversations = {}

    def read(chat, turn_id):
        if not chat or not turn_id:
            return None
        if chat not in conversations:
            try:
                rows = client.conversation(mind_id, chat, timeout=4).get("turns") or []
            except ControlRoomError:
                rows = []
            conversations[chat] = {row["id"]: row for row in rows if isinstance(row, dict) and row.get("id")}
        return conversations[chat].get(turn_id)

    def details(turn):
        decision = turn.get("pendingDecision") or {}
        continuation = turn.get("continuation") or {}
        return {
            "state": turn.get("state"), "terminal": turn.get("terminal"),
            "activity": _short_question(turn.get("activity")),
            "latest_reply_excerpt": str(turn.get("answer") or "")[-1000:],
            "error": _short_question(turn.get("error"), 400),
            "continuation": continuation.get("state"),
            "continuation_error": _short_question(continuation.get("message")),
            "decision_question": _short_question(decision.get("question"), 500),
        }

    active = set()
    for task in tasks:
        active.add(task.get("turnId"))
        entry = {key: task.get(key) for key in (
            "id", "turnId", "conversationId", "title", "question", "core", "runtimeId", "presetId",
            "workspaceId", "workspaceName", "origin", "states", "created", "updated")}
        entry["created_jst"] = format_jst(task.get("created"))
        entry["updated_jst"] = format_jst(task.get("updated"))
        turn = read(entry["conversationId"], entry["turnId"])
        if turn:
            entry.update(details(turn))
        else:
            entry["details_unavailable"] = True
        report["tasks"].append(entry)

    try:
        recent = client.recent_worker_turns(mind_id)
    except sqlite3.Error:
        report["recent_unavailable"] = True
        return report
    for chat, turn_id in recent:
        if turn_id in active:
            continue
        turn = read(chat, turn_id)
        if not turn:
            report["recent_incomplete"] = True
            continue
        if turn.get("terminal") is not True or (turn.get("continuation") or {}).get("sessionId"):
            continue
        provenance = turn.get("provenance") or {}
        # Match the active feed's origin convention for native conversations.
        mercury = (provenance.get("profile") == "conversation"
                   or (turn.get("continuation") or {}).get("owner") == "caller")
        report["recent_terminal_turns"].append({
            "turnId": turn_id, "conversationId": chat,
            "origin": "mercury" if mercury else "ide", "created_jst": format_jst(turn.get("created")),
            "completed_jst": format_jst(provenance.get("completedAt")),
            "question": _short_question(turn.get("question"), 300), **details(turn),
        })
        if len(report["recent_terminal_turns"]) == 3:
            break
    return report


def _worker_question(message):
    message = str(message or "").strip()
    if not message:
        raise ControlRoomError(400, "Enter a worker task message.")
    try:
        mind = PERSONAL.personal_ai(timeout=4) or {}
    except (ControlRoomError, sqlite3.Error, OSError):
        mind = {}
    label = " ".join(str(mind.get("name") or "").split()).replace("[", "(").replace("]", ")")
    return f"[{label or 'Mercury'}] " + message + OUTCOME_INSTRUCTION


def cores_list():
    try:
        summary = CORE_DIRECTORY.summary()
    except (ControlRoomError, OSError, ValueError) as error:
        return {"error": str(error)}
    # Listing is not escalation: say so in the result itself, because a model that reaches for the
    # core list while the operator wants agentic work has mistaken the listing for the switch.
    summary["note"] = ("Listing cores switches nothing. For a local task "
                       "the user has commissioned, call request_local_task.")
    return summary


def _resolve_worker_card(core=None):
    try:
        return CORE_DIRECTORY.resolve_selected("worker", key=core)
    except ControlRoomError as error:
        if error.status == 503:
            raise ControlRoomError(503, "Worker Control Room is unavailable; chat continues, and no worker task was started. (" + str(error) + ")") from None
        raise


def lantern_surfaces():
    """The worker surfaces, their real capabilities and their workspaces. Read-only."""
    try:
        return SURFACES.summary()
    except (ControlRoomError, OSError, ValueError) as error:
        return {"error": str(error)}


def _capability_problem(surface, requires, card, *, workspace_id=None, workspaces=None):
    """Refuse a dispatch the named surface cannot do, before any inference starts.

    Validation only: it admits or refuses the surface and workspace the caller named
    and never chooses another one. A task needing repository editing, shell execution
    or Git is refused here when the target cannot reach it, with what that surface can
    actually do and how the caller can make the target capable.
    """
    if requires is None:
        return {"error": f"Declare the capabilities this task needs in requires "
                         f"({', '.join(REQUIRED_CAPABILITIES)}); an empty list means a research-only "
                         f"task. Nothing was started."}
    if isinstance(requires, str):
        requires = [requires]
    if not isinstance(requires, (list, tuple)):
        return {"error": "requires must be a list of capability names. Nothing was started."}
    needed = []
    for item in requires:
        name = str(item or "").strip().lower()
        if name and name not in needed:
            needed.append(name)
    unknown = [name for name in needed if name not in REQUIRED_CAPABILITIES]
    if unknown:
        return {"error": f"Unknown required capability '{unknown[0]}'. Known capabilities: "
                         f"{', '.join(REQUIRED_CAPABILITIES)}. Nothing was started."}
    try:
        reach = SURFACES.describe(surface, card, workspace_id=workspace_id, workspaces=workspaces)
    except ControlRoomError as error:
        return {"error": f"Could not read {surface} capabilities from Control Room ({error}); "
                         f"nothing was started."}
    missing = [name for name in needed if name not in reach["capabilities"]]
    if not missing:
        return None
    if surface == "workbench":
        fix = ("Dispatch again naming a surface that can do it — the IDE surface has repository "
               "editing, shell and Git — or narrow this task to research.")
    else:
        fix = ("Grant that workspace in Control Room or choose a core card bound to an available "
               "agent runtime, then dispatch again.")
    payload = {
        "error": f"The {surface} surface cannot {', '.join(missing)}: {reach['note']} Nothing was "
                 f"started, and no other surface, core or workspace was chosen for you. {fix}",
        "surface": surface,
        "required": needed,
        "missing": missing,
        "capabilities": reach["capabilities"],
        "workspace": reach.get("workspace"),
        "runtime": reach.get("runtime"),
        "note": reach["note"],
    }
    if workspaces is not None:
        payload["granted_workspaces"] = [Surfaces.as_selection(row) for row in workspaces]
    return payload


def _worker_host_key():
    """The worker Control Room this registry talks to, as the capability cache key."""
    return f"{WORKER_ROOT}:{WORKER_PORT}"


def carries_contract(turn):
    """Whether one turn row comes from a Control Room that carries the continuation contract.

    Read from Control Room's own row — a ``terminal`` flag and/or a ``continuation`` object —
    never from a stage event and never from a state name.
    """
    return isinstance(turn, dict) and ("terminal" in turn or "continuation" in turn)


def continuation_capability():
    """Whether the worker Control Room carries the continuation contract: True/False/None.

    ``None`` means no evidence, and every caller then runs the previous behaviour: a host that
    does not speak the contract is never handed continuation ownership and never has a chain
    assumed for it. The evidence is one turn row of an already recorded IDE dispatch (the newest
    one) and it is cached per host in the registry; a negative verdict is re-checked after
    ``CONTINUATION_RETRY_AFTER`` so a Control Room that gains the contract is picked up.
    """
    key = _worker_host_key()
    known = DISPATCHES.host_capability(key)
    if known is not None:
        supported, checked = known
        if supported or (time.time() - checked) < CONTINUATION_RETRY_AFTER:
            return supported
    source = next(((record.get("conversation_id"), record.get("session_id"))
                   for record in DISPATCHES.list(limit=5, surface="ide")
                   if record.get("conversation_id") and record.get("session_id")), None)
    if source is None:
        return None
    try:
        turn = WORKER.turn(WORKER_MIND, source[0], source[1], timeout=15)
    except ControlRoomError:
        return None
    if turn is None:
        return None
    supported = carries_contract(turn)
    DISPATCHES.set_host_capability(key, supported)
    return supported


def _remember_host_contract():
    """Learn from a start response that this host carries the continuation contract.

    Only a Control Room that carries the contract reports ``continuationOwner``, so the key is
    positive evidence on either API version; nothing is written once the host is known, and a host
    that never reports it is never sent the field.
    """
    key = _worker_host_key()
    known = DISPATCHES.host_capability(key)
    if known is None or known[0] is False:
        DISPATCHES.set_host_capability(key, True)


def lantern_start(message, surface, conversation_id=None, core=None, requires=None,
                  workspace=None, origin_question=None, admission=None):
    # Named by the caller, never defaulted: refused before capability validation, workspace
    # resolution and any dispatch record, so a run cannot land on an unchosen surface.
    surface = str(surface or "").strip().lower()
    if surface not in ("workbench", "ide"):
        return {"error": "surface is required: name workbench or ide"}
    question = _worker_question(message)
    try:
        card = _resolve_worker_card(core)
    except ControlRoomError as error:
        return {"error": str(error)}
    if surface == "ide":
        # Read the granted set once, at call time, and use it both to resolve the
        # caller's explicit choice and to validate the target. A selection is refused,
        # never substituted with the bound workspace.
        try:
            workspaces = SURFACES.workspaces()
        except ControlRoomError as error:
            return {"error": f"Could not read Control Room's granted workspaces ({error}); "
                             f"nothing was started."}
        selection = str(workspace or "").strip()
        if selection:
            selected, refusal = SURFACES.select(selection, workspaces=workspaces)
            if refusal is not None:
                return refusal
            target, workspace_name = selected["id"], selected["name"]
        else:
            target = WORKER_WORKSPACE
            row = next((r for r in workspaces if r["id"] == WORKER_WORKSPACE), None)
            workspace_name = str(row.get("name") or WORKER_WORKSPACE) if row else None
        problem = _capability_problem(surface, requires, card, workspace_id=target,
                                      workspaces=workspaces)
        if problem is not None:
            return problem
        body = {"workspaceId": target, "presetId": card["id"], "question": question}
        if conversation_id:
            body["conversationId"] = conversation_id
        # Adaptive rollover, host-owned: Control Room arms and starts the single continuation
        # itself and Mercury follows that chain from this one dispatch. Both keys travel together
        # — Control Room refuses an owner without a rollover request — and neither is sent to a
        # host that has not shown it carries the contract: such a host keeps the previous
        # behaviour (one turn, no continuation) instead of being told things it cannot honour.
        if continuation_capability() is True:
            body["rollover"] = True
            body["continuationOwner"] = HOST_OWNER
        try:
            result = WORKER.request("POST", f"/api/mycelia/{WORKER_MIND}/native/start", body, timeout=60)
        except ControlRoomError as error:
            return {"error": str(error)}
        if isinstance(result, dict) and "continuationOwner" in result:
            _remember_host_contract()
        sid, cid = result.get("sessionId"), result.get("conversationId")
        dispatch_id = DISPATCHES.create(surface="ide", message=question, conversation_id=cid,
                                        session_id=sid, core_id=card["id"],
                                        workspace_id=target, workspace_name=workspace_name)
        DISPATCHES.record_dispatch_origin(dispatch_id, origin_question, admission)
        return {"dispatch_id": dispatch_id, "surface": "ide", "status": "running",
                "conversation_id": cid, "session_id": sid, "card": card["name"],
                "core_id": card["id"], "workspace": {"id": target, "name": workspace_name}}
    if str(workspace or "").strip():
        refusal = {"error": "The workbench surface runs Control Room's card chat with no workspace, "
                            "so it cannot run in one. Nothing was started; the bound workspace was not "
                            "substituted.",
                   "selection": str(workspace).strip()}
        try:  # the refusal stands on its own; listing the granted set is best effort
            refusal["granted_workspaces"] = [Surfaces.as_selection(row) for row in SURFACES.workspaces()]
        except ControlRoomError:
            pass
        return refusal
    problem = _capability_problem(surface, requires, card)
    if problem is not None:
        return problem
    # Workbench card chat is synchronous in Control Room. Run the established
    # route in its own thread so Mercury can keep chatting; only a dispatch
    # record lives here, not a polling loop.
    dispatch_id = DISPATCHES.create(surface="workbench", message=question,
                                    conversation_id=conversation_id, core_id=card["id"])

    def run():
        try:
            result = WORKER.simple_chat(WORKER_MIND, card["id"], question,
                                        conversation_id=conversation_id, remember=False)
            DISPATCHES.update(dispatch_id, status="completed", conversation_id=result.get("conversationId"),
                              answer=(result.get("reply") or ""))
        except (ControlRoomError, OSError, ValueError, RuntimeError) as error:
            DISPATCHES.update(dispatch_id, status="failed", error=str(error)[:2000])

    threading.Thread(target=run, name=f"mercury-workbench-{dispatch_id[:8]}", daemon=True).start()
    return {"dispatch_id": dispatch_id, "surface": "workbench", "status": "running",
            "card": card["name"], "core_id": card["id"]}


def _resolve_or_error(dispatch_id):
    """Read-only id/prefix resolution. Returns ``(record, error_payload)``."""
    record, candidates = DISPATCHES.resolve(dispatch_id)
    if record is not None:
        return record, None
    value = str(dispatch_id or "").strip()
    if candidates:
        return None, {
            "error": f"Ambiguous dispatch id '{value}': {len(candidates)} dispatches share that "
                     "prefix. Use one of the candidate ids.",
            "candidates": [{"id": c["id"], "surface": c["surface"], "status": c["status"]}
                           for c in candidates[:20]],
        }
    return None, {"error": f"No dispatch matches '{value}'. "
                           "Use lantern_worker_dispatches to list recent dispatches."}


def lantern_dispatches(limit=10, state=None, surface=None):
    """List recent dispatches from the registry. Strictly read-only."""
    records = DISPATCHES.list(limit=limit, state=state, surface=surface)
    return {"count": len(records), "dispatches": [_dispatch_brief(record) for record in records]}


def _follow_chain(head_turn, conversation_id):
    """The continuation chain from a dispatch's own turn, deepest last.

    Each successor is found through the turn's own ``continuation.sessionId`` — Control Room's own
    link — never through a stage event and never through a state name. Returns
    ``(chain, complete)``; ``complete`` is true only when the walk reached a turn with no
    successor, so a chain that could not be read to its end is never settled from a partial walk.
    """
    chain, seen = [], set()
    turn = head_turn
    while isinstance(turn, dict) and len(chain) < CHAIN_LIMIT:
        if turn.get("id") in seen:
            break
        seen.add(turn.get("id"))
        chain.append(turn)
        continuation = turn.get("continuation")
        successor = continuation.get("sessionId") if isinstance(continuation, dict) else None
        if not successor:
            return chain, True
        try:
            turn = WORKER.turn(WORKER_MIND, conversation_id, successor, timeout=15)
        except ControlRoomError:
            break
    return chain, False


def _refresh_legacy_turn(record, turn):
    """The previous live read: Control Room's own turn row, one turn, no chain.

    Used verbatim for a host that does not carry the continuation contract, and for a contract
    host whose turn row does not either (a dispatch started against the older host).
    """
    status = TURN_STATES.get(str(turn.get("state") or ""))
    if status is None:
        if record["status"] in TERMINAL_STATES:
            return record, ("Control Room reports this turn as neither finished nor failed while the "
                            "registry holds it as finished; showing the stored registry state.")
        return record, ("the worker turn is still running; its report is stored whole once Control "
                        "Room finishes the turn.")
    DISPATCHES.update(record["id"], status=status, answer=str(turn.get("answer") or ""),
                      error=str(turn.get("error") or "")[:2000] or None,
                      current_turn_id=turn.get("id") or record.get("session_id"), chain_terminal=1,
                      # The host's own completion time for the turn; update() keeps it only on
                      # the first terminal write and never fabricates one the host did not supply.
                      executed_at=_host_turn_completed_at(turn))
    return DISPATCHES.get(record["id"]), None


def _chain_outcome(record, head_turn, conversation_id):
    """Read one continuation chain and everything settling or steering it needs.

    The walk uses Control Room's own link (each turn's ``continuation.sessionId``) and its
    ``terminal`` flag, never a stage event or a state name. An outcome carries the last readable
    turn, whether the walk reached a turn with no successor, that turn's own continuation
    state/owner/message, the id the dispatch is following and the registry status its mapped state
    means. Shared by the read that settles a dispatch and by steering: steering needs the last
    turn's *own* state to tell a still-running turn from a finished one whose successor is armed
    but not started, which the settled registry row alone cannot say.
    """
    chain, complete = _follow_chain(head_turn, conversation_id)
    last = chain[-1]
    continuation = last.get("continuation")
    if not isinstance(continuation, dict):
        continuation = {}
    state = str(continuation.get("state") or "")
    owner = str(continuation.get("owner") or "") or record.get("continuation_owner")
    if not owner:
        # A settled successor carries no continuation of its own, but the dispatch still rode a
        # chain: its owner is the one the turn that armed the successor was given, and Control
        # Room gives every continuation turn the owner of the predecessor it continues.
        for turn in chain:
            armed = turn.get("continuation")
            if isinstance(armed, dict) and armed.get("owner"):
                owner = str(armed["owner"])
                break
    last_state = str(last.get("state") or "")
    return {
        "chain": chain, "complete": complete, "last": last,
        "state": state, "owner": owner,
        "message": str(continuation.get("message") or "")[:2000] or None,
        "turn_id": last.get("id") or record.get("session_id"),
        "last_state": last_state, "mapped_status": TURN_STATES.get(last_state),
        "terminal": bool(last.get("terminal")),
        # The host's own durable decision a paused turn is holding, or None. Carried verbatim from
        # the turn row so the settle stores exactly what Control Room reports and no decision is
        # ever synthesised from a state name.
        "pending_decision": (last.get("pendingDecision")
                             if isinstance(last.get("pendingDecision"), dict) else None),
    }


def _decision_fields(record, outcome):
    """The registry's decision columns for one chain read, or None to leave them as stored.

    While a turn holds a pending decision the host's own fields are stored verbatim (its id,
    state, question, the paused turn and the successor it names). When the recorded decision is no
    longer pending — the host resolved it outside Mercury — it is reconciled honestly from the
    chain by reading the PAUSED turn itself: a ``started`` continuation there is an answered
    decision naming its one successor, and ``failed``/``cancelled`` or a terminal flag is a
    cancellation carrying Control Room's own continuation message. Only the paused turn decides —
    the PREDECESSOR turn keeps a ``started`` continuation of its own pointing at the paused turn,
    so scanning the chain for any started continuation would name the wrong successor (or read an
    answer where the host recorded a cancellation). Nothing is invented, and the columns are left
    untouched for a dispatch that never held a decision or whose paused turn cannot be found.
    """
    pending = outcome["pending_decision"]
    if pending:
        return {"decision_id": pending.get("id"),
                "decision_state": str(pending.get("state") or "pending"),
                "decision_question": pending.get("question"),
                "decision_turn_id": pending.get("turnId"),
                "decision_successor_id": pending.get("successorId"),
                "decision_message": pending.get("message"),
                "decision_created_at": pending.get("createdAt"),
                "decision_at": time.time()}
    if str(record.get("decision_state") or "") not in ("pending", "starting"):
        return None
    paused_id = str(record.get("decision_turn_id") or "")
    if not paused_id:
        return None
    for turn in outcome["chain"]:
        if str(turn.get("id") or "") != paused_id:
            continue
        continuation = turn.get("continuation") if isinstance(turn.get("continuation"), dict) else {}
        state = str(continuation.get("state") or "")
        if state == "started" and continuation.get("sessionId"):
            return {"decision_state": "answered",
                    "decision_successor_id": str(continuation["sessionId"]),
                    "decision_message": None, "decision_at": time.time()}
        if state in ("failed", "cancelled") or turn.get("terminal"):
            return {"decision_state": "cancelled",
                    "decision_message": (str(continuation.get("message") or "").strip() or None),
                    "decision_at": time.time()}
        return None
    return None


def _settle_chain(record, outcome):
    """Settle one IDE dispatch from a read continuation chain (see ``_chain_outcome``).

    The dispatch is settled on the chain's last turn and only when that turn's ``terminal`` flag
    is true: while a successor is pending, starting, started or itself unresolved, the dispatch
    keeps running, so no notice and no result can fire on an intermediate turn. The stored result
    is that last turn's report — never a checkpoint handoff — and a chain that ended because the
    continuation failed is a failure carrying Control Room's message.
    """
    last, state, owner = outcome["last"], outcome["state"], outcome["owner"]
    message, current_turn_id = outcome["message"], outcome["turn_id"]
    decision = _decision_fields(record, outcome) or {}
    if not (outcome["complete"] and outcome["terminal"]):
        DISPATCHES.update(
            record["id"],
            status=("cancelling" if record["status"] == "cancelling" else "running"),
            current_turn_id=current_turn_id, continuation_state=state or None,
            continuation_owner=owner, continuation_message=message, chain_terminal=0, **decision)
        if not outcome["complete"]:
            note = ("the continuation chain could not be read to its end; showing the stored "
                    "registry state until it can.")
        elif outcome["pending_decision"]:
            # A durable pause is a nonterminal hold on purpose: the dispatch stays running with no
            # result until the user answers, and the hold is reported as exactly that.
            question = _short_question(outcome["pending_decision"].get("question"))
            note = ("the worker is waiting for the user's answer to a durable decision"
                    + (f" ({question})" if question else "")
                    + "; the dispatch stays running and stores no result until it is answered.")
        else:
            note = ("the continuation chain has not resolved yet; only the chain's last turn "
                    "becomes the stored result.")
        return DISPATCHES.get(record["id"]), note
    status = outcome["mapped_status"]
    if status is None:
        return record, (f"Control Room reports the chain's last turn as terminal in state "
                        f"'{last.get('state')}', which this registry does not map; showing the "
                        f"stored registry state.")
    answer, error = str(last.get("answer") or ""), str(last.get("error") or "")[:2000] or None
    if state == "failed" and status == "completed":
        # The chain ended because the continuation failed — a host restart, a timeout, a
        # checkpoint error or a cancellation — even though the turn before it succeeded. The
        # dispatch is that failure, with Control Room's own message; the preceding turn's
        # checkpoint handoff is not the final report and is never stored as one.
        status, answer = "failed", ""
        error = message or "Control Room's continuation failed."
    elif state == "failed" and not error:
        error = message
    DISPATCHES.update(record["id"], status=status, answer=answer, error=error,
                      current_turn_id=current_turn_id, continuation_state=state or None,
                      continuation_owner=owner, continuation_message=message, chain_terminal=1,
                      # The chain's last turn carries its own host completion time; update()
                      # records the first one and never overwrites a later refresh.
                      executed_at=_host_turn_completed_at(last), **decision)
    return DISPATCHES.get(record["id"]), None


def _refresh_chain(record, head_turn, conversation_id):
    """Settle one IDE dispatch from Control Room's continuation chain (see ``_settle_chain``)."""
    return _settle_chain(record, _chain_outcome(record, head_turn, conversation_id))


def _chain_pending(record):
    """Whether a finished-looking dispatch may still have a live successor to cancel.

    Only a host carrying the contract can have one, and only while a chain read has not settled
    it (an unreachable host, or a row written before the chain was tracked). Everywhere else a
    terminal dispatch has nothing left to cancel.
    """
    return not record.get("chain_terminal") and continuation_capability() is True


def _record_steer(dispatch_id, *, state, delivery, turn_id=None, reason=None):
    """Store one steering attempt on the dispatch, state and delivery kept apart.

    ``steer_state`` is what Control Room did with the request and ``steer_delivery`` whether the
    text is confirmed to have landed in the live turn's input; they are separate columns because
    acceptance is not delivery. The last attempt is what the row carries; nothing is invented for
    an attempt that never reached the host (``steer_delivery`` ``not_attempted``).
    """
    if state not in STEER_STATES:
        raise ValueError(f"unknown steer state {state!r}")
    if delivery not in STEER_DELIVERIES:
        raise ValueError(f"unknown steer delivery {delivery!r}")
    DISPATCHES.update(
        dispatch_id, steer_state=state, steer_delivery=delivery, steer_turn_id=turn_id,
        steer_reason=(str(reason).strip()[:2000] or None) if reason else None,
        steer_at=time.time())


def _steer_refusal(record, reason, *, state="refused", turn_id=None):
    """A refused steer, recorded on the dispatch and returned as an explicit payload.

    ``delivery`` is ``not_attempted``: the request never reached a live turn, which is a different
    fact from an accepted-but-unconfirmed steer. The reason names the one obstacle (terminal chain,
    unknown id, unreachable host, unreadable chain, unstarted successor, withdrawn workspace,
    refusing runtime) so a caller can act without guessing. ``refused`` is true for every state
    but ``accepted``, and ``steer_state`` names which obstacle it was — including ``unsupported``,
    a runtime that offers no mid-turn steering at all.
    """
    _record_steer(record["id"], state=state, delivery="not_attempted", turn_id=turn_id,
                  reason=reason)
    return {"id": record["id"], "status": record.get("status"),
            "steer_state": state, "delivery": "not_attempted", "delivery_confirmed": False,
            "refused": True, "turn_id": turn_id, "message": reason}


def _steer_live_turn(record):
    """The live turn an accepted steer must reach, or an explicit refusal.

    Reads the turn Mercury is following, then — on a host that carries the continuation contract —
    walks the chain and requires it to end on a turn that is itself still running. A finished
    chain, a chain that could not be read to its end, a successor that is armed but not started and
    a turn the host has no record of all refuse: every one of them would send the steer to a turn
    that is not the running one, or to none, and nothing is ever redirected to another dispatch,
    turn or workspace. Returns ``(record, live_turn_id, refusal)``.
    """
    conversation_id = record.get("conversation_id")
    turn_id = record.get("current_turn_id") or record.get("session_id")
    if not conversation_id or not turn_id:
        return record, None, _steer_refusal(
            record, "This dispatch records no Control Room conversation or turn, so no live turn "
                    "can be contacted. No steering was sent.")
    try:
        turn = WORKER.turn(WORKER_MIND, conversation_id, turn_id, timeout=15)
    except ControlRoomError as error:
        return record, None, _steer_refusal(
            record, f"Control Room could not be reached to read this dispatch's live turn "
                    f"({error}); no steering was sent, and nothing was redirected.")
    # The host answered: record the contact (and its own activity text) exactly as a status read
    # does, so contact stays distinct from progress, then work from the row as it now stands.
    DISPATCHES.note_contact(record["id"], activity=(turn or {}).get("activity"))
    record = DISPATCHES.get(record["id"]) or record
    if turn is None:
        return record, None, _steer_refusal(
            record, f"Control Room has no record of turn {turn_id} for this dispatch, so no live "
                    "turn can be contacted. No steering was sent.")
    if not carries_contract(turn):
        record, _ = _refresh_legacy_turn(record, turn)
        if record["status"] in TERMINAL_STATES:
            return record, None, _steer_refusal(
                record, f"This dispatch's worker turn is {record['status']}; there is no live turn "
                        "to steer. No steering was sent.")
        return record, turn.get("id") or turn_id, None
    outcome = _chain_outcome(record, turn, conversation_id)
    record, _ = _settle_chain(record, outcome)
    if not outcome["complete"]:
        return record, None, _steer_refusal(
            record, "This dispatch's continuation chain could not be read to its end, so Mercury "
                    "cannot tell which turn is live; refusing rather than steering a turn that may "
                    "already be finished. No steering was sent.")
    if outcome["mapped_status"] is not None or outcome["terminal"]:
        if outcome["state"] in STEER_UNSTARTED:
            return record, None, _steer_refusal(
                record, f"This dispatch's last turn has finished and its continuation is "
                        f"{outcome['state']}: the successor turn has not started, so there is no "
                        "live turn to steer. No steering was sent.")
        if outcome["terminal"]:
            return record, None, _steer_refusal(
                record, f"This dispatch's continuation chain has finished (turn "
                        f"{outcome['turn_id']} in state '{outcome['last_state']}'); there is no "
                        "live turn to steer. No steering was sent.")
        # The chain's last turn has no successor to continue it yet the host has not flagged the
        # chain terminal: the turn itself already finished, so there is nothing running to steer.
        return record, None, _steer_refusal(
            record, f"This dispatch's last turn has finished in state "
                    f"'{outcome['last_state']}' and has no successor to continue it; there is no "
                    "live turn to steer. No steering was sent.")
    return record, outcome["turn_id"], None


def _refresh_ide_dispatch(record):
    """Best-effort live read of an IDE dispatch, following Control Room's continuation chain.

    Returns ``(record, note, contacted)``. ``contacted`` is the fact a caller needs to report the
    host honestly: True when the host answered this refresh (a successful API call), False when
    it did not, and None when no host call was attempted (no conversation or turn id recorded).
    A successful contact is recorded on the dispatch — ``last_contact_at`` and the host's own
    activity text — so contact stays distinct from progress. Never raises: an unreachable or
    wedged host is a note, so registry reads keep working.
    """
    conversation_id = record.get("conversation_id")
    if not conversation_id:
        return record, ("no conversation id was recorded for this dispatch; showing the stored "
                        "registry state."), None
    turn_id = record.get("current_turn_id") or record.get("session_id")
    if not turn_id:
        return record, ("no turn id was recorded for this dispatch; showing the stored registry "
                        "state."), None
    try:
        turn = WORKER.turn(WORKER_MIND, conversation_id, turn_id, timeout=15)
    except ControlRoomError as error:
        return record, f"live refresh unavailable ({error}); showing the stored registry state.", False
    # The host answered: record the contact and its own reported activity, then re-read the row so
    # the note and the payload carry it. Contact is never progress.
    DISPATCHES.note_contact(record["id"], activity=(turn or {}).get("activity"))
    record = DISPATCHES.get(record["id"]) or record
    if turn is None:
        return record, ("Control Room's conversation has no record of this turn; showing the stored "
                        "registry state."), True
    if not carries_contract(turn):
        refreshed, note = _refresh_legacy_turn(record, turn)
        return refreshed, note, True
    refreshed, note = _refresh_chain(record, turn, conversation_id)
    return refreshed, note, True


def lantern_status(dispatch_id, refresh=True):
    """One dispatch's execution state and assignment outcome, from the registry.

    The stored record is authoritative and always returned. ``refresh`` only adds
    a best-effort live read of an IDE dispatch, and it reads Control Room's own
    turn rows: Control Room writes the worker's whole report there before any
    presentation, so that — and only that — is the text ever stored as the result,
    and a finished dispatch whose stored copy is short of the turn row is
    reconciled with it. On a host that carries the continuation contract the read
    follows the dispatch's whole continuation chain and settles it on the chain's
    last turn, so an intermediate checkpoint handoff is never frozen as the result
    and a chain that ended in a failed continuation is reported as a failure. An
    occupied, unreachable or wedged worker is reported in ``refresh_note`` and
    never fails the call, so status reads keep working while the IDE is busy.
    """
    record, problem = _resolve_or_error(dispatch_id)
    if problem is not None:
        return problem
    refresh_note = None
    unreachable = False
    if refresh and record["surface"] == "ide" and record.get("session_id"):
        record, refresh_note, contacted = _refresh_ide_dispatch(record)
        unreachable = contacted is False
    return _status_payload(record, refresh_note=refresh_note, unreachable=unreachable)


def lantern_result(dispatch_id, offset=0, length=None):
    """A page of one dispatch's complete stored result. Read-only, no worker call.

    Concatenating the ``text`` of successive pages (following ``next`` while
    ``has_more`` is true) reproduces the stored result exactly; no content is
    dropped.
    """
    record, problem = _resolve_or_error(dispatch_id)
    if problem is not None:
        return problem
    answer = str(record.get("answer") or "")
    try:
        offset = max(0, int(offset or 0))
    except (TypeError, ValueError):
        offset = 0
    try:
        length = MAX_RESULT_PAGE if length in (None, "") else max(1, min(int(length), MAX_RESULT_PAGE_LIMIT))
    except (TypeError, ValueError):
        length = MAX_RESULT_PAGE
    chunk = answer[offset:offset + length]
    next_offset = offset + len(chunk)
    payload = _dispatch_brief(record)
    payload.update({
        "total_length": len(answer),
        "offset": offset,
        "length": len(chunk),
        "has_more": next_offset < len(answer),
        "text": chunk,
    })
    if payload["has_more"]:
        payload["next"] = (f"lantern_worker_result dispatch_id={record['id']} "
                           f"offset={next_offset} length={length}")
    return payload


def dispatch_status_text(limit=5):
    """Compact delegated-task section for /status. Registry-only, never fails."""
    try:
        records = DISPATCHES.list(limit=limit)
    except (OSError, ValueError, sqlite3.Error) as error:
        return f"Delegated tasks: unavailable ({error})"
    if not records:
        return "Delegated tasks: none recorded."
    lines = [f"Delegated tasks (recent {len(records)}):"]
    for record in records:
        brief = _dispatch_brief(record)
        outcome = brief["outcome"] if brief["assignment"] != "unreported" else "outcome unreported"
        workspace = brief["workspace"]
        # Timing and host activity on the same line: created is immutable, contact is the last
        # successful host read (contact, not progress), and observed/executed appear only once the
        # dispatch is terminal. None of these ever imply the worker made progress.
        timing = (f"host={brief['host_status']} created={brief['created_jst']} "
                  f"contact={brief['last_contact_jst']}")
        if brief["terminal"]:
            timing += f" observed={brief['terminal_observed_jst']} executed={brief['executed_jst']}"
        if brief["last_activity"]:
            activity = " ".join(str(brief["last_activity"]).split())[:60]
            timing += f" activity={activity}"
        lines.append(
            f"- {brief['id']} {brief['surface']} "
            f"core={brief['core_id'] or '-'} ws={workspace['name'] if workspace else 'unreported'} "
            f"{brief['status']}/{brief['assignment']} ({outcome}) "
            f"result={'yes' if brief['result_available'] else 'no'} {timing}"
            + (f" — {brief['message'][:80]}" if brief["message"] else "")
        )
    lines.append("Full results: lantern_worker_result dispatch_id=<id> (paginated; has_more/next).")
    return "\n".join(lines)


def lantern_cancel(dispatch_id):
    record, problem = _resolve_or_error(dispatch_id)
    if problem is not None:
        return problem
    if record["surface"] != "ide":
        return {"error": "Cancellation is only exposed for IDE dispatches; the Workbench card route is synchronous."}
    # A turn that looks finished may be the head of a chain whose successor is still live, so the
    # chain is read first and the request goes to the turn Mercury is following: Control Room
    # resolves a waiting or starting continuation as failed and stops a started one through its
    # owning runtime, reporting both in `stopped` — a cancel aimed only at the first, already
    # terminal turn would leave the live successor running.
    record, refresh_note, _ = _refresh_ide_dispatch(record)
    if record["status"] in TERMINAL_STATES and not _chain_pending(record):
        payload = {"id": record["id"], "status": record["status"],
                   "message": "This dispatch had already resolved its whole chain; nothing was cancelled."}
        if refresh_note:
            payload["refresh_note"] = refresh_note
        return payload
    turn_id = record.get("current_turn_id") or record.get("session_id")
    if not turn_id:
        return {"error": f"Dispatch {record['id']} records no Control Room turn to cancel, so no "
                         "cancellation was requested."}
    try:
        result = WORKER.request("POST", f"/api/mycelia/{WORKER_MIND}/native/{turn_id}/cancel", {},
                                timeout=30)
        DISPATCHES.update(record["id"], status="cancelling")
        continuation = result.get("continuation") if isinstance(result, dict) else None
        if isinstance(continuation, dict) and continuation.get("state"):
            # Control Room's own account of the chain it just acted on, kept as this dispatch's
            # continuation attributes; the next chain read settles the dispatch itself.
            DISPATCHES.update(record["id"], continuation_state=str(continuation["state"]),
                              continuation_owner=str(continuation.get("owner") or "") or None,
                              continuation_message=str(continuation.get("message") or "")[:2000] or None)
        return {"id": record["id"], "status": "cancelling", "turn_id": turn_id, "worker": result,
                "continuation": continuation if isinstance(continuation, dict) else None,
                "message": ("Control Room was asked to cancel this dispatch's continuation chain, "
                            "starting at the turn Mercury is following.")}
    except ControlRoomError as error:
        return {"error": str(error)}


def lantern_steer(dispatch_id, message):
    """Send steering to the live turn of an active delegated assignment, by its original id.

    The caller names the dispatch once — the id does not change across a rollover — and Mercury
    walks Control Room's continuation chain to the turn running now, then posts to that turn's own
    steer route. No new dispatch, conversation or worker turn is created: one dispatch keeps its
    identity and a steer reaches the turn that is live.

    Delivery is refused, never redirected. A finished chain, an unknown or ambiguous id, a live
    turn the host cannot be reached for, a chain that cannot be read to its end, a successor that
    is armed but not started, and a workspace Control Room no longer grants all stop here with a
    specific reason; no other dispatch, turn, conversation or workspace is ever substituted.

    Acceptance and delivery are distinct. A 2xx from Control Room's steer route means the host took
    the request (``steer_state`` ``accepted``); the route sends no delivery receipt and exposes no
    live-input read (see ``STEER_DELIVERY_NOTE``), so Mercury reports ``delivery`` ``unconfirmed``
    and never claims the text landed. A runtime that does not support mid-turn steering is
    ``unsupported``; nothing is queued as a substitute turn.
    """
    record, problem = _resolve_or_error(dispatch_id)
    if problem is not None:
        problem.update({"steer_state": "refused", "delivery": "not_attempted",
                        "delivery_confirmed": False, "refused": True})
        return problem
    text = str(message or "").strip()
    if not text:
        return _steer_refusal(record, "Enter the steering message to send to this dispatch.")
    if record["surface"] != "ide":
        return _steer_refusal(
            record, "Steering reaches the live turn of an IDE dispatch; the Workbench card route "
                    "is synchronous and has no turn to steer. No steering was sent.")
    if record["status"] in TERMINAL_STATES and not _chain_pending(record):
        return _steer_refusal(
            record, f"This dispatch is already {record['status']} and its chain has resolved; "
                    "there is no live turn to steer. No steering was sent.")
    record, live_turn, refusal = _steer_live_turn(record)
    if refusal is not None:
        return refusal
    # Authorisation is the dispatch's own: the workspace it ran in must still be one Control Room
    # grants, checked exactly as a new dispatch is, so a steer can never reach a workspace the
    # caller could not dispatch to. A steer reaches a turn already running, so it creates no new
    # core choice, and the Workbench (card) case is refused above.
    try:
        workspaces = SURFACES.workspaces()
    except ControlRoomError as error:
        return _steer_refusal(
            record, f"Control Room's granted workspaces could not be read to authorise this steer "
                    f"({error}); no steering was sent.")
    target_workspace = record.get("workspace_id") or WORKER_WORKSPACE
    if not any(row.get("id") == target_workspace for row in workspaces):
        return _steer_refusal(
            record, f"This dispatch ran in workspace {target_workspace}, which Control Room no "
                    "longer grants; no steering was sent, and no other workspace was substituted.")
    try:
        result = WORKER.request("POST", f"/api/mycelia/{WORKER_MIND}/native/{live_turn}/steer",
                                {"message": text}, timeout=30)
    except ControlRoomError as error:
        unsupported = "does not support mid-turn steering" in str(error)
        reason = (f"The live runtime for turn {live_turn} does not offer mid-turn steering, so the "
                  "steer was not delivered. Nothing was queued as a substitute turn."
                  if unsupported else
                  f"Control Room refused the steer for turn {live_turn} ({error}); nothing was "
                  "delivered and nothing was redirected.")
        return _steer_refusal(record, reason, state="unsupported" if unsupported else "refused",
                              turn_id=live_turn)
    _record_steer(record["id"], state="accepted", delivery="unconfirmed", turn_id=live_turn)
    return {"id": record["id"], "status": record.get("status"),
            "steer_state": "accepted", "delivery": "unconfirmed",
            "delivery_confirmed": False, "refused": False, "turn_id": live_turn, "host": result,
            "delivery_note": STEER_DELIVERY_NOTE,
            "message": (f"Control Room accepted the steer for live turn {live_turn} of dispatch "
                        f"{record['id']}; no new dispatch, conversation or turn was created. "
                        "Delivery is unconfirmed: " + STEER_DELIVERY_NOTE)}


def _decision_refusal(record, decision_id, reason, *, state="refused", turn_id=None):
    """An answer that started no successor, as an explicit payload carrying its own outcome.

    ``refused`` is true for every such outcome — an obstacle before the host, a decision the host
    already resolved, or none held at all — so a caller can tell a request that did nothing from one
    that started a turn. Unlike a steer, nothing is written to the dispatch: the decision columns
    hold Control Room's own pause state, and a local refusal must never overwrite what the host
    reports. Returns the successor it already names when the host resolved the decision earlier.
    """
    return {"id": record["id"], "status": record.get("status"), "decision_id": decision_id,
            "outcome": state, "refused": True, "turn_id": turn_id,
            "successor_id": (record.get("decision_successor_id")
                             if state in ("answered", "cancelled") else None),
            "message": reason}


def _paused_decision(record, decision_id):
    """The paused turn holding *decision_id*, or an explicit refusal (see ``_decision_refusal``).

    Reads the turn Mercury is following, walks Control Room's continuation chain to its end — the
    paused turn carries no successor — and requires the host's own ``pendingDecision`` to name the
    requested id. A host without the continuation contract, an unreachable host, a turn the host has
    no record of, a chain that cannot be read to its end, a decision the host no longer holds
    pending (answered or cancelled outside Mercury) and a decision this dispatch never held are each
    reported as their own honest outcome. Returns ``(record, pending, refusal)``.
    """
    conversation_id = record.get("conversation_id")
    turn_id = record.get("current_turn_id") or record.get("session_id")
    if not conversation_id or not turn_id:
        return record, None, _decision_refusal(
            record, decision_id, "This dispatch records no Control Room conversation or turn, so no "
                                 "paused decision can be found. No answer was sent.")
    try:
        turn = WORKER.turn(WORKER_MIND, conversation_id, turn_id, timeout=15)
    except ControlRoomError as error:
        return record, None, _decision_refusal(
            record, decision_id, f"Control Room could not be reached to read this dispatch's "
                                 f"decision ({error}); no answer was sent, and nothing was redirected.")
    DISPATCHES.note_contact(record["id"], activity=(turn or {}).get("activity"))
    record = DISPATCHES.get(record["id"]) or record
    if turn is None:
        return record, None, _decision_refusal(
            record, decision_id, f"Control Room has no record of turn {turn_id} for this dispatch, "
                                 "so no paused decision can be found. No answer was sent.")
    if not carries_contract(turn):
        return record, None, _decision_refusal(
            record, decision_id, "This dispatch's host carries no durable-decision continuation "
                                 "contract (its turn row has no pendingDecision), so there is no "
                                 "answer route to use. No answer was sent.", state="older_host")
    outcome = _chain_outcome(record, turn, conversation_id)
    record, _ = _settle_chain(record, outcome)
    if not outcome["complete"]:
        return record, None, _decision_refusal(
            record, decision_id, "This dispatch's continuation chain could not be read to its end, "
                                 "so Mercury cannot tell which turn holds the decision; refusing "
                                 "rather than answering a turn that may not hold it. No answer was "
                                 "sent.")
    pending = outcome["pending_decision"]
    if pending and str(pending.get("id") or "") == decision_id:
        held = str(pending.get("conversationId") or "")
        if held and held != str(conversation_id):
            return record, None, _decision_refusal(
                record, decision_id, "Control Room's pending decision names a different conversation "
                                     "than this dispatch, so it is not this dispatch's decision. No "
                                     "answer was sent.")
        return record, pending, None
    if pending:
        return record, None, _decision_refusal(
            record, decision_id, f"Control Room holds a different pending decision "
                                 f"({pending.get('id')}) for this dispatch, not {decision_id}; no "
                                 "answer was sent for the one asked about.",
            state="unavailable", turn_id=str(pending.get("turnId") or "") or None)
    # The requested decision is no longer pending. Report what the chain honestly shows rather than
    # answering a pause that is not there.
    state = str(record.get("decision_state") or "")
    if str(record.get("decision_id") or "") == decision_id and state == "answered":
        successor = str(record.get("decision_successor_id") or "") or None
        return record, None, _decision_refusal(
            record, decision_id, "Control Room shows this decision as already answered and its one "
                                 f"successor {successor or 'turn'} started; this call started "
                                 "nothing.", state="answered")
    if str(record.get("decision_id") or "") == decision_id and state == "cancelled":
        return record, None, _decision_refusal(
            record, decision_id, "Control Room shows this decision as cancelled, with no successor "
                                 "to start; this call started nothing.", state="cancelled")
    return record, None, _decision_refusal(
        record, decision_id, f"Control Room holds no pending decision {decision_id} for this "
                             "dispatch; no answer was sent.", state="unavailable")


def lantern_answer_decision(dispatch_id, decision_id, answer, memory_grant=None):
    """Answer the durable decision a paused Control Room turn is holding, by the dispatch's id.

    A durable pause is Control Room's own: a checkpoint turn stops, seals its question, and the
    dispatch stays running with no result. This posts the user's own answer — verbatim, never
    polished, summarised or invented — to the paused turn's own answer route, named by the
    dispatch's original id and the decision id the notice carried, and Control Room starts the one
    successor turn that continues the work. No new dispatch, conversation or worker turn is created
    by Mercury, and a dispatch with no such pending pause is refused with its own outcome rather
    than answered.

    The returned ``outcome`` (see ``DECISION_OUTCOMES``) is one honest fact, and ``refused`` is true
    for everything but a fresh answer: a duplicate returns Control Room's already-started successor
    without starting a second, and a decision already answered or cancelled outside Mercury is
    reported as exactly that. Nothing is ever answered on the user's behalf.
    """
    record, problem = _resolve_or_error(dispatch_id)
    if problem is not None:
        problem.update({"decision_id": decision_id, "outcome": "refused", "refused": True})
        return problem
    # The answer is the user's own text and is sent exactly as given: whitespace, newlines and
    # unicode are its content, not formatting. Only a blank answer — no user text at all — is
    # refused, and nothing is ever substituted for it.
    if not isinstance(answer, str) or not answer.strip():
        return _decision_refusal(record, decision_id,
                                 "Enter the answer to send to this paused decision; Mercury never "
                                 "answers a decision itself.")
    if record["surface"] != "ide":
        return _decision_refusal(
            record, decision_id, "Durable decision pauses are held on an IDE dispatch's "
                                 "continuation turn; the Workbench card route is synchronous and "
                                 "holds none. No answer was sent.")
    record, paused, refusal = _paused_decision(record, decision_id)
    if refusal is not None:
        return refusal
    paused_turn = str(paused.get("turnId") or "").strip()
    if not paused_turn:
        return _decision_refusal(record, decision_id,
                                 "Control Room's pending decision names no paused turn, so its "
                                 "answer route cannot be addressed. No answer was sent.")
    # Authorisation is the dispatch's own, checked exactly as a new dispatch and a steer are: the
    # workspace it ran in must still be one Control Room grants, so an answer can never reach a
    # workspace the caller could not dispatch to. The bound workspace is never substituted.
    try:
        workspaces = SURFACES.workspaces()
    except ControlRoomError as error:
        return _decision_refusal(
            record, decision_id, f"Control Room's granted workspaces could not be read to authorise "
                                 f"this answer ({error}); no answer was sent.")
    target_workspace = record.get("workspace_id") or WORKER_WORKSPACE
    if not any(row.get("id") == target_workspace for row in workspaces):
        return _decision_refusal(
            record, decision_id, f"This dispatch ran in workspace {target_workspace}, which Control "
                                 "Room no longer grants; no answer was sent, and no other workspace "
                                 "was substituted.")
    body = {"decisionId": decision_id, "answer": answer}
    if isinstance(memory_grant, str) and memory_grant:
        body["memoryGrant"] = memory_grant
    try:
        result = WORKER.request(
            "POST", f"/api/mycelia/{WORKER_MIND}/native/{paused_turn}/answer", body, timeout=30)
    except ControlRoomError as error:
        if getattr(error, "status", None) == 404:
            return _decision_refusal(
                record, decision_id, f"Control Room has no answer route for turn {paused_turn} "
                                     "(404): this host does not carry the durable decision-answer "
                                     "API. No answer was sent.", state="older_host",
                turn_id=paused_turn)
        return _decision_refusal(
            record, decision_id, f"Control Room refused the answer for decision {decision_id} "
                                 f"({error}); nothing was sent and no successor was started.",
            turn_id=paused_turn)
    result = result if isinstance(result, dict) else {}
    duplicate = bool(result.get("duplicate"))
    successor = str(result.get("sessionId") or paused.get("successorId") or "").strip() or None
    DISPATCHES.update(record["id"], decision_state="answered", decision_successor_id=successor,
                      decision_message=None, decision_at=time.time(),
                      current_turn_id=successor or record.get("current_turn_id"))
    payload = {"id": record["id"], "status": record.get("status"), "decision_id": decision_id,
               "outcome": "duplicate" if duplicate else "answered", "refused": duplicate,
               "turn_id": paused_turn, "successor_id": successor, "host": result}
    if duplicate:
        payload["message"] = (
            f"Control Room already had decision {decision_id} answered and returned its successor "
            f"turn {successor or 'unknown'} without starting a second; no new turn was created.")
    else:
        payload["message"] = (
            f"Control Room accepted the answer to decision {decision_id} and started successor turn "
            f"{successor or 'unknown'} of dispatch {record['id']}; no new dispatch or conversation "
            "was created.")
    return payload


def lantern_worker_notify(dispatch_id, origin_question, events=None, admission=None):
    """Register one durable completion notification for *dispatch_id*.

    The request is recorded in the operational registry and bound to the originating conversation
    by the Mercury host after this turn (it alone holds the verified inbound origin). A dispatch
    that has already reached a terminal state is reported here instead of being watched, so a
    notice is never delivered for a completion that predates the request.

    ``events`` is the opt-in lifecycle-event subscription: absent or empty keeps the
    completion-only default. A subscription names only Control Room's closed vocabulary and needs
    the dispatch's own conversation and turn, because events are filtered to that dispatch's
    continuation chain; without both there is nothing to subscribe to and the request is refused
    rather than recording a subscription that could never deliver.
    """
    kinds, refusal = validate_lifecycle_kinds(events)
    if refusal is not None:
        return refusal
    text = str(origin_question or "").strip()
    # A verified request carries its own destination: the recorded row is read back by the
    # admitted conversation alone, so the native conversation runtime's array-shaped user turn
    # (which yields no origin text at all) still registers. The legacy route has nothing but the
    # text, so it is still refused without one.
    if not text and identity_columns(admission)[0] is None:
        return {"error": "Completion notifications can only be registered from the conversation "
                         "that asked for them."}
    record, problem = _resolve_or_error(dispatch_id)
    if problem is not None:
        return problem
    if kinds:
        conversation_id = str(record.get("conversation_id") or "").strip()
        turn_id = str(record.get("session_id") or record.get("current_turn_id") or "").strip()
        if not conversation_id or not turn_id:
            missing = "conversation" if not conversation_id else "turn"
            return {"id": record["id"], "status": record["status"], "registered": False,
                    "events": kinds,
                    "error": (f"Lifecycle-event subscriptions need the dispatch's Control Room "
                              f"{missing} id; this dispatch record has none, so no subscription "
                              "was recorded. Register without events for the completion notice, "
                              "or use lantern_worker_status while it runs.")}
    brief = _dispatch_brief(record)
    if record["status"] in TERMINAL_STATES:
        return {"id": record["id"], "status": record["status"], "assignment": brief["assignment"],
                "already_terminal": True, "registered": False,
                "message": ("This dispatch already finished, so nothing will notify later. Report its "
                            "state from this result" + (" and read the stored report with "
                            "lantern_worker_result." if brief["result_available"] else "."))}
    request_id = DISPATCHES.record_notify_request(record["id"], text, kinds=kinds, admission=admission)
    result = {"id": record["id"], "status": record["status"], "registered": True,
              "request_id": request_id}
    if kinds:
        result["events"] = kinds
        result["message"] = (
            "Completion notification registered, with lifecycle-event notices for "
            + ", ".join(kinds) + ". The Mercury host will post the one completion notice when the "
            "dispatch ends and one notice per subscribed event on that dispatch's own continuation "
            "chain; events for other turns in the same conversation are never reported. These are "
            "host-side notices: end the turn now and do not poll lantern_worker_status.")
    else:
        result["message"] = (
            "Completion notification registered. The Mercury host will post one notice in "
            "this conversation when the dispatch ends; end the turn now and do not poll "
            "lantern_worker_status in a loop.")
    return result


def _run_internal_tool(name, arguments):
    try:
        args = arguments if isinstance(arguments, dict) else {}
        chat_activity.tool_started(current_admission(), name, args)
        if name == "skills_list":
            result = skills_list(args.get("category", ""))
        elif name == "skill_view":
            result = skill_view(args.get("name", ""), args.get("file_path", ""))
        elif name == "skill_manage":
            result = skill_manage(args.get("action", ""), args.get("name", ""),
                                  category=args.get("category", ""),
                                  description=args.get("description", ""),
                                  instructions=args.get("instructions", ""),
                                  old_text=args.get("old_text", ""),
                                  new_text=args.get("new_text", ""),
                                  replace_all=bool(args.get("replace_all", False)),
                                  file_path=args.get("file_path", ""),
                                  content=args.get("content", ""),
                                  rationale=args.get("rationale", ""),
                                  evidence=args.get("evidence", ""),
                                  authorization_reference=args.get("authorization_reference", ""))
        elif name == "worker_memory_read":
            result = worker_memory_read(args.get("query", ""), args.get("limit", 6))
        elif name == "worker_activity":
            result = worker_activity()
        elif name == "cores_list":
            result = cores_list()
        elif name == "lantern_worker_surfaces":
            result = lantern_surfaces()
        elif name == "lantern_worker_start":
            result = lantern_start(args.get("message", ""), args.get("surface"),
                                   args.get("conversation_id"), args.get("core"), args.get("requires"),
                                   args.get("workspace"), args.get("_origin_question"),
                                   admission=current_admission())
        elif name == "lantern_worker_status":
            result = lantern_status(args.get("dispatch_id", ""), refresh=args.get("refresh", True))
        elif name == "lantern_worker_dispatches":
            result = lantern_dispatches(args.get("limit", 10), args.get("state"), args.get("surface"))
        elif name == "lantern_worker_result":
            result = lantern_result(args.get("dispatch_id", ""), args.get("offset", 0), args.get("length"))
        elif name == "lantern_worker_cancel":
            result = lantern_cancel(args.get("dispatch_id", ""))
        elif name == "lantern_worker_steer":
            result = lantern_steer(args.get("dispatch_id", ""), args.get("message", ""))
        elif name == "lantern_worker_answer_decision":
            result = lantern_answer_decision(args.get("dispatch_id", ""), args.get("decision_id", ""),
                                             args.get("answer"), args.get("memory_grant"))
        elif name == "lantern_worker_notify":
            result = lantern_worker_notify(args.get("dispatch_id", ""), args.get("_origin_question"),
                                           args.get("events"), admission=current_admission())
        elif name == "request_local_task":
            from .local_tasks import MercuryTaskService
            origin = str(args.get("_origin_question") or "").strip()
            request_id = MercuryTaskService().record_request(
                origin, args.get("objective", ""), args.get("agreed_scope", ""),
                args.get("completion_criteria", ""), args.get("authorization_reference", ""),
            )
            result = {"recorded": True, "request_id": request_id,
                      "message": "Local task request recorded. The Mercury host will validate it and switch after this chat turn."}
        elif name == "request_history_review":
            from .review import ReviewService
            origin = str(args.get("_origin_question") or "").strip()
            request_id = ReviewService().record_request(origin)
            result = {"recorded": True, "request_id": request_id,
                      "message": "Historical review request recorded. The Mercury host will enqueue it as a durable background job after this chat turn; it runs outside this conversation."}
        else:
            result = {"error": "Unknown Mercury tool."}
    except Exception as error:  # tool failures are returned to the model, not raised to Control Room
        result = {"error": f"{type(error).__name__}: {error}"[:2000]}
    text = json.dumps(result, ensure_ascii=False)
    return text[:MAX_TOOL_RESULT] + ("\n[truncated]" if len(text) > MAX_TOOL_RESULT else "")


def _upstream(payload, admission=None):
    """Post one chat completion to the request's upstream.

    A verified admission that names a core registry route is resolved from that registry's own
    provider store and posted there; a :class:`core_routes.CoreRouteError` propagates rather than
    falling back to the default upstream. An admission with no route, or no admission at all
    (the legacy request), uses the default upstream unchanged. The key is never logged or
    returned.
    """
    if admission is None:
        admission = current_admission()
    route = admission.route if admission is not None else None
    if route is not None:
        registry, endpoint = route
        base_url, key = core_routes.credentials(registry, endpoint, proxy_port=PROXY_PORT)
        bound = admission.destination
        if core_routes.fingerprint(base_url) != bound:
            raise core_routes.CoreRouteError(
                "The routed endpoint's upstream no longer matches the destination the host "
                "signed; refusing to post the turn.")
    else:
        base_url = UPSTREAM_BASE
        key = upstream_key()
        if not key:
            raise RuntimeError("Mercury upstream API key is not configured.")
    headers = {"Content-Type": "application/json", "Accept": "application/json",
               "User-Agent": "Mercury/0.1", "Authorization": f"Bearer {key}"}
    request = urllib.request.Request(
        base_url + "/chat/completions",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers, method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=600) as response:
        raw = response.read(8_000_001)
    if len(raw) > 8_000_000:
        raise RuntimeError("The upstream response exceeded the limit.")
    return json.loads(raw.decode("utf-8"))


def _upstream_models():
    """The upstream model catalogue, forwarded verbatim so Control Room can read each
    model's declared input modalities. The key is optional: OpenRouter's catalogue is
    public, and a local endpoint may need none."""
    headers = {"Accept": "application/json", "User-Agent": "Mercury/0.1"}
    key = upstream_key()
    if key:
        headers["Authorization"] = f"Bearer {key}"
    request = urllib.request.Request(UPSTREAM_BASE + "/models", headers=headers, method="GET")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=30) as response:
        raw = response.read(MAX_CATALOG + 1)
    if len(raw) > MAX_CATALOG:
        raise RuntimeError("The upstream model catalogue exceeded the limit.")
    return json.loads(raw.decode("utf-8"))


def _request_key(messages):
    """The byte-identical retry key: the request's own system+user content, nothing else.

    The proxy HTTP path carries no conversation, turn or session id, so a retry can only be
    recognised by an identical body. This key is used for exactly that and never to identify a
    conversation.
    """
    import hashlib
    parts = [(m.get("role"), m.get("content")) for m in messages if m.get("role") in ("system", "user")]
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def _receipt_keys(messages):
    """The tool_call-id tuples that identify a returned batch Control Room sends back.

    A Control Room turn re-sends the assistant message the proxy returned, so the tool_call ids
    in that message identify the batch regardless of any drift in the system or user text around
    it. Returns the non-empty id tuples, the newest assistant message first.
    """
    keys = []
    for message in reversed(messages):
        if message.get("role") != "assistant":
            continue
        ids = tuple(sorted(str(call.get("id")) for call in (message.get("tool_calls") or [])
                           if isinstance(call, dict) and call.get("id")))
        if ids:
            keys.append(ids)
    return keys


class ProxyState:
    """Per-request scratch state, keyed so a retry is recognised without a request id.

    A request that carries a verified identity keys its state by that admitted
    (mycelium, conversation, turn) scope; a legacy direct request, which carries none, keeps the
    bare byte-identical request key. ``turns`` replays the response — or the messages already
    advanced past a side-effecting tool batch — for a retry, so a provider timeout after a
    successful tool execution never re-runs it. ``pending`` carries a mixed batch's internal
    receipts to the follow-up, keyed by the passthrough tool_call ids Control Room echoes back,
    which survive system/user drift.
    """

    TURN_TTL = 900.0

    def __init__(self):
        self.pending = {}
        self.turns = {}
        self.lock = threading.Lock()

    @staticmethod
    def _key(key, scope):
        """One entry's key: the admitted (mycelium, conversation, turn) scope when the request
        carries an identity, else the bare legacy key. Two conversations with identical prompts
        therefore never share a receipt or a resumed turn."""
        return (scope, key) if scope else key

    def take_turn(self, key, scope=None):
        now = time.time()
        with self.lock:
            for stale in [k for k, entry in self.turns.items()
                          if now - entry["at"] > self.TURN_TTL]:
                del self.turns[stale]
            return self.turns.get(self._key(key, scope))

    def store_turn(self, key, messages, response, scope=None):
        entry = {"messages": [dict(m) for m in messages], "response": response, "at": time.time()}
        with self.lock:
            self.turns[self._key(key, scope)] = entry

    def drop_turn(self, key, scope=None):
        with self.lock:
            self.turns.pop(self._key(key, scope), None)

    def stash_receipts(self, ids, payload, scope=None):
        if not ids:
            return
        with self.lock:
            self.pending[self._key(ids, scope)] = payload

    def take_receipts(self, messages, scope=None):
        with self.lock:
            for ids in _receipt_keys(messages):
                payload = self.pending.pop(self._key(ids, scope), None)
                if payload is not None:
                    return payload
        return None


STATE = ProxyState()


def _is_auxiliary_completion(payload, messages):
    """True for Control Room's own tool-free one-shot completions.

    Those carry no tools, at most a system+user exchange, and either a payload
    ``max_tokens`` cap (dream packing) or one of the auxiliary system prompts
    (running summary, memory writer/reviewer). A Mercury chat turn whose card
    offers no recall or web tool has the same message shape but none of those
    markers, so it keeps Mercury's tools.
    """
    if payload.get("tools") or len(messages) > 2:
        return False
    if payload.get("max_tokens") is not None:
        return True
    system = next((m for m in messages if m.get("role") == "system"), None)
    text = str((system or {}).get("content") or "")
    return any(text.startswith(prefix) for prefix in AUXILIARY_SYSTEM_PREFIXES)


def run_chat(payload, admission=None):
    """Run one chat turn, bound to *admission* when the request carries a verified identity.

    The admitted identity is published for this thread for the whole turn — so the tools it runs
    record rows under the same conversation — and every piece of scratch state is scoped to it, so
    two conversations with identical prompts never share a resumed turn or a receipt. A legacy
    direct request carries no admission and keeps the previous, unscoped behaviour.
    """
    _ADMISSION.value = admission
    try:
        return _chat_turn(payload, admission.scope if admission is not None else None)
    finally:
        _ADMISSION.value = None


CONSULT_PREFIX = "[Lantern Line consultation] "
_CONSULT_BLOCKED = {"lantern_worker_start", "lantern_worker_steer", "lantern_worker_cancel",
                    "lantern_worker_answer_decision", "lantern_worker_notify", "request_local_task",
                    "request_history_review", "skill_manage"}


def _chat_turn(payload, scope):
    messages = [dict(m) for m in payload.get("messages", [])]
    if not messages:
        raise RuntimeError("No messages in request.")
    if _is_auxiliary_completion(payload, messages):
        return _upstream({**payload, "stream": False})
    first_system = next((m for m in messages if m.get("role") == "system"), None)
    surface_prompt = MERCURY_PROMPT + workshop.note()
    if first_system is not None:
        first_system["content"] = str(first_system.get("content") or "") + surface_prompt
    else:
        messages.insert(0, {"role": "system", "content": surface_prompt.strip()})
    request_key = _request_key(messages)
    resumed = STATE.take_turn(request_key, scope)
    if resumed is not None:
        # A retry of a request the proxy already handled: replay the stored answer, or resume the
        # messages the turn had already advanced — never execute the same side-effecting batch twice.
        if resumed["response"] is not None:
            return resumed["response"]
        messages = [dict(m) for m in resumed["messages"]]
    else:
        receipts = STATE.take_receipts(messages, scope)
        if receipts:
            messages[0]["content"] += ("\n\nMercury tool results from earlier calls in this "
                                       "conversation:\n" + receipts)
    supplied = payload.get("tools") or []
    supplied_names = {((t.get("function") or {}).get("name")) for t in supplied if isinstance(t, dict)}
    tools = [*supplied, *[t for t in TOOLS if t["function"]["name"] not in supplied_names]]
    origin_question = next(
        (str(m.get("content") or "") for m in reversed(messages)
         if m.get("role") == "user" and isinstance(m.get("content"), str)), "",
    )
    consultation = origin_question.startswith(CONSULT_PREFIX)
    if consultation:
        tools = [tool for tool in tools if tool["function"]["name"] not in _CONSULT_BLOCKED]
        messages[0]["content"] += "\nAnswer the consulting worker directly. Do not delegate or start work."
    base = {k: v for k, v in payload.items() if k not in ("messages", "tools", "tool_choice", "stream")}
    base["stream"] = False
    for _ in range(MAX_LOOP):
        response = _upstream({**base, "messages": messages, "tools": tools, "tool_choice": "auto"})
        try:
            message = response["choices"][0]["message"]
        except (KeyError, IndexError, TypeError):
            raise RuntimeError("The upstream returned an unreadable chat response.")
        calls = message.get("tool_calls") or []
        if not calls:
            STATE.drop_turn(request_key, scope)
            return response
        if consultation and any((c.get("function") or {}).get("name") in _CONSULT_BLOCKED for c in calls):
            raise RuntimeError("Lantern Line consultations cannot start or modify work.")
        internal = [c for c in calls if (c.get("function") or {}).get("name") in {t["function"]["name"] for t in TOOLS}]
        passthrough = [c for c in calls if c not in internal]
        if passthrough:
            if internal:
                results = []
                for call in internal:
                    function = call.get("function") or {}
                    try:
                        args = json.loads(function.get("arguments") or "{}")
                    except (ValueError, TypeError):
                        args = {}
                    if function.get("name") in _HOST_CONTEXT_TOOLS:
                        args = {**args, "_origin_question": origin_question}
                    results.append({"name": function.get("name"), "id": call.get("id"),
                                    "result": _run_internal_tool(function.get("name"), args)})
                STATE.stash_receipts(
                    tuple(sorted(str(c.get("id")) for c in passthrough if c.get("id"))),
                    json.dumps(results, ensure_ascii=False), scope)
                filtered = dict(message)
                filtered["tool_calls"] = passthrough
                response = {"choices": [{**response["choices"][0], "message": filtered}],
                            **{k: v for k, v in response.items() if k != "choices"}}
                STATE.store_turn(request_key, messages, response, scope)
            return response
        # Execute Mercury's own tools and continue the model turn locally.
        messages.append(message)
        for call in internal:
            function = call.get("function") or {}
            try:
                args = json.loads(function.get("arguments") or "{}")
            except (ValueError, TypeError):
                args = {}
            if function.get("name") in _HOST_CONTEXT_TOOLS:
                args = {**args, "_origin_question": origin_question}
            messages.append({
                "role": "tool", "tool_call_id": call.get("id"),
                "content": _run_internal_tool(function.get("name"), args),
            })
        STATE.store_turn(request_key, messages, None, scope)
    raise RuntimeError("Mercury tool loop exceeded its limit.")


def _sse_body(response):
    """A resolved completion replayed as OpenAI ``chat.completion.chunk`` SSE frames.

    Mercury buffers the whole turn upstream, because its internal tool loop must stay invisible
    to the client, so a streamed request is answered from the finished answer rather than live.
    A card runtime that asks for ``stream: true`` waits for the event stream and reads nothing
    useful out of a JSON body: Oh My Pi reached its retry cap, discarded the turn and left the
    answer empty.
    """
    envelope = {"id": response.get("id"), "created": response.get("created"),
                "model": response.get("model"), "object": "chat.completion.chunk"}
    choice = response["choices"][0]
    message = choice.get("message") or {}
    frames = [{**envelope, "choices": [{"index": 0, "finish_reason": None,
                                        "delta": {"role": "assistant",
                                                  "content": message.get("content")}}]}]
    for index, call in enumerate(message.get("tool_calls") or []):
        function = call.get("function") or {}
        frames.append({**envelope, "choices": [{"index": 0, "finish_reason": None, "delta": {
            "tool_calls": [{"index": index, "id": call.get("id"), "type": "function",
                            "function": {"name": function.get("name"),
                                         "arguments": function.get("arguments")}}]}}]})
    final = {**envelope, "choices": [{"index": 0, "delta": {},
                                      "finish_reason": choice.get("finish_reason") or "stop"}]}
    if response.get("usage") is not None:
        final["usage"] = response["usage"]
    frames.append(final)
    return "".join(f"data: {json.dumps(frame, ensure_ascii=False)}\n\n" for frame in frames) \
        + "data: [DONE]\n\n"


def _notify_secret():
    """The shared secret for ``/notifications`` (see ``administration.notify_secret``).

    Control Room sends it as ``X-Control-Room-Notify-Key``; nothing else on this path
    authenticates, so an empty result disables delivery entirely (a 503, never a
    silent accept).
    """
    return notify_secret()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        # Never log conversation content or credentials.
        pass

    def _json(self, status, payload):
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _event_stream(self, response):
        raw = _sse_body(response).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _settings_authorized(self):
        """Verify the operator's Control Room browser session before any work.

        A refusal is answered in the proxy's own error shape and drops the
        connection, exactly like the identity rejection path.
        """
        try:
            operator_session(self.headers)
        except SettingsError as error:
            self._json(error.status, {"error": {"message": error.message,
                                                "type": "mercury_proxy_error"}})
            self.close_connection = True
            return False
        return True

    def _settings_error(self, error):
        self._json(error.status, {"error": {"message": error.message,
                                            "type": "mercury_proxy_error"}})

    def _bridges(self):
        if not self._settings_authorized():
            return
        from .bridges import request
        body = {"action": "list"}
        if self.command == "POST":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if (not 0 < length <= 32768 or self.headers.get("Origin")
                        or self.headers.get_content_type() != "application/json"):
                    raise ValueError()
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict) or body.get("action") in ("mcp_list","mcp_call"):
                    raise ValueError()
            except (ValueError, RecursionError):
                self._json(400, {"error": "Invalid bridge request."})
                return
        try:
            result = request(body)
        except (OSError, ValueError):
            self._json(503, {"error": "Mercury gateway unavailable. Check that it is running."})
            return
        self._json(400 if "error" in result else 200, result)

    def _notifications(self):
        """``POST /notifications``: one strict health event behind a shared secret.

        No browser session or loopback cookie travels on this path — Control Room's
        notify transport carries only the ``X-Control-Room-Notify-Key`` header. The
        event is validated before any byte reaches the gateway, and delivery runs
        through the configured Discord bridge with no model call anywhere here.
        """
        secret = _notify_secret()
        if not secret:
            self._json(503, {"error": {"message": "Notification delivery is not configured.",
                                       "type": "mercury_proxy_error"}})
            return
        presented = self.headers.get("X-Control-Room-Notify-Key", "").encode("utf-8")
        if not hmac.compare_digest(presented, secret.encode("utf-8")):
            self._json(401, {"error": {"message": "Not authorised to deliver notifications.",
                                       "type": "mercury_proxy_error"}})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= NOTIFY_MAX_BODY:
                raise ValueError()
            event = json.loads(self.rfile.read(length).decode("utf-8"))
            validate_event(event)
        except NotificationError as error:
            self._json(400, {"error": {"message": error.message or "Send one strict JSON event.",
                                       "type": "mercury_proxy_error"}})
            return
        except (OSError, ValueError, RecursionError):
            self._json(400, {"error": {"message": "Send one strict JSON event.",
                                       "type": "mercury_proxy_error"}})
            return
        try:
            from .bridges import request
            result = request({"action": "notify", "event": event}, timeout=10)
        except (OSError, ValueError):
            self._json(503, {"error": {"message": "Mercury gateway unavailable. Check that it is running.",
                                       "type": "mercury_proxy_error"}})
            return
        if not isinstance(result, dict):
            self._json(502, {"error": {"message": "Notification delivery failed.",
                                       "type": "mercury_proxy_error"}})
            return

        if result.get("ok"):
            duplicate = bool(result.get("duplicate"))
            self._json(200, {"delivered": not duplicate, "duplicate": duplicate})
            return
        status = result.get("status")
        if type(status) is not int or not 400 <= status <= 599:
            status = 502
        message = result.get("message") or result.get("error") or "Notification delivery failed."
        self._json(status, {"error": {"message": str(message), "type": "mercury_proxy_error"}})

    def _admin_authorized(self):
        """Verify the shared admin secret before any work. An empty configuration
        disables the plane entirely (a 503, never a silent accept), exactly like
        notification delivery.
        """
        secret = admin_secret()
        if not secret:
            self._json(503, {"error": {"message": "Backup administration is not configured.",
                                       "type": "mercury_proxy_error"}})
            return False
        presented = self.headers.get("X-Control-Room-Admin-Key", "").encode("utf-8")
        if not hmac.compare_digest(presented, secret.encode("utf-8")):
            self._json(401, {"error": {"message": "Not authorised to administer backups.",
                                       "type": "mercury_proxy_error"}})
            return False
        return True

    def _admin_describe(self):
        """``GET /admin/describe``: identity and the bound store; no side effects."""
        if not self._admin_authorized():
            return
        self._json(200, admin_describe())

    def _admin_operations(self):
        """``POST /admin/operations``: one backup operation against this installation's store."""
        if not self._admin_authorized():
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= ADMIN_MAX_BODY:
                raise ValueError()
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            name, payload = validate_operation(body)
        except AdminError as error:
            self._json(error.status, {"error": {"message": error.message,
                                                "type": "mercury_proxy_error"}})
            return
        except (OSError, ValueError, RecursionError):
            self._json(400, {"error": {"message": "Send one strict JSON operation.",
                                       "type": "mercury_proxy_error"}})
            return
        try:
            result = admin_operation(name, payload)
        except AdminError as error:
            self._json(error.status, {"error": {"message": error.message,
                                                "type": "mercury_proxy_error"}})
            return
        self._json(200, {"service": SERVICE, "result": result})

    def do_GET(self):
        if self.path == "/settings/bridges":
            return self._bridges()
        if self.path.rstrip("/") in ("/v1/models", "/models"):
            try:
                self._json(200, _upstream_models())
            except (OSError, ValueError) as error:
                self._json(502, {"error": {"message": f"Mercury proxy: {error}",
                                           "type": "mercury_proxy_error"}})
        elif self.path.rstrip("/") == "/settings/cores":
            if not self._settings_authorized():
                return
            try:
                payload = cores_payload(settings_directory())
            except ControlRoomError as error:
                self._json(503, {"error": {"message": f"Mercury settings: {error}",
                                           "type": "mercury_proxy_error"}})
                return
            if not payload.get("registry_available") or not payload.get("personal_available"):
                message = (payload.get("registry_error") or payload.get("personal_error")
                           or "the core registry or personal host is unreachable")
                self._json(503, {"error": {"message": f"Mercury settings: {message}",
                                           "type": "mercury_proxy_error"}})
                return
            self._json(200, payload)
        elif self.path.rstrip("/") == "/settings/storage":
            if not self._settings_authorized():
                return
            # Read-only: the projection carries its own state, so an unreachable
            # Control Room answers with the reason rather than a proxy error.
            self._json(200, storage_payload())
        elif self.path.rstrip("/") == "/admin/describe":
            return self._admin_describe()
        elif self.path.rstrip("/") in ("", "/health"):
            self._json(200, {"status": "ok"})
        else:
            self._json(404, {"error": "Not found."})

    def do_POST(self):
        if self.path == "/settings/bridges":
            return self._bridges()
        if self.path.rstrip("/") == "/settings/select":
            # The operator session is checked before a byte of the body is read.
            if not self._settings_authorized():
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > MAX_BODY:
                    raise ValueError("Invalid request size.")
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(body, dict):
                    raise ValueError("Invalid request.")
                scope, core_id = body.get("scope"), body.get("coreId")
            except (OSError, ValueError) as error:
                self._json(400, {"error": {"message": f"Mercury settings: {error}",
                                           "type": "mercury_proxy_error"}})
                return
            try:
                result = select_core(settings_directory(), scope, core_id)
            except SettingsError as error:
                self._settings_error(error)
                return
            self._json(200, result)
            return
        if self.path.rstrip("/") == "/notifications":
            return self._notifications()
        if self.path.rstrip("/") == "/admin/operations":
            return self._admin_operations()
        if self.path.rstrip("/") not in ("/v1/chat/completions", "/chat/completions"):
            self._json(404, {"error": "Not found."})
            return
        # Verify the identity claim before reading a byte of the body: an unverified request is
        # answered and its connection dropped, and its body is never parsed, dispatched or run.
        try:
            admission = verify_identity_request(self.headers)
        except identity.IdentityRejection as rejection:
            self._json(rejection.status, {"error": {"message": rejection.message,
                                                    "type": "mercury_proxy_error"}})
            self.close_connection = True
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > MAX_BODY:
                raise ValueError("Invalid request size.")
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("Invalid request.")
            response = run_chat(payload, admission)
            if payload.get("stream") is True:
                self._event_stream(response)
            else:
                self._json(200, response)
        except Exception as error:
            self._json(502, {"error": {"message": f"Mercury proxy: {error}", "type": "mercury_proxy_error"}})


def serve(host="127.0.0.1", port=None):
    port = int(os.environ.get("MERCURY_PROXY_PORT", "8878")) if port is None else port
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"Mercury tool proxy ready at http://{host}:{port}/v1", flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == "__main__":
    serve()
