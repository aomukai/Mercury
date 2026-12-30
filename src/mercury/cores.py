"""Control Room core-card directory and explicit Mercury core selections.

The main Control Room (`127.0.0.1:8765`) is the single source of truth for the
core definitions Vesta may select for conversation and local agentic turns. The
personal Control Room (`127.0.0.1:8877`) still executes those turns and owns the
personal Mycelium; its own core DB is not the selection registry and no card is
copied into it. Worker delegation keeps its own independent selection against
the worker host's active cards.

A turn is bound to the definition resolved when it starts: Mercury sends the
registry id, the definition digest and the resolved snapshot with the turn, and
the execution host resolves/freezes that same definition. Editing or renaming a
card in the registry afterwards therefore cannot change or interrupt a running
turn: the next turn adopts the registry's current definition and the stored
selection is re-recorded to match. A missing, archived or unsupported core still
fails clearly; there is no automatic router and no fallback to another card.

Changing a selected card never changes the personal Mycelium mind identity.
Conversation mappings are kept per (Discord thread, core card), so changing a
core neither mixes card conversations nor destroys the old conversation.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
from pathlib import Path

from .control_room import SNAPSHOT_FIELDS, ControlRoomClient, ControlRoomError, advertises

HOME = Path.home()
DEFAULT_CONFIG = HOME / ".local/share/mercury/config.json"
DEFAULT_STATE_DB = HOME / ".local/share/mercury/mercury.sqlite3"
SCOPES = ("conversation", "local", "worker")
SCOPE_LABELS = {"conversation": "Conversation core", "local": "Local agentic core", "worker": "Worker core"}
REGISTRY_PROTOCOL = "core-registry/v1"
# The execution identity of a card. A rename must not invalidate a selection, so
# the display name is deliberately not covered; every execution-relevant field
# is sealed on the registry side and covered here.
DIGEST_FIELDS = ("id", "endpoint", "model", "cli", "internet")
#: A sealed reasoning effort is a sixth digest field, which only a host that
#: advertises this capability computes. A host that omits it resolves the
#: five-field digest, so an explicit-effort card could never agree with it.
EFFORT_CAPABILITY = ("effort.policy", 1)
#: The entry point of the Control Room installation Mercury executes turns with.
HOST_SCRIPT = Path("personal") / "host.py"
_EXECUTION_TTL = 60.0


def load_core_config(config=None):
    if config is not None:
        data = dict(config)
    else:
        data = {}
        try:
            path = Path(os.environ.get("MERCURY_CONFIG", DEFAULT_CONFIG))
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            pass
    worker_root = os.environ.get("MERCURY_WORKER_ROOT") or data.get("worker_root") \
        or str(HOME / ".local/share/control-room/personal")
    worker_port = int(os.environ.get("MERCURY_WORKER_PORT") or data.get("worker_port") or 8765)
    return {
        "personal_root": os.environ.get("MERCURY_PERSONAL_ROOT") or data.get("personal_root")
        or str(HOME / ".local/share/mercury/mycelium"),
        "personal_port": int(os.environ.get("MERCURY_PERSONAL_PORT") or data.get("personal_port") or 8877),
        "worker_root": worker_root,
        "worker_port": worker_port,
        # The registry is normally the same installation as the worker host, but
        # the two roles stay separate: worker selection never leaks into chat.
        "registry_root": os.environ.get("MERCURY_REGISTRY_ROOT") or data.get("registry_root") or worker_root,
        "registry_port": int(os.environ.get("MERCURY_REGISTRY_PORT")
                             or data.get("registry_port") or worker_port),
        "registry_id": os.environ.get("MERCURY_REGISTRY_ID") or data.get("registry_id") or "main",
        "state_db": os.environ.get("MERCURY_STATE_DB") or data.get("state_db") or str(DEFAULT_STATE_DB),
        # The Control Room installation the personal execution host is run from.
        # It is deployment configuration, not a constant: a cutover between
        # checkouts moves the dependency by changing this one value.
        "control_room_root": (os.environ.get("MERCURY_CONTROL_ROOM_ROOT")
                              or data.get("control_room_root")),
    }


def host_installation(config=None):
    """The Control Room installation this Mercury is bound to, and its host script.

    ``present`` is whether that installation really holds the personal host
    entry point, so a stale path is reported as itself instead of surfacing later
    as a host that will not start.
    """
    root = (config or {}).get("control_room_root")
    if not root:
        return {"root": None, "host": None, "present": False}
    path = Path(root).expanduser()
    host = path / HOST_SCRIPT
    return {"root": str(path), "host": str(host), "present": host.is_file()}


def card_snapshot(card, registry):
    """The immutable per-turn view of one card, with a stable execution digest."""
    definition = {field: card.get(field) for field in SNAPSHOT_FIELDS}
    canonical = {field: definition.get(field) for field in DIGEST_FIELDS}
    # core-registry/v1 keeps its five-field digest for Runtime default only; a sealed
    # ``effort`` adds the sixth field, exactly as the host's ``execution_digest`` does.
    if definition.get("effort") is not None:
        canonical["effort"] = definition["effort"]
    digest = hashlib.sha256(
        json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return {**definition, "registry": registry, "digest": digest}


class CoreSelectionStore:
    def __init__(self, path=DEFAULT_STATE_DB):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        with self._connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS core_selections(
                scope TEXT PRIMARY KEY,
                core_id TEXT NOT NULL,
                core_name TEXT NOT NULL,
                host TEXT NOT NULL,
                updated REAL NOT NULL,
                registry TEXT,
                digest TEXT,
                definition TEXT)""")
            # Additive on a selection written before the registry unification: it
            # keeps its id/name and is reported as no longer available instead of
            # being auto-replaced or deleted.
            for name in ("registry", "digest", "definition"):
                self._add_column(db, name, "TEXT")

    @staticmethod
    def _add_column(db, name, definition):
        try:
            db.execute(f"ALTER TABLE core_selections ADD COLUMN {name} {definition}")
        except sqlite3.OperationalError as error:
            if "duplicate column name" not in str(error).lower():
                raise

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=8)
        db.row_factory = sqlite3.Row
        return db

    def select(self, scope, card, host, registry=None, snapshot=None):
        snapshot = snapshot or card_snapshot(card, registry)
        with self.lock, self._connect() as db:
            db.execute(
                "INSERT INTO core_selections(scope,core_id,core_name,host,updated,registry,digest,definition) "
                "VALUES(?,?,?,?,?,?,?,?) "
                "ON CONFLICT(scope) DO UPDATE SET core_id=excluded.core_id, core_name=excluded.core_name, "
                "host=excluded.host, updated=excluded.updated, registry=excluded.registry, "
                "digest=excluded.digest, definition=excluded.definition",
                (scope, str(card["id"]), str(card.get("name") or ""), host, time.time(),
                 snapshot.get("registry"), snapshot.get("digest"),
                 json.dumps(snapshot, ensure_ascii=False, sort_keys=True)),
            )

    def clear(self, scope):
        with self.lock, self._connect() as db:
            db.execute("DELETE FROM core_selections WHERE scope=?", (scope,))

    def get(self, scope):
        with self._connect() as db:
            row = db.execute("SELECT * FROM core_selections WHERE scope=?", (scope,)).fetchone()
        return dict(row) if row else None

    def all(self):
        with self._connect() as db:
            rows = db.execute("SELECT * FROM core_selections").fetchall()
        return {row["scope"]: dict(row) for row in rows}


def _card_view(card):
    return {
        "id": card.get("id"), "name": card.get("name"),
        "model": card.get("model"), "provider": card.get("provider"),
        "endpoint": card.get("endpoint"), "cli": card.get("cli"),
        "runtimeId": card.get("runtimeId"), "internet": bool(card.get("internet")),
        "effort": card.get("effort"),
        "registry": card.get("registry"), "digest": card.get("digest"),
    }


def _tiny(value, limit=16):
    text = str(value or "")
    return text[:limit] + ("…" if len(text) > limit else "")


def card_line(card):
    details = []
    if card.get("model"):
        details.append(str(card["model"]))
    if card.get("provider"):
        details.append(str(card["provider"]))
    if card.get("cli"):
        details.append("cli=" + str(card["cli"]))
    if card.get("effort") is not None:
        details.append("sealed effort=" + str(card["effort"]))
    return f"{card.get('name')} [{_tiny(card.get('id'))}]" + (" · " + " · ".join(details) if details else "")


class CoreDirectory:
    """Registry-backed definitions, explicit selection, host-bound execution."""

    def __init__(self, config=None, *, registry=None, personal=None, worker=None, store=None, timeout=15):
        self.config = load_core_config(config)
        self.personal = personal or ControlRoomClient(
            self.config["personal_root"], port=self.config["personal_port"], timeout=timeout,
        )
        self.worker = worker or ControlRoomClient(
            self.config["worker_root"], port=self.config["worker_port"], timeout=timeout,
        )
        self.registry = registry
        if self.registry is None:
            if (self.config["registry_root"], self.config["registry_port"]) == (
                    self.config["worker_root"], self.config["worker_port"]):
                self.registry = self.worker
            else:
                self.registry = ControlRoomClient(
                    self.config["registry_root"], port=self.config["registry_port"], timeout=timeout)
        self.registry_id = self.config["registry_id"]
        self.store = store or CoreSelectionStore(self.config["state_db"])
        self.installation = host_installation(self.config)
        self._execution = None
        self._contracts = None

    def _host(self, scope):
        if scope not in SCOPES:
            raise ControlRoomError(400, "Scope must be conversation, local, or worker.")
        return "worker" if scope == "worker" else "personal"

    def _source(self, scope):
        return self.worker if scope == "worker" else self.registry

    def _registry_label(self, scope):
        return "worker" if scope == "worker" else self.registry_id

    def personal_runtimes(self):
        return self.personal.request("GET", "/api/ide-runtimes", timeout=15).get("runtimes", [])

    def _execution_support(self, *, force=False):
        """Whether the execution host can resolve registry cores, cached briefly.

        A missing route is the pre-contract personal host: selecting is still
        allowed (the registry is readable), but starting a turn must refuse
        rather than pass an unresolvable id or fall back to a personal card.
        """
        now = time.time()
        if not force and self._execution is not None and now - self._execution[2] < _EXECUTION_TTL:
            return self._execution[0], self._execution[1]
        try:
            status = self.personal.registry_status()
        except ControlRoomError as error:
            reason = ("the host does not advertise /api/core-registry"
                      if error.status == 404 else str(error))
            support, message = False, reason
        except AttributeError:
            support, message = False, "this client has no core-registry contract"
        else:
            protocol = status.get("protocol") if isinstance(status, dict) else None
            ids = {str(item.get("id")) for item in (status.get("registries") or [])
                   if isinstance(item, dict)} if isinstance(status, dict) else set()
            if protocol != REGISTRY_PROTOCOL:
                support, message = False, f"the host reports protocol {protocol!r}"
            elif self.registry_id not in ids:
                support, message = False, f"registry '{self.registry_id}' is not trusted by the host"
            else:
                support, message = True, None
        self._execution = (support, message, now)
        return support, message

    def _host_contracts(self):
        """The execution host's capability advertisement, cached briefly.

        ``(payload, error)``: ``payload`` is None for a host that predates
        ``/api/version``, and ``error`` is set only when the advertisement could
        not be read at all. Reading it is one small GET, so a failure is cached
        with the same short lifetime as the execution probe instead of being
        retried for every card.
        """
        now = time.time()
        if self._contracts is not None and now - self._contracts[1] < _EXECUTION_TTL:
            return self._contracts[0]
        try:
            result = (self.personal.optional_version(), None)
        except ControlRoomError as error:
            result = (None, str(error))
        except AttributeError:
            result = (None, "this client cannot read the host's capability advertisement")
        self._contracts = (result, now)
        return result

    def _effort_support(self):
        """Whether the execution host can enforce a sealed reasoning effort."""
        payload, error = self._host_contracts()
        if advertises(payload, *EFFORT_CAPABILITY):
            return True, None
        if error:
            return False, (f"the personal Control Room host's capability advertisement could not be "
                           f"read ({error})")
        if payload is None:
            return False, ("the personal Control Room host predates /api/version, so it computes the "
                           "five-field execution digest")
        return False, "the personal Control Room host does not advertise effort.policy >= 1"

    def require_execution(self, scope):
        """Refuse a personal-scope turn the execution host cannot resolve."""
        if self._host(scope) == "worker":
            return
        support, message = self._execution_support()
        if not support:
            raise ControlRoomError(
                409,
                f"The personal Control Room host cannot execute a core from registry "
                f"'{self.registry_id}': {message}. No fallback was used. The host must "
                f"implement the {REGISTRY_PROTOCOL} execution contract "
                f"(docs/mercury/CORES.md).",
            )

    def _eligibility(self, scope, card, runtimes=None):
        """Whether *card* is selectable for *scope*, and why not when it is not.

        This is the single place the per-scope contract lives: ``_eligible`` is
        its boolean half, and the reason is the operator-facing half the
        dashboard shows for a registry card a scope cannot use, so a provider
        restriction (e.g. a ChatGPT-plan card) reads as itself instead of a bare
        "unavailable".
        """
        if card.get("archived"):
            return False, "card is archived"
        if card.get("effortRefusal"):
            return False, str(card["effortRefusal"])
        # An explicit effort is the sixth field of the execution digest, which a
        # host computes only if it advertises the capability. Refused here, the
        # operator reads the reason; allowed, the turn would fail on a digest the
        # host never could have reproduced.
        if scope != "worker" and card.get("effort") is not None:
            supported, why = self._effort_support()
            if not supported:
                return False, (f"sealed effort {card['effort']!r} requires a host that advertises "
                               f"effort.policy, and {why}")
        if scope == "conversation":
            provider = card.get("provider")
            if (provider == "configured" and card.get("cli") == "codex"
                    and card.get("runtimeId") == "codex"):
                payload, error = self._host_contracts()
                if not advertises(payload, "chat.codex"):
                    return False, error or "The personal host does not support Codex Native chat."
                if runtimes is None:
                    runtimes = self.personal_runtimes()
                if not any(r.get("id") == "codex" and r.get("available") for r in runtimes):
                    return False, "Codex is unavailable on the personal host."
                return True, None
            if provider != "openai-compatible":
                return False, f"provider {provider or 'unknown'} is not an OpenAI-compatible chat card"
            if not (card.get("endpoint") and card.get("model")):
                return False, "has no saved connection and model"
            return True, None
        if scope == "local":
            cli = card.get("cli")
            if not cli:
                return False, "has no CLI runtime"
            provider = card.get("provider")
            if provider not in ("configured", "openai-compatible"):
                return False, f"provider {provider or 'unknown'} is not available for the local core"
            if runtimes is not None:
                ids = {str(r.get("id")) for r in runtimes}
                if ids and str(cli) not in ids:
                    return False, f"runtime {cli} is not available on the personal host"
            return True, None
        if scope == "worker":
            if not (card.get("model") or card.get("runtimeId") or card.get("endpoint")):
                return False, "has no model, runtime or connection"
            return True, None
        return False, f"unsupported scope {scope}"

    def _eligible(self, scope, card, runtimes=None):
        return self._eligibility(scope, card, runtimes)[0]

    def cards(self, scope):
        self._host(scope)
        cards = self._source(scope).presets()
        runtimes = self.personal_runtimes() if scope == "local" else None
        registry = self._registry_label(scope)
        return [card_snapshot(dict(card), registry) for card in cards
                if self._eligible(scope, card, runtimes)]

    def find(self, scope, key, *, cards=None):
        self._host(scope)
        key = str(key or "").strip()
        if not key:
            raise ControlRoomError(400, "Enter a core card name or id.")
        cards = self.cards(scope) if cards is None else cards
        folded = key.casefold()
        # A dashboard id must never resolve to a similarly named replacement.
        exact = [c for c in cards if str(c.get("id", "")).casefold() == folded]
        if not exact and not re.fullmatch(r"[a-f0-9]{32}", folded):
            exact = [c for c in cards if folded == str(c.get("name", "")).casefold()]
            found = exact or [c for c in cards if folded in str(c.get("name", "")).casefold()]
        else:
            found = exact
        if len(found) == 1:
            return found[0]
        if not found:
            reason = self._refusal(scope, key)
            if reason:
                raise ControlRoomError(409, f"The {scope} core card '{key}' cannot be selected: "
                                            f"{reason}. Choose another with /core {scope} <name>.")
            raise ControlRoomError(400, f"Unknown {scope} core card: {key}. Use /cores or /core {scope} <name>.")
        names = ", ".join(str(c.get("name")) for c in found)
        raise ControlRoomError(400, f"Ambiguous {scope} core card '{key}': matches {names}. Use the full name or id.")

    def _refusal(self, scope, key):
        """Why an explicitly unselectable card may not be selected, or None.

        Only a card refused for its sealed effort is answered here, and only on
        the failure path: a selectable card costs no extra request, and every
        other exclusion keeps the established "unknown card" answer.
        """
        try:
            raw = self._source(scope).presets()
        except ControlRoomError:
            return None
        folded = str(key or "").strip().casefold()
        for card in raw:
            if not isinstance(card, dict) or card.get("effort") is None:
                continue
            if folded in (str(card.get("id", "")).casefold(), str(card.get("name", "")).casefold()):
                eligible, reason = self._eligibility(scope, card)
                return None if eligible else reason
        return None

    def select(self, scope, key):
        self._host(scope)
        card = self.find(scope, key)
        self.store.select(scope, card, self._host(scope), self._registry_label(scope), card)
        return card

    def selected_record(self, scope):
        self._host(scope)
        return self.store.get(scope)

    def resolve_selected(self, scope, *, key=None):
        """Resolve an explicit per-call key, or the stored explicit selection.

        No automatic router or fallback to another card: a missing, archived or
        ambiguous selection raises a clear error for the operator. The registry
        is authoritative, so a card edited since it was selected is not refused —
        its current definition is adopted and the stored selection re-recorded.
        A personal-scope turn additionally requires the execution host to accept
        the registry reference before it can start.
        """
        self._host(scope)
        if key:
            card = self.find(scope, key)
            self.require_execution(scope)
            return card
        record = self.store.get(scope)
        if record is None:
            raise ControlRoomError(
                400, f"No {scope} core selected. Use /cores to see available cards and /core {scope} <name>.")
        registry = self._registry_label(scope)
        if record.get("registry") not in (None, registry):
            raise ControlRoomError(
                400, f"The selected {scope} core '{record.get('core_name')}' belongs to registry "
                     f"'{record.get('registry')}', not the configured registry '{registry}'. "
                     f"Choose another with /core {scope} <name>.")
        match = next((c for c in self._source(scope).presets()
                      if str(c.get("id")) == record["core_id"]), None)
        if match is None or match.get("archived"):
            raise ControlRoomError(
                400, f"The selected {scope} core '{record.get('core_name')}' is no longer available in "
                     f"registry '{registry}'. Choose another with /core {scope} <name>.")
        runtimes = self.personal_runtimes() if scope == "local" else None
        eligible, reason = self._eligibility(scope, match, runtimes)
        if not eligible:
            raise ControlRoomError(409, f"The selected {scope} core '{match.get('name')}' "
                                        f"cannot run: {reason}. Choose another with /core {scope} <name>.")
        match = card_snapshot(match, registry)
        self.require_execution(scope)
        # The registry is authoritative: adopt its current definition and keep the
        # stored provenance in step, so a rename or a later registry edit neither
        # interrupts the next turn nor leaves a stale snapshot on the record.
        if record.get("core_name") != match.get("name") or record.get("digest") != match["digest"]:
            self.store.select(scope, match, self._host(scope), registry, match)
        return match

    def summary(self):
        out = {"scopes": {}, "registry_id": self.registry_id,
               "registry_available": True, "registry_error": None,
               "personal_available": True, "personal_error": None,
               "worker_available": True, "worker_error": None,
               "control_room": dict(self.installation)}
        registry_cards = []
        registry_error = None
        try:
            registry_cards = [dict(card) for card in self.registry.presets()]
        except ControlRoomError as error:
            registry_error = str(error)
            out["registry_available"] = False
            out["registry_error"] = registry_error
        if self.worker is self.registry:
            worker_cards, worker_error = registry_cards, registry_error
            out["worker_available"] = out["registry_available"]
            out["worker_error"] = registry_error
        else:
            worker_cards = []
            worker_error = None
            try:
                worker_cards = [dict(card) for card in self.worker.presets()]
            except ControlRoomError as error:
                worker_error = str(error)
                out["worker_available"] = False
                out["worker_error"] = worker_error
        runtimes = None
        try:
            runtimes = self.personal_runtimes()
        except ControlRoomError as error:
            out["personal_available"] = False
            out["personal_error"] = str(error)
        selections = self.store.all()
        labels = {"conversation": self.registry_id, "local": self.registry_id, "worker": "worker"}
        for scope in SCOPES:
            source_cards = worker_cards if scope == "worker" else registry_cards
            source_available = (not worker_error) if scope == "worker" else (not registry_error)
            eligible, excluded = [], []
            for card in source_cards:
                ok, reason = self._eligibility(scope, card, runtimes)
                if ok:
                    eligible.append(card_snapshot(dict(card), labels[scope]))
                else:
                    excluded.append({"id": card.get("id"), "name": card.get("name"),
                                     "reason": reason, "registry": labels[scope]})
            record = selections.get(scope)
            chosen = None
            valid = False
            if record:
                chosen = next((c for c in eligible if c.get("id") == record.get("core_id")), None)
                valid = chosen is not None and record.get("registry") in (None, labels[scope])
                if not valid:
                    chosen = {"id": record.get("core_id"), "name": record.get("core_name"),
                              "registry": record.get("registry"), "digest": record.get("digest")}
            out["scopes"][scope] = {
                "available": source_available,
                "execution_available": (scope == "worker") or out["personal_available"],
                "cards": [_card_view(c) for c in eligible],
                "excluded": excluded,
                "selected": {**_card_view(chosen), "id": chosen.get("id"), "name": chosen.get("name"),
                             "valid": valid} if chosen else None,
                "selected_id": record.get("core_id") if record else None,
            }
        return out


def format_cores(summary, max_chars=1900):
    lines = []
    registry_state = ("available" if summary.get("registry_available")
                      else f"unavailable ({summary.get('registry_error')})")
    personal_state = ("available" if summary.get("personal_available")
                      else f"unavailable ({summary.get('personal_error')})")
    worker_state = ("available" if summary.get("worker_available")
                    else f"unavailable ({summary.get('worker_error')})")
    lines.append(f"Core registry ({summary.get('registry_id')} · Control Room): {registry_state}")
    lines.append(f"Personal execution host: {personal_state}")
    installation = summary.get("control_room")
    if installation and installation.get("root"):
        lines.append("Control Room installation: "
                     + installation["host"] + ("" if installation.get("present")
                                               else " (missing — configure control_room_root)"))
    for scope in ("conversation", "local"):
        info = summary["scopes"][scope]
        selected = info.get("selected")
        if selected:
            mark = "" if selected.get("valid") else " (not currently available — reselect)"
            lines.append(f"{SCOPE_LABELS[scope]}: {selected.get('name')}{mark}")
        else:
            lines.append(f"{SCOPE_LABELS[scope]}: none selected")
        for card in info.get("cards", []):
            prefix = "* " if selected and selected["valid"] and card.get("id") == selected.get("id") else "  - "
            lines.append(prefix + card_line(card))
        for card in info.get("excluded", []):
            lines.append(f"  - {card.get('name')} — not offered here: {card.get('reason')}")
        if not info.get("cards") and not info.get("excluded"):
            lines.append("  (no eligible cards in the registry)")
    lines.append(f"Worker Control Room: {worker_state}")
    winfo = summary["scopes"]["worker"]
    selected = winfo.get("selected")
    lines.append(f"{SCOPE_LABELS['worker']}: " + (
        f"{selected.get('name')}" + ("" if selected.get("valid") else " (not currently available — reselect)")
        if selected else "none selected"))
    for card in winfo.get("cards", []):
        prefix = "* " if selected and selected["valid"] and card.get("id") == selected.get("id") else "  - "
        lines.append(prefix + card_line(card))
    if not winfo.get("cards"):
        lines.append("  (worker cards unavailable or none configured)")
    lines.append("Selections are explicit only: /core conversation|local|worker <name-or-id>. No automatic routing.")
    text = "\n".join(lines)
    if len(text) > max_chars:
        text = text[:max_chars - 20].rstrip() + "\n… (truncated)"
    return text
