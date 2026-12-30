"""Small client for an existing Control Room host (no new server endpoints).

This talks only to the established loopback HTTP routes. Authentication uses the
existing browser-pairing HMAC contract by reading that host's private pairing
database read-only; credentials are never stored in this repository.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from uuid import uuid4

from . import chat_activity, chat_attachments

PAIRING_APP_ID = 0x43525031
# The immutable per-turn view of a card the personal host resolves against. A
# worker card carries none: the worker host resolves its own registry, and the
# execution contract exists only for the personal host.
SNAPSHOT_FIELDS = ("id", "name", "endpoint", "model", "cli", "internet", "provider", "runtimeId",
                   "effort")

# The host's build handshake admits an unstamped write only for a non-browser external
# client that presents this marker and no ``Sec-Fetch-*`` header. A browser cannot suppress
# those headers, so a stale tab must reload instead; this client presents the marker on
# every write and never sends a ``Sec-Fetch-*`` header.
CLIENT_HEADER = "X-Control-Room-Client"
CLIENT_MARKER = "control-room-external-client"
WRITE_METHODS = frozenset({"POST", "PUT", "DELETE"})

# The capabilities this consumer requires, read as dotted paths into the ``/api/version``
# payload. ``capabilityVersion`` names the shape of the whole capability object and must
# match exactly; the feature capabilities are versions a newer host may raise. A missing,
# unknown or older value is a refusal — never a substituted default.
REQUIRED_CAPABILITY_VERSION = 1
REQUIRED_CAPABILITIES = (
    ("storage.summary", 1),
    ("effort.policy", 1),
    ("activation.version", 1),
)

# Stable error classification: what a caller branches on instead of parsing a message.
KIND_INCOMPATIBLE = "incompatible"  # the host's build/capabilities cannot serve this client
KIND_DRAINING = "draining"          # the host is finishing work for an update
KIND_UNAVAILABLE = "unavailable"    # the host did not answer at all
KIND_TIMEOUT = "timeout"            # the host (or the provider behind it) answered too late
KIND_REFUSED = "refused"            # the host answered and refused this request


def turn_core_fields(core):
    """The registry-execution fields a personal-scope turn body carries.

    The host resolves ``coreRegistry``/``coreDigest`` once and freezes
    ``coreSnapshot`` for the turn, so a rename or a later registry edit cannot
    change a running turn's execution. Empty for a worker card or no card.
    """
    if not core or core.get("registry") in (None, "worker"):
        return {}
    return {
        "coreRegistry": core.get("registry"),
        "coreDigest": core.get("digest"),
        "coreSnapshot": {field: core.get(field) for field in SNAPSHOT_FIELDS},
    }


class ControlRoomError(RuntimeError):
    """A Control Room call failed.

    ``status`` keeps its original meaning (the HTTP status, or the synthetic 503/504 the
    transport path uses). ``kind`` is the stable classification a caller branches on, so it
    never has to read a message to tell an incompatible build from a drain, an outage, a
    timeout or a plain refusal.
    """

    def __init__(self, status: int, message: str, *, kind: str | None = None):
        super().__init__(message)
        self.status = status
        self.kind = kind or _default_kind(status)


def _default_kind(status: int) -> str:
    """The classification of an error built directly from a status.

    A 409 is only the incompatible-build case when its body carries the handshake's own
    fields, so a bare 409 (a core digest mismatch, say) stays a plain refusal.
    """
    if status == 503:
        return KIND_UNAVAILABLE
    if status == 504:
        return KIND_TIMEOUT
    return KIND_REFUSED


def _capability(payload, dotted: str):
    """The value at a dotted path in the version payload, or None when absent."""
    node = payload
    for part in dotted.split("."):
        if not isinstance(node, dict):
            return None
        node = node.get(part)
    return node


def _capability_shortfall(payload):
    """The first required capability ``payload`` does not advertise, or None.

    Returns ``(dotted path, minimum, advertised)`` where ``advertised`` is None for a
    missing or non-numeric field.
    """
    version = _capability(payload, "capabilityVersion")
    if isinstance(version, bool) or version != REQUIRED_CAPABILITY_VERSION:
        return "capabilityVersion", REQUIRED_CAPABILITY_VERSION, version
    for dotted, minimum in REQUIRED_CAPABILITIES:
        value = _capability(payload, dotted)
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            return dotted, minimum, value
    return None


def advertises(payload, dotted: str, minimum: int = 1) -> bool:
    """Whether a version payload advertises one capability at ``minimum`` or later.

    ``payload`` is the ``/api/version`` body, read exactly as
    :meth:`ControlRoomClient.version` reads it: the capability object is its
    ``capabilities`` member, whose own version must match and whose ``dotted``
    value must be a number at least ``minimum``. A host that predates
    ``/api/version`` (``payload`` is None) advertises nothing, so a capability it
    never named is never assumed.
    """
    capabilities = payload.get("capabilities") if isinstance(payload, dict) else None
    if not isinstance(capabilities, dict):
        return False
    version = _capability(capabilities, "capabilityVersion")
    if isinstance(version, bool) or version != REQUIRED_CAPABILITY_VERSION:
        return False
    value = _capability(capabilities, dotted)
    return not isinstance(value, bool) and isinstance(value, int) and value >= minimum


def _classify(status: int, result) -> tuple[str, str]:
    """The ``(kind, actionable message)`` for a non-2xx response.

    The host's own error text is passed through for a plain refusal (it is the operator's
    actionable explanation), but no credential or raw internal ever reaches a message.
    """
    payload = result if isinstance(result, dict) else {}
    server = payload.get("error") if isinstance(payload.get("error"), str) else None
    if status == 409 and "clientBuild" in payload:
        return KIND_INCOMPATIBLE, (
            f"Control Room build {payload.get('build') or 'unknown'} refused this write as "
            f"incompatible with this client (which stamped {payload.get('clientBuild') or 'no build'}). "
            "Reload Control Room, or restart it if its build changed, then retry.")
    if status == 503 and payload.get("draining") is True:
        return KIND_DRAINING, server or (
            "Control Room is draining for an update and is not accepting writes; retry shortly.")
    if status == 503:
        return KIND_UNAVAILABLE, server or (
            "Control Room is unavailable; confirm it is running, then retry.")
    if status == 504:
        return KIND_TIMEOUT, server or "Control Room did not answer in time; retry when it is free."
    return KIND_REFUSED, server or f"Control Room refused the request (HTTP {status})."


def _pairing(data_root: Path):
    path = Path(data_root) / "browser-pairing.sqlite3"
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
    try:
        if db.execute("PRAGMA application_id").fetchone()[0] != PAIRING_APP_ID:
            raise ControlRoomError(503, "The Control Room pairing file has an unexpected format.")
        row = db.execute("SELECT key, port FROM pairing WHERE id=1").fetchone()
    finally:
        db.close()
    if not row or not isinstance(row[0], bytes) or len(row[0]) != 32:
        raise ControlRoomError(503, "The Control Room pairing state is unavailable.")
    key, port = row
    host = "127.0.0.1" if port == 80 else f"127.0.0.1:{port}"
    session = hmac.digest(key, f"browser-session:{host}:".encode("ascii"), "sha256").hex()
    return host, port, f"control_room_session_{port}", session


class ControlRoomClient:
    def __init__(self, data_root: str | Path, *, port: int | None = None, timeout: int = 420):
        self.data_root = Path(data_root).expanduser()
        self._requested_port = port
        self.timeout = timeout

    def _connection(self):
        host, port, cookie_name, session = _pairing(self.data_root)
        if self._requested_port is not None and self._requested_port != port:
            raise ControlRoomError(503, "The configured Control Room port does not match its pairing state.")
        return host, port, cookie_name, session

    def request(self, method: str, path: str, body: dict | None = None, *, timeout: int | None = None):
        host, port, cookie_name, session = self._connection()
        wait = self.timeout if timeout is None else timeout
        conn = HTTPConnection("127.0.0.1", port, timeout=wait)
        try:
            headers = {
                "Host": host,
                "Cookie": f"{cookie_name}={session}",
                "Accept": "application/json",
            }
            # A write is admitted by the host's build handshake only when it carries the
            # external-client marker (this client cannot learn the running build, and a browser
            # cannot suppress the ``Sec-Fetch-*`` headers the handshake also checks). Reads need
            # no marker and are sent exactly as before.
            if method.upper() in WRITE_METHODS:
                headers[CLIENT_HEADER] = CLIENT_MARKER
            payload = None
            if body is not None:
                headers["Content-Type"] = "application/json"
                payload = chat_attachments.encode_body(body)
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            raw = response.read()
            status = response.status
            try:
                result = json.loads(raw.decode("utf-8")) if raw else {}
            except (ValueError, UnicodeError):
                result = {"error": "The Control Room returned an unreadable response."}
            if status not in (200, 201):
                kind, message = _classify(status, result)
                raise ControlRoomError(status, message, kind=kind)
            return result
        except TimeoutError:
            # Distinct from an unreachable host: the host (or the provider behind it) did not answer
            # in time. Callers must be able to tell a timeout from a genuine outage.
            raise ControlRoomError(
                504, f"Control Room did not answer within {wait}s; retry when the host is free.",
                kind=KIND_TIMEOUT) from None
        except (OSError, HTTPException):
            raise ControlRoomError(
                503, "Control Room is unavailable; confirm the loopback host is running, then retry.",
                kind=KIND_UNAVAILABLE) from None
        finally:
            conn.close()

    # -- Established public routes ------------------------------------------------
    def optional_version(self, timeout: int = 5):
        """The host's capability advertisement, or None when it predates the route.

        A build without ``/api/version`` answers 404, and that absence is the only
        statement such a host makes about its contract: it is reported as None so
        a caller can negotiate against the route's own version field instead.
        Every other failure still raises, so an outage is never read as a legacy
        host and a legacy host is never read as an outage.
        """
        try:
            return self.request("GET", "/api/version", timeout=timeout)
        except ControlRoomError as error:
            if error.status != 404:
                raise
            return None

    def version(self):
        """The host's advertised build and capabilities (``GET /api/version``).

        The host names the build it is running and the wire capabilities a consumer may rely
        on. A missing, unknown or older capability is refused here — naming the capability and
        the advertised build — so a caller can never fall back to a default the host never
        promised.
        """
        payload = self.request("GET", "/api/version")
        advertised = payload if isinstance(payload, dict) else {}
        shortfall = _capability_shortfall(advertised.get("capabilities"))
        if shortfall is None:
            return payload
        capability, minimum, value = shortfall
        requirement = (f"capabilityVersion {minimum}" if capability == "capabilityVersion"
                       else f"{capability} >= {minimum}")
        shown = "not advertised" if value is None else f"advertised {value!r}"
        raise ControlRoomError(
            409,
            f"Control Room build {advertised.get('build') or 'unknown'} "
            f"(version {advertised.get('version') or 'unknown'}) cannot serve this client: it does not "
            f"advertise {requirement} ({shown}). Update Control Room; Mercury will not substitute a "
            "default capability.",
            kind=KIND_INCOMPATIBLE)

    def activation(self):
        """The host's activation state (``GET /api/activation``): whether it is draining."""
        return self.request("GET", "/api/activation")

    def personal_ai(self, timeout: int | None = None):
        """The personal mind, or None when the host has none.

        ``timeout`` is the caller's own bound; the default leaves the client's turn-length timeout
        in place, so a chat turn that resolves the mind keeps the behaviour it had. A caller that
        polls (a watcher) passes a short bound of its own so nothing blocks on a stalled host.
        """
        return self.request("GET", "/api/personal-ai", timeout=timeout).get("mind")

    def presets(self):
        return self.request("GET", "/api/core-presets").get("presets", [])

    def registry_status(self):
        """The execution host's core-registry contract, or raise when it predates it.

        ``GET /api/core-registry`` advertises the trusted registry ids this host
        will resolve a turn's ``coreRegistry`` against. A host without the route
        answers 404; callers must treat that as "cannot execute registry cores",
        never as permission to fall back to a local card.
        """
        return self.request("GET", "/api/core-registry", timeout=5)

    def preset(self, preset_id: str):
        return self.request("GET", f"/api/core-presets/{preset_id}")

    def simple_chat(self, mind_id: str, preset_id: str, question: str, *,
                    conversation_id: str | None = None, files: list | None = None,
                    remember: bool = True, new_conversation: bool = False,
                    conversation_uid: str | None = None, core: dict | None = None):
        body = {
            "presetId": preset_id,
            "question": question,
            "remember": bool(remember),
            "requestId": chat_activity.request_id.get() or str(uuid4()),
        }
        body.update(turn_core_fields(core))
        if new_conversation:
            body["conversationId"] = None
        elif conversation_uid:
            body["conversationId"] = conversation_uid
            body["conversationUid"] = conversation_uid
        elif conversation_id:
            body["conversationId"] = conversation_id
        if files:
            body["files"] = files
            try:
                body["files"] = chat_attachments.fit_files(body, codex=(core or {}).get("cli") == "codex")
            except chat_attachments.AttachmentError as exc:
                raise ControlRoomError(413, str(exc)) from exc
        return self.request("POST", f"/api/mycelia/{mind_id}/simple-chat", body)

    def simple_chat_thread(self, mind_id: str, preset_id: str, conversation_id: str):
        path = f"/api/mycelia/{mind_id}/simple-chat/{preset_id}?conversationId={conversation_id}"
        return self.request("GET", path)

    def conversation(self, mind_id: str, conversation_id: str, timeout: int = 30):
        return self.request("GET", f"/api/mycelia/{mind_id}/conversations/{conversation_id}",
                            timeout=timeout)

    def turn(self, mind_id: str, conversation_id: str, turn_id: str, timeout: int = 30):
        """One turn of a conversation, or None when the host has no record of it yet.

        The turn row is the host's own record of the exchange: its state, and the
        whole final answer the runtime captured before any presentation.
        """
        for turn in self.conversation(mind_id, conversation_id, timeout=timeout).get("turns") or []:
            if isinstance(turn, dict) and turn.get("id") == turn_id:
                return turn
        return None

    def lifecycle_events(self, mind_id: str, *, conversation=None, turn=None, after=None,
                         since=None, limit=None, order=None, timeout: int = 30):
        """One page of Control Room's lifecycle event log (GET only; the host owns recording).

        ``after`` is the exclusive sequence cursor, ``since`` an ISO lower bound and ``order``
        ``asc`` (the only order a cursor read uses here). Only the parameters the caller actually
        set are sent, so the host's own defaults stay the defaults.
        """
        params = {name: value for name, value in (
            ("conversation", conversation), ("turn", turn), ("after", after), ("since", since),
            ("limit", limit), ("order", order)) if value is not None}
        path = f"/api/mycelia/{mind_id}/lifecycle-events"
        if params:
            path += "?" + urlencode(params)
        return self.request("GET", path, timeout=timeout)

    def native_events(self, mind_id: str, session_id: str, after: int = 0, timeout: int = 30):
        """One page of a live native turn's own event log (GET only; the host owns recording).

        ``after`` is the exclusive cursor. Only a turn whose session is still live answers this;
        a session that no longer holds the turn refuses the read, and the caller must treat that
        as "no events" — never as evidence about the turn itself.
        """
        return self.request(
            "GET", f"/api/mycelia/{mind_id}/native/{session_id}/events?after={int(after)}",
            timeout=timeout)

    def native_decide(self, mind_id: str, session_id: str, request_id: str, decision: str, *,
                      approval: str | None = None, timeout: int = 30):
        """Answer one pending native approval request on the live turn that raised it.

        ``decision`` is ``approve`` or ``decline``; the host refuses a request that is no longer
        pending rather than answering it twice. ``approval`` names who answered: omit it for the
        operator's own authenticated decision — the host's ``"operator"`` default, which a host
        that predates the field still accepts, so an existing client is unchanged — or pass
        ``"auto"`` for a host-side auto-approval acting on its own. The host refuses ``"auto"``
        for any request it did not mark auto-approvable.
        """
        body = {"requestId": str(request_id), "decision": str(decision)}
        if approval is not None:
            body["approval"] = str(approval)
        return self.request(
            "POST", f"/api/mycelia/{mind_id}/native/{session_id}/decide", body, timeout=timeout)

    def worker_memory(self, mind_id: str, query: str = "", *, limit: int = 6):
        """Read the worker's memories, capped to ``limit``.

        The host ignores the bound and returns its own page, so Mercury caps the
        list here: a caller's limit is honoured whatever the host does.
        """
        from urllib.parse import quote
        result = self.request(
            "GET",
            f"/api/mycelia/{mind_id}/memories?q={quote(query)}",
            timeout=60,
        )
        if isinstance(result, dict) and isinstance(result.get("memories"), list):
            result = dict(result, memories=result["memories"][:max(0, int(limit))])
        return result

    def worker_memories_route(self, mind_id: str, query: str = ""):
        return f"/api/mycelia/{mind_id}/memories?q={query}"

    def recent_worker_turns(self, mind_id):
        """Locate recent native turns, including new work in old IDE conversations.

        The conversation listing sorts by chat creation, and lifecycle events
        omit ordinary completions. Read only identifiers from the local index.
        The host's conversation API remains authoritative for all turn facts.
        """
        path = self.data_root / f"chat-{mind_id}.sqlite3"
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
        try:
            return db.execute("""
                SELECT t.chat, t.id FROM turns t JOIN chat_kinds k ON k.id=t.chat
                WHERE k.kind='native' AND t.continued_into IS NULL
                ORDER BY t.rowid DESC LIMIT 6
            """).fetchall()
        finally:
            db.close()

    def active_tasks(self, mind_id: str, *, timeout: int = 15):
        """The mind's live activity feed (``GET /api/mycelia/<id>/active-tasks``).

        Control Room merges the mind's live runtime sessions with its durable
        non-terminal turns, so this is what the mind is working on *right now*
        whatever surface started it — an IDE turn, the workbench, a dispatched
        worker task, or a chat. It is a read of the host's own state: it starts,
        resumes, steers and restarts nothing. The host supplies the origin and
        the task's ``states``; Mercury renders them as they come.
        """
        return self.request("GET", f"/api/mycelia/{mind_id}/active-tasks", timeout=timeout)
