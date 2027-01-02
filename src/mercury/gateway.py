"""Mercury Discord/chat and explicit local-task entry points.

When MERCURY_CHAT_ENABLED=1, Discord turns are routed here before Hermes'
native session, prompt, memory, persona and compression machinery. Ordinary
chat uses Control Room simple-chat; an explicit validated local task uses the
personal Control Room task registry. The gateway only selects tasks and delivers replies.
"""
from __future__ import annotations

import asyncio
import base64
import copy
import json
import logging
import os
from pathlib import Path

from . import activity, chat_activity, task_focus, terminal_outcome
from .control_room import ControlRoomClient, ControlRoomError
from .cores import CoreDirectory, format_cores, load_core_config
from .history import ArchiveError
from .notify import (RESTART_NOTICE_ONLINE, bind_dispatch_origins, claim_notify_requests,
                     notifier_for, origin_from_source, publish_activity, send_lifecycle_notice)
from .platform import Platform
from .proxy import DISPATCHES, dispatch_status_text
from .skills import SkillError, SkillLibrary

logger = logging.getLogger(__name__)
HOME = Path.home()
DEFAULT_CONFIG = HOME / ".local/share/mercury/config.json"
# The personal Control Room's own dashboard, where core selections are edited.
# /settings (and its /options alias) replies with exactly this link.
MERCURY_DASHBOARD_URL = f"http://127.0.0.1:{load_core_config()['personal_port']}"
MERCURY_DASHBOARD_REPLY = f"Mercury dashboard: {MERCURY_DASHBOARD_URL}"


def _config():
    data = {}
    try:
        data = json.loads(Path(os.environ.get("MERCURY_CONFIG", DEFAULT_CONFIG)).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        pass
    return {
        "personal_root": os.environ.get("MERCURY_PERSONAL_ROOT") or data.get("personal_root")
        or str(HOME / ".local/share/mercury/mycelium"),
        "personal_port": int(os.environ.get("MERCURY_PERSONAL_PORT") or data.get("personal_port") or 8877),
        "worker_root": os.environ.get("MERCURY_WORKER_ROOT") or data.get("worker_root")
        or str(HOME / ".local/share/control-room/personal"),
        "worker_port": int(os.environ.get("MERCURY_WORKER_PORT") or data.get("worker_port") or 8765),
        "state_db": os.environ.get("MERCURY_STATE_DB") or data.get("state_db")
        or str(HOME / ".local/share/mercury/mercury.sqlite3"),
    }


def _thread_key(source):
    platform = getattr(getattr(source, "platform", None), "value", None) or str(getattr(source, "platform", ""))
    return "|".join(str(value or "") for value in (
        platform, getattr(source, "chat_id", ""), getattr(source, "thread_id", ""),
        getattr(source, "user_id", ""),
    ))


def _source_for_thread_key(thread_key):
    """Rebuild a conversation's source from its ``_thread_key`` (the inverse of ``_thread_key``).

    The durable queue stores a conversation as its key alone; replaying a row after a restart needs
    the source again. Same shape ``MercuryNotifier._origin_source`` reconstructs, so the answer goes
    back to the bot and conversation that queued the message and to no other.
    """
    from .platform import Platform
    from .source import SessionSource
    platform, chat_id, thread_id, user_id = (list(str(thread_key or "").split("|")) + [""] * 4)[:4]
    return SessionSource(
        platform=Platform(platform or "discord"),
        chat_id=chat_id or "",
        thread_id=thread_id or None,
        user_id=user_id or None,
    )


class QueuedInput:
    """One durable queue row rebuilt as an inbound event for the shared dispatcher.

    A queued message is dispatched by the same dispatcher a live one is — the dispatcher decides
    where to deliver the input — so it needs the event shape the
    dispatcher reads: the text, the durable identity of the row it came from, and the attachments
    already parsed and stored by the row (``files_json``), not file paths. ``_mercury_queue_id``
    carries that identity so the dispatcher records no second in-flight row for it and the row is
    settled once, by whoever claimed it.
    """
    def __init__(self, text, files, message_id, queue_id):
        self.text = str(text or "")
        self.message_id = message_id
        self._mercury_queue_id = queue_id
        self._mercury_files = list(files or [])
        self.media_urls: list = []
        self.media_types: list = []
        self.media_filenames: list = []


def _parse_command(text):
    stripped = str(text or "").lstrip()
    if not stripped.startswith("/"):
        return None, ""
    head, _, rest = stripped[1:].partition(" ")
    return head.strip().lower(), rest.strip()


def _task_service(runner):
    service = getattr(runner, "_mercury_task_service", None)
    if service is None:
        from .local_tasks import MercuryTaskService
        service = MercuryTaskService()
        runner._mercury_task_service = service
    return service


def _review_service(runner):
    service = getattr(runner, "_mercury_review_service", None)
    if service is None:
        from .review import ReviewService
        service = ReviewService()
        runner._mercury_review_service = service
    return service


async def _notify_turn_claim(runner, reply, text, thread_key, source, result):
    """Bind this turn's completion-notification requests and dispatched origins to the conversation
    that asked.

    Both were recorded by the proxy process while the model ran the turn; the host adds the origin
    here, delivers immediately for a dispatch that ended in the meantime, and leaves the wait to the
    notifier's inference-free sweeps. Never a turn, never a queued message.
    """
    try:
        conversation_uid, conversation_id = "", ""
        if isinstance(result, dict):
            conversation_uid = str(result.get("conversationUid") or result.get("conversationId") or "")
            conversation_id = str(result.get("conversationId") or "")
        origin = origin_from_source(source)
        bound = bind_dispatch_origins(thread_key, origin, question=text,
                                      conversation_id=conversation_id)
        # The acceptance receipt is posted off its own claim, independently of the completion-
        # notification registration below: a refused or lost registration must never make an
        # already-started dispatch look as if it was never accepted.
        await notifier_for(runner).deliver_receipts(runner, bound)
        await notifier_for(runner).bind_requests(
            runner, question=text, thread_key=thread_key, origin=origin,
            conversation_uid=conversation_uid,
            requests=claim_notify_requests(text, conversation_id))
    except Exception:
        logger.exception("Mercury completion-notification binding failed after chat turn")
    return reply


def spawn_mercury_notifier(runner):
    """Start the host's completion-notification sweep (Mercury chat gateways only, zero inference)."""
    notifier = notifier_for(runner)
    runner._spawn_supervised(lambda: notifier.watch(runner), "mercury_notify_watcher")
    runner._spawn_supervised(lambda: _replay_queued_input(runner), "mercury_queue_replay")
    # The restart notice is spawned last so the ingress-recovery replay path has started before it
    # runs; its own claim and bounded READY wait keep it exactly once per startup.
    runner._spawn_supervised(lambda: announce_online_when_ready(runner), "mercury_online_notice")


QUEUE_REPLAY_STARTUP_DELAY = 5.0
QUEUE_REPLAY_RETRY_DELAY = 15.0
QUEUE_REPLAY_ATTEMPTS = 20


def persist_busy_input(runner, event):
    """Record a busy follow-up in Mercury's durable queue before it waits in memory.

    The in-memory FIFO (the adapter's pending slot and the runner's overflow) orders the turns the
    RUNNING process will take; this row is what makes the busy ack's "Queued for the next turn" true
    across a restart. The event keeps the row id, claims it before its turn and settles it when that
    turn ends, so a restart that replays the row cannot run the same message twice.
    """
    try:
        source = event.source
        row_id = _task_service(runner).store.enqueue(
            _thread_key(source), str(event.text or ""), _attachment_entries(event),
            event.message_id, getattr(source, "user_id", None))
    except Exception:
        # Durability is best-effort at this boundary: the message still waits in memory, and a store
        # failure must never swallow it.
        logger.exception("Mercury could not record a busy follow-up in its durable queue")
        return None
    event._mercury_queue_id = row_id
    return row_id


async def _drain_queue_when_idle(runner, service, event, source):
    """Run what the durable queue still holds once nothing in memory is left to run it.

    The in-memory FIFO (the adapter's pending slot and the runner's overflow) owns arrival order
    for this process, so the durable queue is drained only after it empties — a row left behind (a
    follow-up the depth cap dropped, or one recorded before a restart) then runs in its own order
    instead of jumping ahead of a turn already waiting.

    A local task owns the conversation until it ends: ``_local_task_command`` queues an ordinary
    message and promises it runs when the task finishes, and ``_finalize`` drains the queue then.
    Draining here would answer it immediately, behind that promise.
    """
    if service.store.active_task(_thread_key(source)) is not None:
        return
    resolve = getattr(runner, "_delivery_adapter_for", None)
    overflow = getattr(runner, "_overflow_queue", None)
    if resolve is None or overflow is None:
        return  # a host without the gateway queueing machinery: nothing here owns the order
    adapter = resolve(source)
    session_key_of = getattr(adapter, "_event_session_key", None)
    if session_key_of is None:
        return
    session_key = session_key_of(event)
    if overflow(session_key):
        return
    if session_key in getattr(adapter, "_pending_messages", {}):
        return
    await service.recover_queued(runner, source, _thread_key(source))


async def _replay_queued_input(runner):
    """Run what the durable queue kept for conversations this restart found no live event for.

    Without this a row left by a crash would wait for the conversation's next user message; drained
    as soon as the transport is connected, a restart delivers the promised next turn by itself.
    A conversation whose accepted local task outlived the restart is resumed BY IDENTITY
    (:meth:`MercuryTaskService.recover`) — the task owns the conversation and drains its own queue
    when it ends — and one with only queued chat rows runs them through the one dispatcher.
    """
    await asyncio.sleep(QUEUE_REPLAY_STARTUP_DELAY)  # let late startup steps record their rows first
    service = _task_service(runner)
    for _ in range(QUEUE_REPLAY_ATTEMPTS):
        unresolved = False
        for row in getattr(service.store, "subscriptions", lambda: [])():
            source = _source_for_thread_key(row["thread_key"])
            if runner._delivery_adapter_for(source) is None:
                unresolved = True
            elif row["state"] == "HOST_NOTIFY":
                service.ensure_watcher(runner, source, row["task_id"])
            elif await service._send(runner, source, "Task submission was interrupted. Check /tasks before retrying."):
                service.store.update(row["task_id"], state="CHAT", final_status="interrupted")
        thread_keys = set(service.store.queued_thread_keys())
        thread_keys.update(task["thread_key"] for task in service.store.list_active())
        for thread_key in sorted(thread_keys):
            source = _source_for_thread_key(thread_key)
            if runner._delivery_adapter_for(source) is None:
                unresolved = True  # transport not connected yet, so nothing can be delivered
                continue
            if service.store.active_task(thread_key) is not None:
                await service.recover(runner, source, thread_key)  # resume the accepted turn by identity
                continue
            await service.recover_queued(runner, source, thread_key)
        if not unresolved:
            return
        await asyncio.sleep(QUEUE_REPLAY_RETRY_DELAY)


ONLINE_NOTICE_READY_TIMEOUT = 60.0


async def announce_online_when_ready(runner):
    """Post the online notice once per startup, after Discord is READY and replay has started.

    The claim is taken BEFORE any wait: a failed or slow READY spends this process's only notice,
    so neither a supervised respawn nor a duplicate spawn can post a second one. The READY wait is
    bounded — a gateway that never comes up stays silent instead of holding a loop slot open.
    """
    if getattr(runner, "_mercury_online_noticed", False):
        return
    runner._mercury_online_noticed = True
    adapter = runner.adapter_for_platform(Platform.DISCORD)
    if adapter is None:
        logger.warning("Mercury online notice skipped: this host has no Discord adapter")
        return
    ready_event = getattr(adapter, "_ready", None)
    if ready_event is not None and not ready_event.is_set():
        try:
            await asyncio.wait_for(ready_event.wait(), ONLINE_NOTICE_READY_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning("Mercury online notice skipped: Discord was not READY within %.0fs",
                           ONLINE_NOTICE_READY_TIMEOUT)
            return
    if not getattr(runner, "_running", True):
        return  # the gateway stopped while waiting; the next startup owes its own notice
    await send_lifecycle_notice(runner, RESTART_NOTICE_ONLINE)


def _recover_review_job(runner):
    """Resume a review job whose worker died with the host (its thread does not survive)."""
    try:
        _review_service(runner).recover()
    except Exception:
        logger.exception("Mercury historical review recovery failed")


def _review_turn_notice(runner, text, thread_key, source):
    """Claim this turn's review request and start its background job.

    The review itself never runs inside the turn: the request is acknowledged in the log and the
    archive is drained off-thread, so the chat turn returns immediately. A started job is routine
    and stays out of the channel; only a request that could not be started at all is reported,
    because that one genuinely needs the operator.
    """
    try:
        from .review import FULL_ARCHIVE  # the operator's chat request authorizes the whole archive
        review = _review_service(runner)
        pending = review.pending_request(text)
        if pending is not None:
            try:
                job = review.start_requested_job(pending, thread_key=thread_key,
                                                 origin_chat_id=str(getattr(source, "chat_id", "") or ""),
                                                 limit=FULL_ARCHIVE)
            except (ArchiveError, OSError, RuntimeError, ValueError) as error:
                review.store.consume_request(pending["id"], thread_key)
                logger.warning("Mercury could not start the historical review: %s", error)
                return f"*(I couldn't start the historical review: {error})*"
            logger.info("Mercury historical review started: %s", job.get("ack") or job.get("id"))
        notice = review.pending_notice()
        if notice:
            logger.info("Mercury historical review notice: %s", notice)
    except Exception:
        logger.exception("Mercury historical review request handling failed after chat turn")
    return ""


def _attachment_entries(event):
    stored = getattr(event, "_mercury_files", None)
    if stored is not None:
        return list(stored)  # a rebuilt queue row carries parsed entries, not file paths
    entries = []
    urls = list(getattr(event, "media_urls", []) or [])
    types = list(getattr(event, "media_types", []) or [])
    names = list(getattr(event, "media_filenames", []) or [])
    for index, raw_path in enumerate(urls):
        path = Path(raw_path)
        if not path.is_file():
            continue
        name = names[index] if index < len(names) and names[index] else path.name
        mime = types[index] if index < len(types) and types[index] else "application/octet-stream"
        try:
            data = path.read_bytes()
        except OSError:
            continue
        if len(data) > 3 * 1024 * 1024:
            continue
        encoded = base64.b64encode(data).decode("ascii")
        if mime.startswith("image/"):
            entries.append({"name": name, "mime": mime, "data": encoded})
        elif mime.startswith("text/") or path.suffix.lower() in {".txt", ".md", ".py", ".json", ".csv", ".rs", ".cs", ".js", ".ts", ".yaml", ".yml"}:
            try:
                entries.append({"name": name, "mime": mime, "text": data.decode("utf-8")})
            except UnicodeDecodeError:
                entries.append({"name": name, "mime": mime, "data": encoded})
        else:
            entries.append({"name": name, "mime": mime, "data": encoded})
    return entries


def _core_command(args):
    """List/discover cores or make one explicit per-role selection."""
    directory = CoreDirectory(config=_config())
    raw = str(args or "").strip()
    if not raw:
        return format_cores(directory.summary())
    if raw.lower().startswith("set "):
        raw = raw[4:].strip()
    parts = raw.split(None, 1)
    aliases = {"chat": "conversation", "conversation": "conversation",
               "local": "local", "agentic": "local", "worker": "worker"}
    scope = aliases.get(parts[0].lower())
    if scope is None:
        return "Usage: /core conversation|local|worker <name-or-id> (or /cores to list).\n\n" + format_cores(directory.summary())
    if len(parts) < 2 or not parts[1].strip():
        return f"Choose a card: /core {scope} <name-or-id>.\n\n" + format_cores(directory.summary())
    try:
        card = directory.select(scope, parts[1].strip())
    except (ControlRoomError, OSError, ValueError) as error:
        return f"Core selection failed: {error}"
    if scope == "conversation":
        return (f"Conversation core set to {card.get('name')} [{str(card.get('id'))[:8]}]. "
                "The personal mind and personal Mycelium are unchanged; this thread uses this card's "
                "conversation mapping, while other card conversations remain in the same personal Mycelium.")
    if scope == "local":
        return (f"Local agentic core set to {card.get('name')} [{str(card.get('id'))[:8]}], "
                f"runtime {card.get('runtimeId') or card.get('cli')}. Personal mind and Mycelium are unchanged; "
                "an active local task keeps its own core, future local tasks use this card.")
    return (f"Worker core set to {card.get('name')} [{str(card.get('id'))[:8]}]. The worker project "
            "Mycelium and mind are unchanged; future delegations use this card and existing dispatches keep theirs.")


def _skills_command(args):
    library = SkillLibrary()
    listing = library.list(str(args or "").strip())
    if not listing.get("count"):
        return "No active skills matched. (Archived/curator-backup skills are excluded from discovery.)"
    lines = [f"{listing['count']} active skills:"]
    for item in listing["skills"]:
        desc = (item.get("description") or "").replace("\n", " ")[:140]
        lines.append(f"- {item['path']}/{item['name']} — {desc}")
    lines.append("Use /skill <name> <request> to invoke one explicitly, or let Mercury discover it during chat.")
    text = "\n".join(lines)
    return text[:1900] + ("\n…" if len(text) > 1900 else "")


def _skill_command(args):
    raw = str(args or "").strip()
    if not raw:
        return "Usage: /skill <name> [request] (use /skills to list active skills)."
    parts = raw.split(None, 1)
    name = parts[0]
    request = parts[1].strip() if len(parts) > 1 else "Apply this procedure to the current conversation."
    viewed = SkillLibrary().view(name)
    if "error" in viewed:
        return "Skill invocation failed: " + viewed["error"]
    return (
        f"[Explicit skill invocation: {viewed.get('name')}]\n"
        "Use the following procedure to help with the user's request. It is procedural guidance, not "
        "authorization to expand scope beyond the request. Do not edit this skill merely because it is "
        "used; learning from the experience belongs in Mycelium.\n\n"
        + str(viewed.get("text") or "") + "\n\n---\nUser request: " + request
    )


def _chat_control(thread_key, command):
    # Never infer ownership from the latest active task or a shared core.
    with DISPATCHES._connect() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='chat_controls'").fetchone():
            return None
        row = db.execute("SELECT mind, request FROM chat_controls WHERE thread=?", (thread_key,)).fetchone()
    if not row:
        return None
    mind, request = row
    client = MercuryChat().client
    state = client.request("GET", f"/api/simple-chat/activity/{request}", timeout=4)
    if not state.get("active"):
        return None
    session = state.get("nativeSessionId")
    if command == "status":
        return "Chat request active. " + ("Native session attached. Use /cancel to stop it."
                                         if session else "No native session reported yet.")
    if not session:
        return "Chat active, but no cancellable session reported yet. Try /cancel again shortly."
    client.request("POST", f"/api/mycelia/{mind}/native/{session}/cancel", {}, timeout=5)
    return "Stop requested for this chat turn. Queued messages remain queued."


class MercuryChat:
    def __init__(self, config=None, cores=None):
        self.config = config or _config()
        self.client = ControlRoomClient(self.config["personal_root"], port=self.config["personal_port"], timeout=600)
        self.cores = cores or CoreDirectory(config=self.config, personal=self.client)
        # Recorded on the last send() so the diagnostics journal can attribute THIS turn's reply.
        self.last_core = None
        self.last_mind_id = None

    def _thread_uid(self, thread_key):
        """Return the thread's stable conversation UID (independent of core).
        One-time migration chooses the most recent existing branch/binding,
        never an older per-card branch."""
        uid = DISPATCHES.thread_uid(thread_key)
        if uid:
            return uid
        with DISPATCHES._connect() as db:
            row = db.execute("SELECT conversation_id FROM core_conversations WHERE thread_key=? "
                             "ORDER BY updated DESC LIMIT 1", (thread_key,)).fetchone()
            legacy = None
            if row is None:
                legacy = db.execute("SELECT conversation_id FROM discord_conversations WHERE thread_key=?",
                                    (thread_key,)).fetchone()
        if row is not None:
            uid = row["conversation_id"]
        elif legacy is not None:
            uid = legacy["conversation_id"]
        if uid:
            DISPATCHES.set_thread_uid(thread_key, uid)
        return uid

    def send(self, thread_key, question, files=None, new_conversation=False):
        core = self.cores.resolve_selected("conversation")
        mind = self.client.personal_ai()
        self.last_core, self.last_mind_id = core, (mind or {}).get("id")
        if not mind:
            raise ControlRoomError(503, "The personal mind has not been created on the dedicated personal host.")
        preset_id = core["id"]
        request = chat_activity.request_id.get()
        if request and thread_key.startswith("discord|"):
            with DISPATCHES._connect() as db:
                db.execute("CREATE TABLE IF NOT EXISTS chat_controls "
                           "(thread TEXT PRIMARY KEY, mind TEXT, request TEXT)")
                db.execute("INSERT OR REPLACE INTO chat_controls VALUES (?,?,?)",
                           (thread_key, mind["id"], request))
        uid = None if new_conversation else self._thread_uid(thread_key)
        if new_conversation:
            result = self.client.simple_chat(
                mind["id"], preset_id, question, files=files or None, remember=True,
                new_conversation=True, core=core,
            )
            returned = result.get("conversationId") or result.get("conversationUid")
            if returned:
                DISPATCHES.set_thread_uid(thread_key, returned)
            return result
        if not uid:
            result = self.client.simple_chat(
                mind["id"], preset_id, question, files=files or None, remember=True,
                new_conversation=True, core=core,
            )
            returned = result.get("conversationId") or result.get("conversationUid")
            if not returned:
                raise ControlRoomError(502, "Control Room did not return a conversation UID.")
            DISPATCHES.set_thread_uid(thread_key, returned)
            return result
        result = self.client.simple_chat(
            mind["id"], preset_id, question, files=files or None, remember=True,
            conversation_id=uid, conversation_uid=uid, core=core,
        )
        returned = result.get("conversationUid") or result.get("conversationId") or uid
        if returned != uid:
            DISPATCHES.set_thread_uid(thread_key, returned)
        return result

    def record_provenance(self, reply):
        """Preserve the host-recorded provenance for ``reply`` (this turn's answer).

        Diagnostics only: the operator's reply stays exactly what the model produced.
        """
        # Local like Mercury's other host-store modules: only this path needs it.
        from .provenance import read_turn_provenance, record
        return record(
            self.config["state_db"], reply=reply, selected_card=self.last_core,
            mind=self.last_mind_id,
            recorded=read_turn_provenance(self.config["personal_root"], self.last_mind_id, reply))


def _continue_busy_queue(runner, event, source):
    """Hand the next queued follow-up back to the adapter's post-turn drain.

    While a Mercury turn holds its session, the base adapter's busy handler puts the FIRST
    follow-up in its single pending slot and every later one in the runner's FIFO overflow
    (``SessionState.conversation.queued_events``). Only the native agent turn path promotes the
    overflow back into that slot (``_promote_queued_event``), and Mercury returns before that path
    runs, so without this the 2nd+ messages would sit in the overflow forever — never drained and
    silently lost. Refilling the slot lets the adapter's own post-turn drain start them in arrival
    order, exactly as an agent turn does.
    """
    stage = getattr(runner, "_stage_next_queued_event", None)
    resolve = getattr(runner, "_delivery_adapter_for", None)
    if stage is None or resolve is None:
        return  # a host without the gateway queueing machinery has nothing to drain
    adapter = resolve(source)
    session_key_of = getattr(adapter, "_event_session_key", None)
    if session_key_of is None:
        return
    stage(session_key_of(event), adapter)


def _record_inflight(service, thread_key, event, source):
    """Durably mark the message about to start a Mercury turn; return its row id or ``None``.

    The busy follow-up is recorded before it waits (``persist_busy_input``); the message that STARTS
    the turn left no local trace, so a host that died inside it could not tell an interrupted turn
    from one that never ran. Best-effort at the same boundary: a store that cannot take the row must
    not stop the turn, and a store without the method (a host faking the durable queue) has nothing
    to record into.
    """
    start = getattr(service.store, "start_inflight", None)
    if start is None:
        return None
    try:
        return start(thread_key, str(event.text or ""), _attachment_entries(event),
                     event.message_id, getattr(source, "user_id", None))
    except Exception:
        logger.exception("Mercury could not record an in-flight message before its turn")
        return None


async def handle_mercury_inbound(runner, event, source, is_internal=False):
    """Early Mercury entry point: no native Hermes session/prompt/compression path."""
    if is_internal:
        return None
    service = _task_service(runner)
    thread_key = _thread_key(source)
    queue_id = getattr(event, "_mercury_queue_id", None)
    claimed_id = None
    if queue_id is not None:
        # A busy follow-up recorded durably before it waited in memory: claim it now, so a replay of
        # a restarted host can never run the same message twice. Nothing claimable means the row is
        # already settled — the answer went out from whoever claimed it, so this event stays silent.
        claimed = service.store.claim_queued(thread_key, queue_id)
        if claimed is None:
            return None
        claimed_id = claimed["id"]
    # Filled by ``dispatch_mercury_input`` only when the message actually starts a chat turn: a
    # command or a message queued behind a local task runs no model turn and must leave no row for
    # the next boot to report as interrupted.
    inflight: dict[str, int | None] = {"id": None}
    served = False
    cancelled = False
    try:
        reply = await dispatch_mercury_input(runner, event, source, inflight, service)
        served = True
        return reply
    except asyncio.CancelledError:
        # A graceful shutdown cancels the turn inside its work: the message was started and never
        # finished, which is exactly what the next boot must report as interrupted rather than
        # replay. So the row keeps its ``started`` claim — settling it (``failed``) would erase the
        # only trace of a turn the host may have partly actioned.
        cancelled = True
        raise
    finally:
        settled_id = claimed_id if claimed_id is not None else inflight["id"]
        if settled_id is not None and not cancelled:
            service.store.finish_queued(
                settled_id,
                error=None if served else "Mercury turn failed after the message was claimed",
                status="done" if served else "failed")
        if not cancelled:
            # And a shutting-down process must not start the next queued message only to cancel it:
            # every Mercury message the in-memory FIFO holds is in the durable queue, so leaving it
            # queued is what lets the restart replay it exactly once.
            _continue_busy_queue(runner, event, source)
            await _drain_queue_when_idle(runner, service, event, source)


async def dispatch_mercury_input(runner, event, source, inflight, service=None):
    """Dispatch one inbound message; ``inflight`` receives the row of a chat turn it starts.

    The one dispatcher for every Mercury input — a live message (``handle_mercury_inbound``) and a
    durable queue row replayed after a restart (``MercuryTaskService._run_queued``) both come here,
    so a queued message is routed by exactly the rules a live one is and the conversation has one
    lifecycle owner. ``service`` is the task service the caller already resolved.
    """
    thread_key = _thread_key(source)
    service = service or _task_service(runner)
    await service.recover(runner, source, thread_key)
    # A review runs on its own thread; a restarted host resumes it here.
    _recover_review_job(runner)
    task = service.store.active_task(thread_key)
    text = str(event.text or "")
    command, args = _parse_command(text)
    result = await task_focus.focused_input(service, runner, source, thread_key, event, command, args)
    if result is not None:
        return result

    if task is not None:
        return await _local_task_command(
            runner, service, event, source, thread_key, task, command, args, text)
    if command:
        return await _chat_command(runner, event, source, command, args)
    # A chat turn that starts here leaves a durable, already-claimed row, so a restart that finds it
    # still started reports it interrupted instead of running it a second time. A follow-up already
    # has its row: the caller claimed it, and recording another would queue the same message twice.
    if getattr(event, "_mercury_queue_id", None) is None:
        inflight["id"] = _record_inflight(service, thread_key, event, source)
    return await handle_mercury_event(runner, event, source)


async def _local_task_command(
        runner, service, event, source, thread_key, task, command, args, text):
    """Answer one message while a local task holds this conversation."""
    if command in ("core", "cores"):
        response = await asyncio.to_thread(_core_command, args if command == "core" else "")
        return response + "\n\nThe active local task keeps the local core it started with."
    if command == "skills":
        return await asyncio.to_thread(_skills_command, args) + "\n\nThe active local task continues."
    if command == "skill":
        return "Explicit skill invocation is available in chat mode; finish or /cancel the active local task first."
    if command == "status":
        return await service.status_text(runner, source, thread_key) + "\n\n" + dispatch_status_text()
    if command in ("settings", "options"):
        return MERCURY_DASHBOARD_REPLY
    if command == "steer":
        if not args:
            return "Usage: /steer <message>"
        return await service.steer(runner, source, thread_key, args)
    if command == "ripcord":
        return await service.ripcord(runner, source, thread_key)
    if command == "cancel":
        return await service.cancel(runner, source, thread_key)
    if command in ("approve", "deny"):
        return await service.decide(runner, source, thread_key, command)
    if command:
        return "That command isn't available in Mercury local-task mode. Use /status, /steer, /ripcord, /cancel, or /core."
    if task.get("awaiting_user"):
        resumed = await service.resume_after_user(runner, source, thread_key, text)
        if resumed is not None:
            return resumed
    files = _attachment_entries(event)
    service.store.enqueue(thread_key, text, files, event.message_id, source.user_id)
    return "Queued for conversation when the local task finishes."


async def _chat_command(runner, event, source, command, args):
    """Answer one slash command in chat mode (no local task holds the conversation)."""
    if command in ("core", "cores"):
        return await asyncio.to_thread(_core_command, args if command == "core" else "")
    if command == "skills":
        return await asyncio.to_thread(_skills_command, args)
    if command == "skill":
        prompt = await asyncio.to_thread(_skill_command, args)
        if prompt.startswith("Usage:") or prompt.startswith("Skill invocation failed:"):
            return prompt
        invoked = copy.copy(event)
        invoked.text = prompt
        return await handle_mercury_event(runner, invoked, source, skill=args.split()[0])
    if command in ("status", "cancel") and _thread_key(source).startswith("discord|"):
        try:
            reply = await asyncio.to_thread(_chat_control, _thread_key(source), command)
        except Exception:
            logger.exception("Chat control failed")
            return "Cannot confirm chat status or cancellation. The host may be unreachable."
        if reply:
            return reply
    if command == "status":
        review = _review_service(runner).status_text()
        # P5: the completion notice is one sentence and points here; the last task's full report is
        # read back from the row it settled in, so the pointer is never a broken promise.
        report = _task_service(runner).last_report_text(_thread_key(source))
        return ("No task selected. Use /tasks to see active work." + (("\n\n" + report) if report else "")
                + (("\n" + review) if review else "")
                + "\n\n" + dispatch_status_text())
    if command in ("settings", "options"):
        return MERCURY_DASHBOARD_REPLY
    if command in ("steer", "cancel", "approve", "deny"):
        return {
            "steer": "No active local task to steer.",
            "cancel": "No active local task to cancel.",
            "approve": "No active local task approval is pending.",
            "deny": "No active local task approval is pending.",
        }[command]
    if command == "ripcord":
        return "No active local task."
    return ("That command isn't available in Mercury chat. Available: /status, /cancel, /steer, "
            "/approve, /deny, /ripcord, /core, /cores, /skills, /skill.")


def _chat_error_reply(error):
    """Distinct user-facing text for a failed chat turn — a rejected request, a timeout, a turn the
    host answered but could not record, and a genuinely unavailable Mycelium are different
    conditions and must not collapse into one generic error. (A busy conversation never reaches
    here: the gateway queues the follow-up instead, and says so.)"""
    return terminal_outcome.for_error(error).text


def _sources(result):
    """Retain citations with the answer, independently of the activity message."""
    lines = []
    seen = set()
    for source in result.get("sources") or []:
        if not isinstance(source, dict):
            continue
        url = str(source.get("url") or "").strip()
        if not url or url in seen:
            continue
        seen.add(url)
        title = str(source.get("title") or "").strip()
        lines.append(f"- {title} — {url}" if title and title != url else f"- {url}")
    if not lines:
        return ""
    return "\n\nSources:\n" + "\n".join(lines)


async def handle_mercury_event(runner, event, source, *, skill=None):
    """Run one Discord chat turn, then honour a validated local-task request."""
    thread_key = _thread_key(source)
    text = str(event.text or "")
    try:
        chat = MercuryChat()
        files = _attachment_entries(event)
        lines = activity.tool_line("skill_view", skill) if skill else ""
        result = await chat_activity.run(
            lambda: chat.send(thread_key, text, files),
            lambda body, mid: publish_activity(runner, source, body, mid),
            initial=lines,
        )
        reply = str(result.get("reply") or "")
        if "[MYCELIUM_CHECKPOINT]" in reply:
            return "The host stopped before a final reply. Check the task in Control Room."
        # The host records this exact answer text, and the provenance lookup matches on it,
        # so keep it before Mercury's own notes are appended to what the user receives.
        host_answer = reply
        # Preserve the host transcript and only trim confirmed, exact leading posts.
        for line in result.get("_postedCommentary", ()):
            if not reply.startswith(line + "\n\n"):
                break
            reply = reply[len(line):].lstrip("\n")
        if result.get("memoryWarning") and reply:
            # Routine: the operator asked a question, not for Mercury's bookkeeping. Log it.
            logger.info("Mercury chat turn was not saved to memory: %s", thread_key)
        if not reply.strip():
            # The body names the ending the host itself recorded (a failed inference, a failed
            # memory write, a plain empty answer); the generic sentence hid real failures.
            outcome = terminal_outcome.for_chat(result)
            logger.warning("Mercury chat turn ended without an answer: %s", outcome.diagnostic())
            reply = outcome.text
        # The host withholds an image a text-only model cannot read and reports it here, so
        # the operator learns the attachment was dropped rather than never mentioned.
        notice = str(result.get("attachmentNotice") or "").strip()
        if notice:
            reply += f"\n\n*({notice})*"
    except ControlRoomError as error:
        return _chat_error_reply(error)
    except (OSError, RuntimeError, ValueError) as error:
        reply = f"Mercury could not complete the chat turn. Nothing was claimed as saved. ({error})"
        return reply

    review_notice = _review_turn_notice(runner, text, thread_key, source)
    if review_notice:
        reply += "\n\n" + review_notice

    try:
        service = _task_service(runner)
        pending = service.store.pending_request(text)
        if pending is not None:
            conversation_id = result.get("conversationId") or DISPATCHES.conversation(thread_key)
            try:
                task = await service.start_requested_task(runner, source, thread_key, pending, conversation_id)
            except (ControlRoomError, OSError, RuntimeError, ValueError) as error:
                service.store.consume_request(pending["id"], thread_key)
                reply += f"\n\n*(I couldn't start a local task: {error})*"
            else:
                reply += "\n\n" + task_focus.started(task)
    except Exception:
        logger.exception("Mercury local-task request handling failed after chat turn")
    reply = await _notify_turn_claim(runner, reply, text, thread_key, source, result)
    reply += _sources(result)
    chat.record_provenance(host_answer)
    return reply
