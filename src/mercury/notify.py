"""Inference-free host delivery of Mercury worker-dispatch completion notices.

"Tell me when the worker is done" used to be answerable only by the model polling
``lantern_worker_status`` in a loop. This module makes the host own the wait: a turn registers a
request (``lantern_worker_notify``, recorded by ``mercury/proxy.py``), here the gateway process
binds it to the conversation that asked — from the verified inbound origin, never from
model-supplied text — and posts one plain notice when the dispatch ends.

What fires delivery:

* the normal case is THIS ZERO-INFERENCE SWEEP, which needs no model call, no turn and no
  conversation: :meth:`MercuryNotifier.reconcile` reads the operational registry (the same
  ``MERCURY_STATE_DB`` the dispatcher writes) and posts one notice per watched dispatch whose
  stored state is terminal. A dispatch's terminal state is written by the process that runs the
  worker (the proxy's dispatch thread, or Control Room's own worker host), never by this gateway,
  so the sweep is the event source on both sides of that process boundary;
* a dispatch that ended between registration and the end of the registering turn is delivered
  immediately at bind time, so an answer that arrives during the turn is not delayed a tick;
* after a restart the same sweep is the reconciler: watches are durable rows, a still-running
  dispatch stays pending, and a terminal one is delivered once.

Guards: registration is idempotent (``ON CONFLICT DO NOTHING`` on one watch row per dispatch and
conversation), delivery is exactly once (an atomic claim before the send), a failed send is
released for a later sweep with the error kept, and a notice is never produced for a completion
that predates the request.

Coexistence: delivery is a plain outbound adapter send to the originating conversation. It never
enters a conversation or a turn, never touches the adapter's pending user-message slot or the
``queued_events`` FIFO, and never opens a Control Room request — so an in-flight turn is not
interrupted, queued user messages keep their order, no single-flight guard is collided with, and
notices for different conversations proceed independently.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from datetime import UTC, datetime

from . import activity, proxy
from .history import parse_timestamp

logger = logging.getLogger(__name__)

# The host sweep: low frequency, zero inference, and idle (one empty read) when nothing is
# watched. A dispatch that is still running is never waited on by anyone.
RECONCILE_INTERVAL = 15.0
# The sweep's first pass waits for the adapters to be connected, like the other host watchers.
STARTUP_DELAY_SECONDS = 5.0
# A claim older than this belonged to a process that died mid-send; that watch is re-claimable.
CLAIM_GRACE_SECONDS = 60.0
# Deliveries are retried by later sweeps; a permanently failing send is retired with the error
# recorded rather than retried forever.
MAX_DELIVERY_ATTEMPTS = 5
# Lifecycle reads: one page is bounded, and a sweep reads at most this many pages so a long log
# never holds the sweep open; the next sweep continues from the persisted cursor.
EVENT_PAGE_LIMIT = 200
MAX_EVENT_PAGES = 4
# A steer event carries no request id, so it is correlated with Mercury's own recorded steer only
# when the turn matches and the event time is this close to the recorded attempt.
STEER_CORRELATION_WINDOW = 600.0
# Registration backfills from the dispatch's own creation, with this margin for clock skew
# between Control Room's event stamp and Mercury's stored created time.
SINCE_MARGIN_SECONDS = 5.0
# A host that answered 404 for the lifecycle-events route is not asked again for this long; after
# that a host upgrade is allowed to be discovered.
CAPABILITY_RECHECK_SECONDS = 3600.0

# The two lifecycle notices a Mercury gateway posts to its home channel on stop and start.
RESTART_NOTICE_SHUTDOWN = "🔄 Restarting Mercury…"
RESTART_NOTICE_ONLINE = "🟢 Mercury is back online."
# A lifecycle notice is bounded: a wedged send must never hold the stop or the start open.
LIFECYCLE_NOTICE_TIMEOUT_SECONDS = 10.0


def notice_text(payload):
    """The host's notice for one terminal dispatch.

    It states only what the registry knows: whether the worker turn ran or failed, the worker's own
    reported assignment outcome, and where the full report is. A completed turn is never presented
    as a successful assignment.
    """
    dispatch_id = payload.get("id")
    status = str(payload.get("status") or "unknown")
    label = {"completed": "Worker dispatch completed.",
             "failed": "Worker dispatch failed.",
             "cancelled": "Worker dispatch cancelled."}.get(
                 status, f"Worker dispatch {status}.")
    lines = [
        label,
        f"Dispatch: {dispatch_id} ({payload.get('surface')}, core {payload.get('core_id') or '-'})",
        f"Execution: {payload.get('execution')} — what the worker turn itself did.",
    ]
    outcome = str(payload.get("outcome") or "").strip()
    if payload.get("assignment") == "unreported":
        lines.append("Assignment: unreported — the worker stated no outcome for the assignment.")
    else:
        lines.append(f"Assignment: {payload.get('assignment')}" + (f" — {outcome}" if outcome else ""))
    error = str(payload.get("error") or "").strip()
    if error:
        lines.append("Error: " + error[:600])
    if payload.get("result_available"):
        lines.append(f"A stored report of {payload.get('result_length')} characters is available: "
                     f"lantern_worker_result dispatch_id={dispatch_id} (paginated).")
    return "\n".join(lines)


def _trim(value, limit=200):
    return " ".join(str(value or "").split())[:limit]


# Discord's mention tokens: a user/role/channel reference, or the two broadcast tokens. Only the
# host's own mention (built from the verified origin) is ever allowed to ping; everything the model
# or a worker authored is neutralised before it is interpolated.
_MENTION_TOKEN = re.compile(r"<@[!&]?\d+>|<#[!&]?\d+>|@everyone|@here")
# The platform value ``origin_from_source`` stamps for Discord (``Platform.DISCORD.value``); kept as
# a literal so this module needs no gateway import at scope.
_DISCORD_PLATFORM = "discord"


def _neutralize_mentions(text):
    """Break Discord mention syntax in text the model or a worker authored.

    A zero-width space after the ``@`` stops Discord's parser — which needs the exact token — so a
    dispatch title, a result snippet, a decision question, an error or any other request-derived
    text can never ping anyone, while a human reads the same characters. Defence in depth: the
    send's allowed-mentions restriction is the hard boundary.
    """
    return _MENTION_TOKEN.sub(lambda match: match.group(0).replace("@", "@\u200b"),
                              str(text or ""))


def mention_for(watch):
    """The trusted @-mention for one notice's destination, and its allowed-mentions restriction.

    The user id is the verified inbound origin's own (the ``SessionSource`` the host captured when
    the dispatch was admitted and stored on the watch/origin row), never model text. A destination
    with no user id on record, or a non-Discord platform, yields no mention — the notice degrades to
    exactly the plain text it was before. On Discord the returned restriction allows only that one
    recipient (no roles, no ``@everyone``/``@here``, no other users); returns ``(prefix, spec)``
    where *spec* is ``None`` when the platform cannot carry one.
    """
    if str(watch.get("platform") or "") != _DISCORD_PLATFORM:
        return "", None
    user_id = str(watch.get("user_id") or "").strip()
    allowed = {"users": [user_id] if user_id.isdigit() else [], "roles": [],
               "everyone": False, "replied_user": False}
    return (f"<@{user_id}>" if user_id.isdigit() else ""), allowed


def _request_kinds(request):
    """The opt-in kinds a recorded request carries; absent or unreadable is completion-only."""
    raw = (request or {}).get("kinds")
    if not raw:
        return []
    try:
        values = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError):
        return []
    if isinstance(values, str):
        values = [values]
    if not isinstance(values, (list, tuple)):
        return []
    return [str(value) for value in values]


def _event_on_chain(event, chain):
    """Whether an event belongs to this dispatch's own chain, not another turn's task."""
    turns = {str(turn) for turn in chain or [] if turn}
    return any(str(event.get(key) or "") in turns
               for key in ("turnId", "predTurnId", "succTurnId"))


def _extend_chain(event, chain):
    """Grow the chain by the links the event itself reports (Control Room's own correlation)."""
    turns = list(chain or [])
    succ = str(event.get("succTurnId") or "").strip()
    turn = str(event.get("turnId") or "").strip()
    pred = str(event.get("predTurnId") or "").strip()
    if succ and succ not in turns:
        turns.append(succ)
    if turn and pred in turns and turn not in turns:
        turns.append(turn)
    return turns


def _steer_correlation(record, event, turn_id):
    """Whether an event can be attributed to Mercury's recorded steer — stated honestly.

    Control Room exposes no steer request id, so this is a turn-and-time correlation only. It
    never claims the notice *is* the caller's steer when the evidence does not line up.
    """
    recorded_turn = str(record.get("steer_turn_id") or "")
    recorded_at = parse_timestamp(record.get("steer_at"))
    event_at = parse_timestamp(event.get("at"))
    if (str(record.get("steer_state") or "") == "accepted" and recorded_turn
            and recorded_turn == str(turn_id or "")
            and recorded_at is not None and event_at is not None
            and abs(event_at - recorded_at) <= STEER_CORRELATION_WINDOW):
        return "correlates with the steer Mercury recorded for this turn"
    return ("no steer request id is exposed; cannot be correlated with a specific steer request, "
            "so this is not claimed as your steer")


def lifecycle_notice_text(record, event):
    """One plain line for one lifecycle event, stating only that event's own recorded detail."""
    dispatch_id = record.get("id") or record.get("dispatch_id") or "unknown"
    kind = str(event.get("kind") or "unknown")
    detail = event.get("detail") if isinstance(event.get("detail"), dict) else {}
    at = str(event.get("at") or "").strip()
    if kind == "checkpoint.accepted":
        line = "checkpoint accepted"
        if detail.get("waitingForUser"):
            line += "; waitingForUser: true"
    elif kind == "checkpoint.decision_requested":
        # A durable pause: the host holds the sealed checkpoint until the user answers. The
        # decision id and question are the host's own detail, and the answer tool is named because
        # this notice exists to be acted on — no answer is ever invented here.
        decision_id = _trim(detail.get("decisionId"), 64)
        question = _trim(detail.get("question"), 300)
        line = "the worker requested a decision"
        if decision_id:
            line += f"; decisionId: {decision_id}"
        if question:
            line += f"; question: {question}"
        if decision_id:
            line += (f"; answer it with lantern_worker_answer_decision dispatch_id={dispatch_id} "
                     f"decision_id={decision_id} answer=<your answer>")
    elif kind == "decision.answered":
        decision_id = _trim(detail.get("decisionId"), 64)
        successor = _trim(event.get("succTurnId"), 64)
        line = "decision answered; its single successor started"
        if decision_id:
            line += f"; decisionId: {decision_id}"
        if successor:
            line += f"; successor turn: {successor}"
    elif kind == "decision.cancelled":
        decision_id = _trim(detail.get("decisionId"), 64)
        reason = _trim(detail.get("reason"))
        line = "decision cancelled; no successor will run"
        if decision_id:
            line += f"; decisionId: {decision_id}"
        if reason:
            line += f"; reason: {reason}"
    elif kind == "continuation.started":
        owner = _trim(detail.get("owner"))
        line = "continuation started" + (f"; owner: {owner}" if owner else "")
    elif kind == "continuation.failed":
        reason = _trim(detail.get("reason"))
        line = "continuation failed" + (f"; reason: {reason}" if reason else "")
        if detail.get("restart"):
            line += f"; restart: {_trim(detail.get('restart'))}"
    elif kind == "steer.accepted":
        pending = detail.get("pending")
        line = "steer accepted" + ("" if pending is None else f"; pending: {bool(pending)}")
        line += "; " + _steer_correlation(record, event, event.get("turnId"))
    elif kind == "steer.delivered":
        line = ("steer delivered (state: injected); "
                + _steer_correlation(record, event, event.get("turnId")))
    elif kind == "steer.failed":
        state = _trim(event.get("state")) or "failed"
        line = (f"steer failed (state: {state}); "
                + _steer_correlation(record, event, event.get("turnId")))
    else:
        line = _trim(kind, 80)
    suffix = f" (recorded by Control Room at {at})" if at else ""
    return f"Dispatch {dispatch_id}: {line}.{suffix}"


def decision_notice_text(payload, decision_id, question):
    """The host's mandatory notice for one dispatch paused on a durable decision.

    This is posted to the conversation that dispatched the worker whether or not anything was
    subscribed, so it must be actionable by itself: the worker's identity, the workspace it runs
    in, the dispatch id, the decision id, the host's question VERBATIM — never trimmed, collapsed
    or summarised — and the exact tool call that answers it. Nothing is answered here and no
    answer is invented.
    """
    dispatch_id = payload.get("id") or payload.get("dispatch_id") or "unknown"
    surface = payload.get("surface") or "unknown"
    core_id = payload.get("core_id") or "-"
    workspace = payload.get("workspace")
    if isinstance(workspace, dict):
        workspace_name = workspace.get("name") or workspace.get("id")
    else:
        workspace_name = payload.get("workspace_name") or payload.get("workspace_id")
    verbatim = str(question or "")
    return "\n".join([
        f"Dispatch {dispatch_id}: the worker requested a decision and is paused until it is "
        "answered.",
        f"Worker: surface {surface}, core {core_id}, workspace {workspace_name or 'unknown'}.",
        f"Decision id: {decision_id}",
        "Question (verbatim, as Control Room recorded it):",
        verbatim,
        f"Answer it with lantern_worker_answer_decision dispatch_id={dispatch_id} "
        f"decision_id={decision_id} answer=<your answer>",
    ])


def receipt_notice_text(payload):
    """The host's acceptance receipt for one dispatch it admitted.

    This states only what the host itself verified — the dispatch was admitted and is recorded,
    with its worker identity and workspace — never that the worker has run or produced a result.
    It is independent of any model prose and of the dispatch's later outcome, so a refused or
    lost completion-notification registration can never make an already-started dispatch look as
    if it was never accepted.
    """
    dispatch_id = payload.get("id") or payload.get("dispatch_id") or "unknown"
    surface = payload.get("surface") or "unknown"
    core_id = payload.get("core_id") or "-"
    workspace = payload.get("workspace")
    if isinstance(workspace, dict):
        workspace_name = workspace.get("name") or workspace.get("id")
    else:
        workspace_name = payload.get("workspace_name") or payload.get("workspace_id")
    status = str(payload.get("status") or "unknown")
    return "\n".join([
        f"Dispatch {dispatch_id} was accepted and started.",
        f"Worker: surface {surface}, core {core_id}, workspace {workspace_name or 'unknown'}.",
        f"Registry state: {status}.",
        "(This is the host's acceptance receipt: the dispatch was admitted and is recorded. It is "
        "not confirmation that the worker has run or finished, and no result is claimed here.)",
    ])


def unsupported_notice_text(sub):
    return ("Lifecycle-event notifications are unavailable for dispatch "
            f"{sub.get('dispatch_id')}: this Control Room host does not serve the lifecycle-events "
            "route, so no lifecycle notices will be posted. The completion notification for the "
            "dispatch is unaffected and is still delivered once when it ends.")


def _worker_host():
    """The identity the capability cache is keyed by: the Control Room host this worker reads."""
    return str(getattr(proxy.WORKER, "data_root", "") or "control-room")


def origin_from_source(source):
    """The originating conversation's identity, read from the verified inbound source.

    The host captures this itself so a notice can only ever go back to the conversation that
    asked; it is never taken from model-supplied tool arguments.
    """
    platform = getattr(source, "platform", None)
    return {
        "platform": getattr(platform, "value", None) or str(platform or ""),
        "chat_id": str(getattr(source, "chat_id", "") or ""),
        "thread_id": str(getattr(source, "thread_id", "") or ""),
        "scope_id": str(getattr(source, "scope_id", "") or ""),
        "user_id": str(getattr(source, "user_id", "") or ""),
        "profile": str(getattr(source, "profile", "") or ""),
        # The inbound message, so a notice posts as a reply under the request that asked for it.
        "message_id": str(getattr(source, "message_id", "") or ""),
    }


def claim_notify_requests(question, conversation_id=""):
    """The unbound completion-notification rows one turn may bind.

    A legacy turn's rows are found by the byte-identical prompt text; a verified turn's rows were
    stamped with its admitted conversation, and are found by that id alone, so an identical prompt
    in another conversation never claims them.
    """
    rows = list(proxy.DISPATCHES.pending_notify_requests(question))
    if conversation_id:
        rows.extend(proxy.DISPATCHES.identity_notify_requests(conversation_id))
    return rows


def claim_origin_requests(question, conversation_id=""):
    """The unbound dispatch-origin rows one turn may bind (legacy prompt text, or the admitted
    conversation), so a mandatory decision notice reaches only the chat that dispatched."""
    rows = list(proxy.DISPATCHES.pending_origin_requests(question))
    if conversation_id:
        rows.extend(proxy.DISPATCHES.identity_origin_requests(conversation_id))
    return rows


def bind_dispatch_origins(thread_key, origin, *, question="", conversation_id=""):
    """Bind the IDE dispatches one turn started to the conversation that asked, with its origin.

    Recorded by the proxy process while the model ran the turn; the host alone holds the verified
    inbound origin, so it stamps it here. A bound dispatch can then be announced the moment it
    pauses on a decision — whether or not anything was subscribed — and only to this conversation.
    Never model text, never another chat's origin. Returns the dispatch ids it bound, so the caller
    can post each accepted dispatch's receipt without waiting for a sweep.
    """
    bound = []
    for request in claim_origin_requests(question, conversation_id):
        proxy.DISPATCHES.bind_dispatch_origin(request["dispatch_id"], thread_key, origin)
        bound.append(request["dispatch_id"])
    return bound


def notifier_for(runner):
    """The runner's completion-notifier instance, built on first use."""
    service = getattr(runner, "_mercury_notifier", None)
    if service is None:
        service = MercuryNotifier()
        runner._mercury_notifier = service
    return service


class MercuryNotifier:
    """Binds a turn's notification requests and posts one notice per watched dispatch."""

    def __init__(self, interval=RECONCILE_INTERVAL, startup_delay=STARTUP_DELAY_SECONDS):
        self.interval = interval
        self.startup_delay = startup_delay

    # -- registration, bound to the conversation that asked -----------------------
    async def bind_requests(self, runner, *, question, thread_key, origin, conversation_uid="",
                            requests=None):
        """Bind the requests this turn registered to the conversation that asked.

        ``requests`` is the row set the caller already claimed — a legacy turn's prompt-text rows
        plus a verified turn's conversation rows, see :func:`claim_notify_requests`; ``None`` falls
        back to the bare prompt-text read. A request that cannot be bound stays unconsumed for a
        later turn of the same conversation instead of being lost.
        """
        for request in claim_notify_requests(question) if requests is None else requests:
            try:
                await self._bind_one(runner, request, thread_key, origin, conversation_uid)
            except Exception:
                logger.exception("Mercury completion notification could not bind dispatch %s",
                                 request.get("dispatch_id"))
                continue
            proxy.DISPATCHES.consume_notify_request(request["id"], thread_key)

    async def _bind_one(self, runner, request, thread_key, origin, conversation_uid):
        dispatch_id = request["dispatch_id"]
        payload = await asyncio.to_thread(proxy.lantern_status, dispatch_id, False)
        if not payload.get("id"):
            logger.warning("Mercury completion notification dropped for %s: %s", dispatch_id,
                           payload.get("error") or "no dispatch record")
            return
        if payload.get("status") in proxy.TERMINAL_STATES and _ended_before_request(payload, request):
            # The dispatch was already finished when the request was made: never a late notice.
            logger.info("Mercury completion notification for %s skipped: it ended before the request",
                        dispatch_id)
            return
        kinds = _request_kinds(request)
        chain = []
        for turn in (payload.get("session_id"), payload.get("current_turn_id")):
            turn = str(turn or "").strip()
            if turn and turn not in chain:
                chain.append(turn)
        since = None
        if kinds:
            created = payload.get("created") or request.get("created_at") or time.time()
            since = datetime.fromtimestamp(float(created) - SINCE_MARGIN_SECONDS,
                                           UTC).isoformat()
        watch = proxy.DISPATCHES.bind_watch(
            dispatch_id=dispatch_id, thread_key=thread_key, origin=origin,
            conversation_uid=conversation_uid, origin_question=request["origin_question"],
            requested_at=request["created_at"], kinds=kinds,
            conversation_id=payload.get("conversation_id"), chain_turns=chain, since=since)
        if payload.get("status") in proxy.TERMINAL_STATES:
            await self._deliver(runner, watch, payload)

    async def deliver_receipts(self, runner, dispatch_ids):
        """Post the acceptance receipt for each dispatch a turn just bound, off the sweep.

        Called synchronously at bind time so a dispatch a turn just started is receipted in that
        same turn. Each receipt is claimed by its dispatch id, so a receipt already claimed or
        announced by another pass is skipped, and a whole batch never waits for the sweep. A
        single send failure is logged and left to the sweep rather than dropping the rest.
        """
        if not dispatch_ids:
            return
        for target in proxy.DISPATCHES.receipt_targets(dispatch_ids):
            try:
                await self._deliver_receipt(runner, target)
            except Exception:
                logger.exception("Mercury acceptance receipt failed for dispatch %s",
                                 target.get("dispatch_id"))

    # -- delivery -----------------------------------------------------------------
    async def reconcile(self, runner):
        """One sweep: post the notice for every watched dispatch that has ended."""
        for watch in proxy.DISPATCHES.pending_watches():
            dispatch_id, thread_key = watch["dispatch_id"], watch["thread_key"]
            try:
                payload = await asyncio.to_thread(proxy.lantern_status, dispatch_id, True)
            except Exception as error:
                # One conversation's read must not hold back another conversation's notice: the
                # row stays pending and a later sweep retries it.
                logger.warning("Mercury completion notification read failed for %s: %r",
                               dispatch_id, error, exc_info=True)
                continue
            if not payload.get("id"):
                proxy.DISPATCHES.close_watch(dispatch_id, thread_key,
                                             payload.get("error") or "no dispatch record")
                logger.warning("Mercury completion notification dropped for %s: %s", dispatch_id,
                               payload.get("error") or "no dispatch record")
                continue
            if payload.get("status") not in proxy.TERMINAL_STATES:
                continue
            await self._deliver(runner, watch, payload)
        # The mandatory decision notice is swept before the opt-in event subscription: when both
        # paths see the same pause, whichever claims it first is the one the user hears from, and
        # this one needs no subscription to have been made.
        await self._sweep_decisions(runner)
        # Acceptance receipts are the same kind of sink-side rescue sweep: a dispatch bound while
        # the turn ran but whose receipt could not be posted then is owed here, independently of
        # whether any completion notification was ever registered.
        await self._sweep_receipts(runner)
        await self._sweep_events(runner)

    async def _sweep_decisions(self, runner):
        """Announce every bound dispatch that is paused on a live decision — subscription or not.

        The dispatch's own origin row is the destination the host bound from the verified inbound
        source, so the notice can only reach the chat that dispatched. The read is the same zero-
        inference status read the completion sweep makes; a dispatch that is not paused, has no
        decision id, or whose decision is no longer pending is skipped and never announced.
        """
        for target in proxy.DISPATCHES.pending_decision_targets():
            dispatch_id = target["dispatch_id"]
            try:
                payload = await asyncio.to_thread(proxy.lantern_status, dispatch_id, True)
                if not payload.get("id") or not payload.get("awaiting_decision"):
                    continue
                decision = payload.get("pending_decision") or {}
                decision_id = str(decision.get("id") or "").strip()
                if not decision_id or str(decision.get("state") or "") not in ("pending", "starting"):
                    continue
                await _deliver_decision(runner, target, payload, decision_id,
                                        decision.get("question"))
            except Exception:
                logger.exception("Mercury mandatory decision notice failed for dispatch %s",
                                 dispatch_id)

    async def _sweep_receipts(self, runner):
        """Post the acceptance receipt owed for every bound dispatch that has none yet.

        A receipt is owed once per accepted dispatch, so this reads the same origin rows the
        decision sweep does, independently of the dispatch's own status: acceptance already
        happened whether or not the worker has finished and whether or not a completion
        notification was ever registered. The dispatch-keyed claim makes the bind-time posting and
        this rescue sweep send exactly one.
        """
        for target in proxy.DISPATCHES.receipt_targets():
            try:
                await self._deliver_receipt(runner, target)
            except Exception:
                logger.exception("Mercury acceptance receipt failed for dispatch %s",
                                 target.get("dispatch_id"))

    async def _deliver_receipt(self, runner, target):
        """Post one acceptance receipt through its dispatch-id-keyed single claim.

        The claim is keyed by the dispatch id alone (never prompt text, never the notify watch), so
        a refused completion-notification registration cannot make an already-started dispatch look
        unaccepted: the receipt is independent of the watch entirely. A genuine send failure is
        recorded and re-raised so the caller's later sweep retries it.
        """
        dispatch_id = str(target.get("dispatch_id") or "")
        attempts = proxy.DISPATCHES.claim_dispatch_receipt(
            dispatch_id, stale_before=time.time() - CLAIM_GRACE_SECONDS)
        if attempts is None:
            return False
        try:
            await deliver_notice(runner, target, receipt_notice_text(target))
        except Exception as error:
            if attempts >= MAX_DELIVERY_ATTEMPTS:
                proxy.DISPATCHES.retire_dispatch_receipt(dispatch_id, error)
                logger.error("Mercury acceptance receipt for dispatch %s was not delivered after "
                             "%d attempts: %r", dispatch_id, attempts, error)
            else:
                proxy.DISPATCHES.release_dispatch_receipt(dispatch_id, error)
                logger.warning("Mercury acceptance receipt for dispatch %s deferred (attempt %d): "
                               "%r", dispatch_id, attempts, error, exc_info=True)
            raise
        proxy.DISPATCHES.mark_dispatch_receipt_announced(dispatch_id)
        logger.info("Mercury acceptance receipt for dispatch %s delivered to %s/%s", dispatch_id,
                    target.get("platform"), target.get("chat_id"))
        return True

    async def _sweep_events(self, runner):
        """Read each open subscription's own chain and post one notice per subscribed event.

        Zero inference: each pass is a durable registry read plus one GET page, and a
        subscription whose dispatch is still running stays open for the next sweep.
        """
        for sub in proxy.DISPATCHES.pending_event_subscriptions():
            try:
                await self._sweep_one_events(runner, sub)
            except Exception:
                logger.exception("Mercury lifecycle-event sweep failed for dispatch %s",
                                 sub.get("dispatch_id"))

    async def _sweep_one_events(self, runner, sub):
        dispatch_id, thread_key = sub["dispatch_id"], sub["thread_key"]
        kinds = set(_request_kinds(sub))
        if not kinds:
            proxy.DISPATCHES.close_event_subscription(
                dispatch_id, thread_key, "stored subscription names no lifecycle kinds")
            return
        host = _worker_host()
        capability = proxy.DISPATCHES.host_lifecycle_capability(host)
        if (capability is not None and not capability[0]
                and time.time() - capability[1] < CAPABILITY_RECHECK_SECONDS):
            await self._unsupported_subscription(
                runner, sub, "the Control Room host has no lifecycle-events route")
            return
        try:
            chain = json.loads(sub.get("chain_turns") or "[]")
        except (TypeError, ValueError):
            chain = []
        if not isinstance(chain, list):
            chain = []
        cursor = int(sub.get("cursor") or 0)
        for _ in range(MAX_EVENT_PAGES):
            try:
                page = await asyncio.to_thread(
                    proxy.WORKER.lifecycle_events, proxy.WORKER_MIND,
                    conversation=sub["conversation_id"], after=cursor, since=sub.get("since"),
                    limit=EVENT_PAGE_LIMIT, order="asc")
            except proxy.ControlRoomError as error:
                if getattr(error, "status", None) == 404:
                    proxy.DISPATCHES.set_host_lifecycle_capability(host, False)
                    await self._unsupported_subscription(runner, sub, str(error))
                else:
                    proxy.DISPATCHES.note_event_subscription_error(dispatch_id, thread_key, error)
                    logger.warning("Mercury lifecycle-event read failed for %s: %r",
                                   dispatch_id, error)
                return
            except Exception as error:
                proxy.DISPATCHES.note_event_subscription_error(dispatch_id, thread_key, error)
                logger.warning("Mercury lifecycle-event read failed for %s: %r",
                               dispatch_id, error, exc_info=True)
                return
            proxy.DISPATCHES.set_host_lifecycle_capability(host, True)
            events = [event for event in page.get("events") or [] if isinstance(event, dict)]
            for event in sorted(events, key=lambda item: int(item.get("id") or 0)):
                event_id = int(event.get("id") or 0)
                if event_id <= cursor:
                    continue
                if not _event_on_chain(event, chain):
                    cursor = event_id
                    proxy.DISPATCHES.advance_event_cursor(dispatch_id, thread_key, cursor, chain)
                    continue
                chain = _extend_chain(event, chain)
                kind = str(event.get("kind") or "")
                if kind not in kinds or not proxy.DISPATCHES.record_event_delivery(
                        dispatch_id, thread_key, event_id, kind):
                    cursor = event_id
                    proxy.DISPATCHES.advance_event_cursor(dispatch_id, thread_key, cursor, chain)
                    continue
                detail = event.get("detail") if isinstance(event.get("detail"), dict) else {}
                if kind == "checkpoint.decision_requested" and str(detail.get("decisionId") or "").strip():
                    # The same mandatory notice the origin sweep posts, claimed by the decision's
                    # own identity: when both paths see this pause, exactly one is sent.
                    record = (await asyncio.to_thread(proxy.DISPATCHES.get, dispatch_id)
                              or dict(sub, id=dispatch_id))
                    send = _deliver_decision(runner, sub, record, str(detail["decisionId"]),
                                             detail.get("question"))
                else:
                    record = sub
                    if kind.startswith("steer."):
                        record = (await asyncio.to_thread(proxy.DISPATCHES.get, dispatch_id)
                                  or dict(sub, id=dispatch_id))
                    send = deliver_notice(runner, sub, lifecycle_notice_text(record, event))
                try:
                    await send
                except Exception as error:
                    proxy.DISPATCHES.release_event_delivery(dispatch_id, thread_key, event_id)
                    proxy.DISPATCHES.note_event_subscription_error(dispatch_id, thread_key, error)
                    logger.warning("Mercury lifecycle-event notice for %s deferred: %r",
                                   dispatch_id, error, exc_info=True)
                    return
                cursor = event_id
                proxy.DISPATCHES.advance_event_cursor(dispatch_id, thread_key, cursor, chain)
            page_cursor = int(page.get("cursor") or cursor)
            if page_cursor > cursor:
                cursor = page_cursor
                proxy.DISPATCHES.advance_event_cursor(dispatch_id, thread_key, cursor, chain)
            if not events and page_cursor <= cursor:
                break
            if not page.get("more"):
                break

    async def _unsupported_subscription(self, runner, sub, reason):
        """Report a host without the route once, then retire only the event subscription.

        The completion watch is a separate row and is untouched, so the completion notice the
        conversation was promised still arrives.
        """
        dispatch_id, thread_key = sub["dispatch_id"], sub["thread_key"]
        if proxy.DISPATCHES.record_event_delivery(dispatch_id, thread_key, 0, "unsupported"):
            try:
                await deliver_notice(runner, sub, unsupported_notice_text(sub))
            except Exception as error:
                proxy.DISPATCHES.release_event_delivery(dispatch_id, thread_key, 0)
                proxy.DISPATCHES.note_event_subscription_error(dispatch_id, thread_key, error)
                logger.warning("Mercury lifecycle-unsupported notice for %s deferred: %r",
                               dispatch_id, error, exc_info=True)
                return
        proxy.DISPATCHES.close_event_subscription(dispatch_id, thread_key, reason,
                                                  unsupported=True)

    async def watch(self, runner):
        """Run the sweep while the gateway lives. It never waits for a dispatch."""
        await asyncio.sleep(self.startup_delay)
        while getattr(runner, "_running", True):
            try:
                await self.reconcile(runner)
            except Exception:
                logger.exception("Mercury completion-notification sweep failed")
            await asyncio.sleep(self.interval)

    async def _deliver(self, runner, watch, payload):
        dispatch_id, thread_key = watch["dispatch_id"], watch["thread_key"]
        if not proxy.DISPATCHES.claim_delivery(dispatch_id, thread_key,
                                              stale_before=time.time() - CLAIM_GRACE_SECONDS):
            return  # another pass owns this notice
        attempts = int(watch.get("attempts") or 0) + 1
        try:
            if watch.get("platform") == _DISCORD_PLATFORM:
                # Execution can complete without the worker reporting success.
                assignment = payload.get("assignment")
                if assignment not in ("succeeded", "failed", "partial", "blocked"):
                    assignment = "unreported"
                text = f"Worker dispatch {payload['status']}. Assignment: {assignment}."
            else:
                text = notice_text(payload)
            await deliver_notice(runner, watch, text)
        except Exception as error:
            if attempts >= MAX_DELIVERY_ATTEMPTS:
                proxy.DISPATCHES.close_watch(dispatch_id, thread_key,
                                             f"delivery failed {attempts}x: {error}")
                logger.error("Mercury completion notification for %s was not delivered after %d "
                             "attempts: %r", dispatch_id, attempts, error)
            else:
                proxy.DISPATCHES.release_delivery(dispatch_id, thread_key, error)
                logger.warning("Mercury completion notification for %s deferred (attempt %d): %r",
                               dispatch_id, attempts, error, exc_info=True)
            return
        proxy.DISPATCHES.mark_delivered(dispatch_id, thread_key)
        logger.info("Mercury completion notification for %s delivered to %s/%s", dispatch_id,
                    watch.get("platform"), watch.get("chat_id"))


async def publish_activity(runner, source, text, message_id=""):
    """Best-effort presentation, separate from the delivery ledger for the actual reply."""
    if not text:
        return message_id
    try:
        adapter = runner._delivery_adapter_for(source)
        if not callable(getattr(adapter, "edit_message", None)):
            return message_id
        text = _neutralize_mentions(text if len(text) <= 1500 else activity.compact(text))
        if message_id:
            if message_id.isdigit():
                await adapter.edit_message(source.chat_id, message_id, text)
        else:
            result = await adapter.send(source.chat_id, text)
            if getattr(result, "success", True):
                return str(getattr(result, "message_id", "") or "uneditable")
    except Exception:
        logger.exception("Mercury activity delivery failed")
    return message_id


async def deliver_notice(runner, watch, text):
    """Post one plain host notice into the conversation that asked.

    The same outbound path Mercury's local-task completion uses: the adapter that answers the
    originating conversation sends the text. An outbound send is not user input and carries no
    authorization, does not occupy the adapter's pending user-message slot or its ``queued_events``
    FIFO, and opens no Control Room request.
    """
    adapter = runner._delivery_adapter_for(_origin_source(watch))
    if adapter is None:
        raise RuntimeError(f"no adapter answers {watch.get('platform')} conversation "
                           f"{watch.get('chat_id')}")
    mention, allowed_mentions = mention_for(watch)
    body = _neutralize_mentions(text)
    metadata = {"allowed_mentions": allowed_mentions} if allowed_mentions else None
    if watch.get("thread_id"):
        metadata = {**(metadata or {}), "thread_id": watch["thread_id"]}
    # Thread the notice under the message that asked for it, when the origin carries one; a watch
    # or origin row written before this change has none, and the notice posts unthreaded.
    reply_to = str(watch.get("message_id") or "").strip() or None
    receipt = await adapter.send(watch["chat_id"], f"{mention}\n{body}" if mention else body,
                                 reply_to=reply_to, metadata=metadata)
    if getattr(receipt, "success", True) is False:
        raise RuntimeError(f"the adapter reported a failed send: "
                           f"{getattr(receipt, 'error', None) or 'unknown'}")


def lifecycle_target():
    """The watch for Mercury's lifecycle notices: the operator home channel, or None.

    Reads the environment surface the service already supplies to every platform (the Discord
    adapter falls back to ``DISCORD_BOT_TOKEN`` the same way): ``DISCORD_HOME_CHANNEL`` and its
    optional thread — no new config key — so a host without a home channel stays silent instead
    of guessing a destination. No user_id is carried: ``mention_for`` degrades the notice to plain
    text with the mention restriction intact, and never pings anyone.
    """
    chat_id = str(os.environ.get("DISCORD_HOME_CHANNEL") or "").strip()
    if not chat_id:
        return None
    thread_id = str(os.environ.get("DISCORD_HOME_CHANNEL_THREAD_ID") or "").strip() or None
    return {"platform": _DISCORD_PLATFORM, "chat_id": chat_id, "thread_id": thread_id}


async def send_lifecycle_notice(runner, text):
    """Post one lifecycle notice to the home channel — bounded, best-effort, never fatal.

    True once posted; a missing destination, a failed send or a wedged transport is logged and
    swallowed so the stop or start that owes this notice completes regardless.
    """
    target = lifecycle_target()
    if target is None:
        logger.debug("Mercury lifecycle notice skipped: no Discord home channel configured")
        return False
    try:
        await asyncio.wait_for(deliver_notice(runner, target, text),
                               LIFECYCLE_NOTICE_TIMEOUT_SECONDS)
    except Exception as error:
        logger.warning("Mercury lifecycle notice to %s/%s failed: %r",
                       target.get("platform"), target.get("chat_id"), error)
        return False
    logger.info("Mercury lifecycle notice delivered to %s/%s",
                target.get("platform"), target.get("chat_id"))
    return True


def delivery_evidence(adapter, message_id):
    """Whether *adapter* can attest the reply owed for inbound *message_id* already went out.

    A claimed send whose process died mid-send is ambiguous: the reply may or may not have
    reached the platform, and the adapter's own recovery ledger is the only place that knows.
    An adapter that keeps such evidence exposes ``delivery_evidence(inbound_message_id)`` (or, as
    the Discord adapter does, ``_discord_message_is_persistently_complete``); absent either, the
    answer is False — "no evidence", so the caller re-sends rather than silently losing the reply.
    """
    if not message_id:
        return False
    probe = getattr(adapter, "delivery_evidence", None)
    if probe is None:
        probe = getattr(adapter, "_discord_message_is_persistently_complete", None)
    if probe is None:
        return False
    try:
        return bool(probe(str(message_id)))
    except Exception:
        logger.exception("Mercury delivery-evidence probe failed for %s message %s",
                         getattr(adapter, "name", "?"), message_id)
        return False


def _origin_source(watch):
    """Rebuild the originating conversation's source from the host-stored origin.

    ``_delivery_adapter_for`` answers exactly this shape — the provenance-less source cron, kanban
    and restored sessions deliver through — so the notice reaches the bot that received the request
    and no conversation but that one. Imported here, not at module scope: this is Mercury's only
    use of the gateway's session model.
    """
    from .platform import Platform
    from .source import SessionSource
    return SessionSource(
        platform=Platform(str(watch.get("platform") or "local")),
        chat_id=str(watch.get("chat_id") or ""),
        thread_id=watch.get("thread_id") or None,
        user_id=watch.get("user_id") or None,
        scope_id=watch.get("scope_id") or None,
        profile=watch.get("profile") or None,
    )


_ORIGIN_KEYS = ("platform", "chat_id", "thread_id", "scope_id", "user_id", "profile", "message_id")


async def _deliver_decision(runner, origin, source, decision_id, question):
    """Post one decision notice through the decision's own single-announcement claim.

    ``origin`` carries the verified destination (a bound origin row, or the subscription whose
    left join holds the watch's origin); ``source`` supplies the worker's identity and workspace.
    Returns True once posted and False when another pass already owns this decision's only notice.
    A genuine send failure is recorded and re-raised, so the caller retries (and, on the event
    path, leaves its own cursor where it is rather than skipping the event).
    """
    dispatch_id = str(source.get("id") or source.get("dispatch_id")
                      or origin.get("dispatch_id") or "")
    attempts = proxy.DISPATCHES.claim_decision_announcement(
        dispatch_id, decision_id, stale_before=time.time() - CLAIM_GRACE_SECONDS)
    if attempts is None:
        return False
    watch = {**source, **{key: origin.get(key) for key in _ORIGIN_KEYS}}
    try:
        await deliver_notice(runner, watch, decision_notice_text(source, decision_id, question))
    except Exception as error:
        if attempts >= MAX_DELIVERY_ATTEMPTS:
            proxy.DISPATCHES.retire_decision_announcement(dispatch_id, decision_id, error)
            logger.error("Mercury decision notice for dispatch %s (decision %s) was not delivered "
                         "after %d attempts: %r", dispatch_id, decision_id, attempts, error)
        else:
            proxy.DISPATCHES.release_decision_announcement(dispatch_id, decision_id, error)
            logger.warning("Mercury decision notice for dispatch %s deferred (attempt %d): %r",
                           dispatch_id, attempts, error, exc_info=True)
        raise
    proxy.DISPATCHES.mark_decision_announced(dispatch_id, decision_id)
    logger.info("Mercury decision notice for dispatch %s (decision %s) delivered to %s/%s",
                dispatch_id, decision_id, watch.get("platform"), watch.get("chat_id"))
    return True


def _ended_before_request(payload, request):
    """Whether the terminal write the registry holds predates the notification request."""
    try:
        return float(payload.get("updated") or 0) < float(request.get("created_at") or 0)
    except (TypeError, ValueError):
        return False
