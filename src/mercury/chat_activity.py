"""Ephemeral display events for one Control Room simple-chat request.

The gateway owns the private socket for the lifetime of the HTTP call. The proxy
uses only the host-admitted turn ID. No prompts, receipts or credentials travel
over this channel, and an absent listener never delays a tool.
"""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
import json
import os
from pathlib import Path
import socket
from uuid import uuid4

from . import activity

# asyncio.to_thread copies the context into the blocking Control Room client.
request_id = ContextVar("chat_activity_request_id", default=None)

_LABELS = {
    "cores_list": "🧩 Listing cores",
    "lantern_worker_surfaces": "🔎 Checking workspaces",
    "lantern_worker_start": "🤝 Delegating",
    "worker_activity": "🔎 Checking the worker’s progress",
    "lantern_worker_status": "🔎 Checking progress",
    "lantern_worker_dispatches": "📋 Listing tasks",
    "lantern_worker_result": "📖 Reading worker report",
    "lantern_worker_cancel": "🛑 Requesting cancellation",
    "lantern_worker_steer": "🧭 Steering worker",
    "lantern_worker_answer_decision": "💬 Answering worker",
    "lantern_worker_notify": "🔔 Setting up notification",
    "request_local_task": "💻 Requesting local task",
    "request_history_review": "📖 Requesting history review",
    "recall_memories": "🧠 Recalling memory",
    "worker_memory_read": "🧠 Recalling memory",
    "check_search": "🔍 Checking web search",
}
_WEB = {"web_search", "web_fetch", "check_search"}
_SKILLS = {"skills_list", "skill_view", "skill_manage"}


def _directory():
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    return Path(runtime) / "mercury-activity" if runtime and hasattr(socket, "AF_UNIX") else None


def tool_started(admission, name, args):
    """Only report actual internal calls, scoped by the verified host identity."""
    if admission is None or (name not in _SKILLS and name not in _LABELS):
        return
    directory = _directory()
    if directory is None:
        return
    label = args.get("name") if name in ("skill_view", "skill_manage") else ""
    label = label[:80] if isinstance(label, str) else ""
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
            sender.setblocking(False)
            sender.sendto(json.dumps([name, label]).encode(), str(directory / admission.turn))
    except OSError:
        pass  # Non-Discord conversations have no listener.


def _line(packet):
    try:
        name, label = json.loads(packet)
    except (ValueError, TypeError):
        return None
    if not isinstance(name, str) or not isinstance(label, str):
        return None
    if name == "publicCommentary" and label.strip():
        return name, label
    if name in _LABELS:
        return name, _LABELS[name]
    if name in _SKILLS or name in _WEB:
        return name, activity.tool_line(name, label)
    return None


async def run(send, publish, initial=""):
    """Run the existing chat call once, coalescing bursts while Discord is editing."""
    directory = _directory()
    text = initial
    message_id = await publish(initial, "") if initial else ""
    turn = str(uuid4())
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    seen_web = 0
    listener = None
    pending = []
    posted = []

    def receive():
        nonlocal text, seen_web
        while True:
            try:
                event = _line(listener.recv(16384))
            except BlockingIOError:
                return
            if event:
                name, line = event
                if name == "publicCommentary":
                    pending.append(line)
                    ready.set()
                    continue
                seen_web += name in _WEB
                text = activity.compact(activity.append_line(text, line))
                ready.set()

    if directory is not None:
        try:
            directory.mkdir(mode=0o700, exist_ok=True)
            listener = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            listener.setblocking(False)
            listener.bind(str(directory / turn))
            loop.add_reader(listener, receive)
        except (OSError, NotImplementedError):
            if listener is not None:
                listener.close()
            listener = None

    token = request_id.set(turn)
    try:
        if listener is None:
            result = await asyncio.to_thread(send)
        else:
            job = asyncio.create_task(asyncio.to_thread(send))
            job.add_done_callback(lambda _: ready.set())
            last = initial
            try:
                while True:
                    await ready.wait()
                    ready.clear()
                    finished = job.done()
                    if finished:
                        receive()  # Drain packets queued just before the HTTP response.
                    while pending:
                        line = pending.pop(0)
                        if finished:
                            continue  # The complete reply will carry this update.
                        if await publish(line, ""):
                            posted.append(line)
                    if text != last:
                        last = text
                        message_id = await publish(last, message_id)
                    if finished:
                        break
                result = await job
            finally:
                job.cancel()
    finally:
        request_id.reset(token)
        if listener is not None:
            loop.remove_reader(listener)
            listener.close()
            (directory / turn).unlink(missing_ok=True)

    # Older hosts only supply web activity with the final answer.
    updated = text
    for entry in (result.get("webActivity") or [])[seen_web:]:
        if not isinstance(entry, dict):
            continue
        name = {"search": "web_search", "fetch": "web_fetch", "check": "check_search"}.get(entry.get("kind"))
        if name:
            line = _LABELS.get(name) or activity.tool_line(name, entry.get("label"))
            if entry.get("status") == "failed":
                line += " (unavailable)"
            updated = activity.append_line(updated, line)
    if updated != text:
        await publish(updated, message_id)
    if posted:
        result = dict(result, _postedCommentary=posted)
    return result
