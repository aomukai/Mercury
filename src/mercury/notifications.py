"""Health-check notification delivery: strict event schema, fixed templates, durable dedupe.

Control Room posts one validated health-check event to the proxy's ``/notifications``
route; this module is the gateway-side half. It re-validates the strict schema, renders
a fixed template for the severity — never the producer's own text — and delivers through
the configured Discord home channel when an adapter is connected. Delivery receipts go
into a durable JSON store so a restart never redelivers what already went out, and a
failed send is not recorded, so the caller's retry can still deliver it. Nothing here
runs a model: the gateway hands the rendered text straight to its own adapter.
"""

from __future__ import annotations

import json
import os
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

SEVERITIES = ("green", "yellow", "red")
TEMPLATES = {
    "green": "Hygieia has conducted a health check.",
    "yellow": "Hygieia has conducted a health check and found possible issues.",
    "red": "Hygieia has conducted a health check and recommends immediate action.",
}
SLUG_PATTERN = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
REPORT_ID_PATTERN = re.compile(r"[\x21-\x7e]{1,128}")
EVENT_KEYS = {"eventId", "type", "severity", "reportId", "complete"}
MAX_STORED = 512


class NotificationError(Exception):
    """A refusal carrying the HTTP status the proxy should answer with."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def validate_event(event: Any) -> dict:
    """The strict event schema Control Room ingests; anything else is a 400.

    Exact keys only, every value typed, and the same rules as the CR router: an
    incomplete health check cannot be green. The producer's report text never
    enters — only its opaque ``reportId`` travels.
    """
    if not isinstance(event, dict) or set(event) != EVENT_KEYS:
        raise NotificationError(400, "Send exactly eventId, type, severity, reportId and complete.")
    event_id = event["eventId"]
    if not isinstance(event_id, str) or not SLUG_PATTERN.fullmatch(event_id):
        raise NotificationError(400, "eventId is a lowercase slug of at most 64 characters: "
                                     "a-z, 0-9, dots, underscores and hyphens.")
    type_ = event["type"]
    if not isinstance(type_, str) or not SLUG_PATTERN.fullmatch(type_):
        raise NotificationError(400, "type is a lowercase slug of at most 64 characters: "
                                     "a-z, 0-9, dots, underscores and hyphens.")
    severity = event["severity"]
    if severity not in SEVERITIES:
        raise NotificationError(400, "Send severity as one of: green, yellow, red.")
    report_id = event["reportId"]
    if not isinstance(report_id, str) or not REPORT_ID_PATTERN.fullmatch(report_id):
        raise NotificationError(400, "A report id is 1-128 printable ASCII characters with no spaces.")
    complete = event["complete"]
    if type(complete) is not bool:
        raise NotificationError(400, "Send complete as true or false.")
    if not complete and severity == "green":
        raise NotificationError(400, "An incomplete health check cannot be green; send yellow or red.")
    return event


def render(event: dict) -> str:
    """The fixed template for the event's severity — never arbitrary content."""
    return TEMPLATES[event["severity"]]


def notification_target(entries: dict) -> Optional[dict]:
    """The configured Discord home channel, or None when no destination exists."""
    entry = entries.get("discord")
    if not isinstance(entry, dict):
        return None
    chat_id = str(entry.get("home_channel") or "").strip()
    if not chat_id:
        return None
    thread_id = str(entry.get("home_thread") or "").strip() or None
    return {"platform": "discord", "chat_id": chat_id, "thread_id": thread_id}


class NotificationStore:
    """Durable record of delivered event ids: ``{'version': 1, 'events': {...}}``.

    Written atomically (tmp + replace) like the bridges store, so a crash never
    leaves a half file, and pruned to the newest ``MAX_STORED`` deliveries. A
    thread lock guards concurrent connections inside one gateway process.
    """

    def __init__(self, path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self._data = self._load()

    def _load(self):
        try:
            raw = self.path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return {"version": 1, "events": {}}
        data = json.loads(raw)
        if (not isinstance(data, dict) or data.get("version") != 1
                or not isinstance(data.get("events"), dict)):
            raise ValueError("notifications.json is not a valid delivery store.")
        return data

    def _save(self):
        text = json.dumps(self._data, indent=2, sort_keys=True) + "\n"
        temporary = self.path.with_name(self.path.name + ".tmp")
        temporary.write_text(text, encoding="utf-8")
        os.replace(temporary, self.path)

    def seen(self, event_id: str) -> bool:
        with self._lock:
            return event_id in self._data["events"]

    def record(self, event_id: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            self._data["events"][event_id] = {"deliveredAt": now}
            events = self._data["events"]
            if len(events) > MAX_STORED:
                ordered = sorted(events.items(),
                                 key=lambda item: (item[1].get("deliveredAt") or "", item[0]))
                for stale, _ in ordered[:len(events) - MAX_STORED]:
                    del events[stale]
            self._save()


async def deliver_event(host, entries, store, event) -> dict:
    """Deliver one validated event through the Discord home channel.

    Returns ``{'ok': True, 'duplicate': bool}`` on success; a receipt already on
    file counts as a duplicate and is never resent. Raises ``NotificationError``
    when no destination is configured (503), the bridge is absent or not
    connected (502), or the send itself fails (502). A failed send is not
    recorded, so the caller's retry can still deliver it.
    """
    target = notification_target(entries)
    if target is None:
        raise NotificationError(503, "No notification destination is configured.")
    adapter = host.adapter_for_platform("discord")
    if adapter is None or not adapter.connected:
        raise NotificationError(502, "The Discord bridge is not connected.")
    if store.seen(event["eventId"]):
        return {"ok": True, "duplicate": True}
    text = render(event)
    if target["thread_id"]:
        receipt = await adapter.send(target["chat_id"], text, metadata={"thread_id": target["thread_id"]})
    else:
        receipt = await adapter.send(target["chat_id"], text)
    if not getattr(receipt, "success", False):
        raise NotificationError(502, "The Discord bridge did not confirm the message.")
    store.record(event["eventId"])
    return {"ok": True, "duplicate": False}