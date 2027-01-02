"""Gateway-side MCP policy and adapters to Mercury's existing services."""

import asyncio
import json
import os
import re
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from .bridges import Refused
from .control_room import ControlRoomClient
from .skills import SECRET_RE

# Capability, description, required strings, optional strings.
TOOLS = {
    "mercury_activity": ("activity", "Read personal active tasks, decisions and recent native results.", (), ()),
    "consult_mercury": ("chat", "Consult the personal mind without worker dispatch. May save memories.",
                        ("message",), ("thread",)),
    "recall": ("recall", "Search personal Mycelium. Omit query for recent memories.", (), ("query",)),
    "remember": ("remember", "Save a durable personal memory with the user's permission.", ("text",), ()),
    "list_skills": ("skills", "List Mercury skills.", (), ("category",)),
    "read_skill": ("skills", "Read a named Mercury skill.", ("name",), ()),
    "search_history": ("history", "Search personal chat text. Omit query for recent chats.", (), ("query",)),
    "read_conversation": (
        "history",
        "Read up to 30 recent messages using a search_history ID.",
        ("conversation_id",),
        (),
    ),
    "dispatch": (
        "tasks",
        "Start Control Room work. Choose ide or workbench. IDE requires a granted workspace name or ID.",
        ("message", "surface"),
        ("workspace",),
    ),
    "status": ("tasks", "Get dispatch status and result by ID.", ("dispatch_id",), ()),
    "steer": ("tasks", "Steer an active IDE dispatch.", ("dispatch_id", "message"), ()),
    "cancel": ("tasks", "Cancel an active dispatch.", ("dispatch_id",), ()),
    "ask_mercury": (
        "chat",
        "Ask Mercury via the selected chat core. May store memories and use tools. Omit thread for a new chat.",
        ("message",),
        ("thread",),
    ),
}
GROUPS = sorted({spec[0] for spec in TOOLS.values()})


def schema(name):
    _, description, required, optional = TOOLS[name]
    props = {key: dict(type="string", maxLength=12000) for key in required + optional}
    if "surface" in props:
        props["surface"]["enum"] = ["ide", "workbench"]
    return dict(
        name=name,
        description=description,
        inputSchema=dict(
            type="object", properties=props, required=list(required), additionalProperties=False
        ),
    )


def history(root, mind, args):
    path = Path(root) / "simple-chat.sqlite3"
    if not path.exists():
        return {"conversations": []}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        if "conversation_id" in args:
            rows = db.execute(
                """SELECT role,substr(body,1,12000) AS text,created
              FROM simple_chat_turns WHERE scope=? AND preset=? ORDER BY seq DESC LIMIT 30""",
                (mind, args["conversation_id"]),
            ).fetchall()
            return {"messages": [dict(row) for row in reversed(rows)]}
        rows = db.execute(
            """SELECT preset AS conversation_id,max(created) AS updated,
              substr(body,1,240) AS excerpt FROM simple_chat_turns
              WHERE scope=? AND instr(lower(body),lower(?))>0 GROUP BY preset ORDER BY updated DESC LIMIT 20""",
            (mind, args.get("query", "")),
        )
        return {"conversations": [dict(row) for row in rows]}


def execute(config, name, args):
    from . import proxy

    if name in ("mercury_activity", "recall", "remember", "search_history", "read_conversation"):
        client = ControlRoomClient(config["personal_root"], port=config["personal_port"])
        personal = client.personal_ai()
        if not personal:
            raise Refused("Mercury has no personal mind.")
        mind = personal["id"]
        if name == "mercury_activity":
            report = proxy.mind_activity(client, mind)
            if report.get("error"):
                raise Refused("Personal activity is unavailable.")
            return {"mind": personal.get("name"), **report}
        if name == "recall":
            rows = client.worker_memory(mind, args.get("query", ""), limit=12)["memories"]
            return {"memories": [{k: row.get(k) for k in ("id", "createdAt", "text")} for row in rows]}
        if name == "remember":
            saved = client.request("POST", f"/api/mycelia/{mind}/memories", {"text": args["text"]})
            return {"id": saved["id"], "saved": True}
        return history(config["personal_root"], mind, args)
    if name in ("ask_mercury", "consult_mercury"):
        from uuid import uuid4
        from .gateway import MercuryChat

        thread = args.get("thread") or uuid4().hex
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", thread):
            raise Refused("Use a short alphanumeric thread name.")
        channel, message = "mcp", args["message"]
        if name == "consult_mercury":
            channel, message = "consult", proxy.CONSULT_PREFIX + message
        reply = MercuryChat(config=config).send(channel + "|" + thread + "||operator", message)
        return {"thread": thread, "reply": reply["reply"]}
    functions = dict(
        list_skills=proxy.skills_list,
        read_skill=proxy.skill_view,
        dispatch=proxy.lantern_start,
        status=proxy.lantern_status,
        steer=proxy.lantern_steer,
        cancel=proxy.lantern_cancel,
    )
    if "dispatch_id" in args and not re.fullmatch("[a-f0-9]{32}", args["dispatch_id"]):
        raise Refused("Supply a full Mercury dispatch ID.")
    if name == "dispatch" and args.get("surface") == "ide" and not args.get("workspace", "").strip():
        raise Refused("Specify a granted workspace name or ID for IDE tasks.")
    result = functions[name](**args)
    if name == "read_skill":
        result.pop("path", None)
    if result.get("error") and not result.get("status"):
        raise Refused(
            "Mercury refused the operation. Check the supplied name, target, ID and core availability."
        )
    return result


class Access:
    def __init__(self, gateway):
        self.gateway = gateway
        self.path = gateway.root / "mcp.json"
        self.permissions = ["recall"]
        if self.path.exists():
            self.permissions = json.loads(self.path.read_text())["permissions"]
        self.chat_lock = asyncio.Lock()

    def summary(self):
        return dict(
            permissions=self.permissions,
            groups=GROUPS,
            command=sys.executable,
            args=["-I", "-m", "mercury.mcp_server", str(self.gateway.root)],
        )

    def configure(self, settings):
        groups = settings.get("permissions") if isinstance(settings, dict) else None
        if not isinstance(groups, list) or any(g not in GROUPS for g in groups):
            raise Refused("Unknown MCP permission.")
        tmp = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False) as f:
                tmp = Path(f.name)
                f.write(json.dumps({"permissions": groups}).encode())
                f.flush()
                os.fsync(f.fileno())
            # Close the temp file before replacing it: Windows cannot rename an open file.
            os.replace(tmp, self.path)
        finally:
            if tmp is not None:
                tmp.unlink(missing_ok=True)
        self.permissions = groups
        return self.summary()

    async def handle(self, body):
        if body["action"] == "mcp_list":
            return {"tools": [schema(k) for k, v in TOOLS.items() if v[0] in self.permissions]}
        name, args = body.get("name"), body.get("arguments")
        if name not in TOOLS or TOOLS[name][0] not in self.permissions:
            raise Refused("Tool disabled in Mercury Options.")
        _, _, required, optional = TOOLS[name]
        if (
            not isinstance(args, dict)
            or set(args) - set(required + optional)
            or any(not isinstance(v, str) or len(v) > 12000 for v in args.values())
            or any(not args.get(k, "").strip() for k in required)
        ):
            raise Refused("Invalid tool arguments.")
        if name in ("ask_mercury", "consult_mercury") and self.chat_lock.locked():
            raise Refused("Mercury is already answering an MCP chat. Try again shortly.")
        try:
            if name in ("ask_mercury", "consult_mercury"):
                async with self.chat_lock:
                    result = await asyncio.to_thread(execute, self.gateway.host.config, name, args)
            else:
                result = await asyncio.to_thread(execute, self.gateway.host.config, name, args)
        except Refused:
            raise
        except Exception:
            raise Refused(
                "Mercury operation failed. Check the personal host, selected core and service availability."
            ) from None
        from .identity import configured_bearer

        secrets = [configured_bearer()] + [
            row.get(k) for row in self.gateway.entries.values() for k in ("token", "app_token")
        ]

        def clean(value):
            if isinstance(value, dict):
                return {
                    k: clean(v)
                    for k, v in value.items()
                    if k.lower() not in ("token", "authorization", "api_key", "password")
                }
            if isinstance(value, list):
                return [clean(v) for v in value]
            if isinstance(value, str):
                for secret in secrets:
                    if secret:
                        value = value.replace(secret, "[redacted]")
                return SECRET_RE.sub("[redacted]", value)[:30000]
            return value

        return clean(result)
