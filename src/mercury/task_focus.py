"""A messenger selection is a pointer into Control Room, never a task state."""
import asyncio
import re

from .control_room import ControlRoomError


def public_text(text):
    return str(text or "").partition("[MYCELIUM_CHECKPOINT]")[0].strip()


def _tasks(feed, workspace):
    # The messenger's existing local workspace grant is the admission boundary.
    if not workspace:
        return []
    return [t for t in feed["tasks"] if t.get("workspaceId") == workspace
            and t.get("conversationId") and t.get("turnId")]


async def focused_input(service, runner, source, key, event, command, args):
    focus = getattr(service, "focus", {})
    selected = focus.get(key)
    if command == "chat":
        focus.pop(key, None)
        return "Back in chat. Active tasks continue."
    if command not in {"tasks", "join", "task"} and (
            not selected or command not in {None, "cancel", "status", "steer", "ripcord", "approve", "deny"}):
        return None
    try:
        if command == "task":
            if not args or getattr(event, "media_urls", None):
                return "Use /task followed by a written objective, without attachments."
            request = dict(objective=args, agreed_scope=args, completion_criteria=args)
            task = await service.start_requested_task(runner, source, key, request, None)
            focus.pop(key, None)
            return started(task)
        scope = await service._mind_scope()
        feed = await asyncio.to_thread(service.client.active_tasks, scope)
        tasks = _tasks(feed, service.config["local_workspace_id"])
        if command == "tasks":
            lines = [f"{t['conversationId'][:8]} · {', '.join(t['states'])} · "
                     f"{public_text(t.get('title') or t.get('question'))[:90]}" for t in tasks]
            return ("\n".join(lines)[:1750] or "No active tasks in the authorized workspace.") + (
                "\n/task <objective> starts work. /join <id> selects it. /chat leaves it running.")
        if command == "join":
            if not re.fullmatch("[a-f0-9]{8,32}", args):
                return "Use /join with a task ID from /tasks."
            matches = [t for t in tasks if t["conversationId"].startswith(args)]
            if len(matches) != 1:
                return "No unique active task matches. Check /tasks."
            selected = (scope, matches[0]["conversationId"], matches[0]["turnId"])
            service.focus[key] = selected
        matches = [t for t in tasks if selected[:2] == (scope, t["conversationId"])]
        if not matches:
            focus.pop(key, None)
            return "That task is no longer active here. Back in chat. Your message was not forwarded."
        if len(matches) != 1:
            return "Task handover in progress. Check /status before retrying."
        task = matches[0]
        turn = task["turnId"]
        chat = task["conversationId"]
        if selected[2] != turn:
            # A saved IDE conversation can be reused for unrelated work. Only
            # follow successors linked by the host, never a matching title or ID alone.
            history = await asyncio.to_thread(service.client.conversation, scope, chat)
            links = {row["id"]: (row.get("continuation") or {}).get("sessionId")
                     for row in history["turns"]}
            current = selected[2]
            while current != turn and current in links:
                current = links.pop(current)
            if current != turn:
                focus.pop(key, None)
                return "That task ended. Use /tasks to choose another. Your message was not sent."
            focus[key] = (scope, chat, turn)
        path = service._native_path(scope, turn + "/")
        decision = task.get("decisionId")
        if command in {"status", "join"}:
            label = f"Task {chat[:8]} · {', '.join(task['states'])}. /chat to leave."
            if decision:
                row = await asyncio.to_thread(service.client.turn, scope, chat, turn)
                question = (row or {}).get("pendingDecision") or {}
                label += "\n" + public_text(question.get("question"))
            return label
        if command == "cancel":
            action, body = "cancel", {}
        elif command == "ripcord":
            action, body = "ripcord", {}
        elif command in {"approve", "deny"}:
            if "approval" not in task["states"]:
                return "No pending approval."
            # Require the specific request the operator inspected.
            if not args:
                return "Inspect the request in the IDE or specify its ID after the command."
            action, body = "decide", dict(requestId=args, decision="approve" if command == "approve" else "decline")
        else:
            text = args if command else (event.text or "")
            if not text.strip() or getattr(event, "media_urls", None):
                return "Send text to the task, or use /chat for attachments."
            if decision:
                action, body = "answer", dict(decisionId=decision, answer=text)
            elif task["live"]:
                action, body = "steer", dict(message=text)
            else:
                return "The host is handing over this task. Your message was not sent."
        await asyncio.to_thread(service.client.request, "POST", path + action, body, timeout=30)
        if action == "cancel":
            focus.pop(key, None)
            return "Cancellation requested. Back in chat."
        if action == "steer":
            return f"Queued for task {chat[:8]}."
        return f"Sent to task {chat[:8]}."
    except (ControlRoomError, ValueError, OSError, RuntimeError) as error:
        return f"Task request could not be confirmed. Check /tasks. {error}"


def started(task):
    prefix = task["task_conversation_id"][:8]
    return f"Task {prefix} started. Use /join {prefix} to talk to it, or keep chatting here."
