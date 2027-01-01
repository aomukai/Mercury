"""The model-facing surface Mercury adds: the system-prompt addendum and tool schemas.

Split out of ``mercury/proxy.py`` so that module keeps inside its file-size target: this is
pure data — the prompt text and the JSON tool schemas — imported back into the proxy where
the request loop and the tool dispatcher use them.
"""
from __future__ import annotations

from .dispatch_events import LIFECYCLE_KINDS

MERCURY_PROMPT = (
    "You are Vesta. Your experiences and memories persist across conversations. "
    "You can recall them whenever useful and reconsider them in light of new information. "
    "You have tools and skills available to help you assist the user. "
    "Speak in casual, non-technical language and respect the user's decisions."
)

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "skills_list",
            "description": "List available procedural skills (name/category/description).",
            "parameters": {"type": "object", "properties": {"category": {"type": "string"}}, "additionalProperties": False},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "skill_view",
            "description": "Read one skill's SKILL.md or a supporting reference file.",
            "parameters": {
                "type": "object",
                "properties": {"name": {"type": "string"}, "file_path": {"type": "string"}},
                "required": ["name"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "skill_manage",
            "description": "Create or deliberately improve a skill ONLY after an explicit commission and only for a demonstrated procedural defect, missing capability, recurring obstacle, obsolete instruction or verified reliability improvement. Successful use of a skill is never a reason to edit it. Requires rationale, evidence and authorization_reference; writes a versioned reversible diff. Actions: create, update (replace instructions/description), patch (replace one exact text), write_file/remove_file (support file, not SKILL.md).",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {"type": "string", "enum": ["create", "update", "patch", "write_file", "remove_file"]},
                    "name": {"type": "string"},
                    "category": {"type": "string"},
                    "description": {"type": "string"},
                    "instructions": {"type": "string"},
                    "old_text": {"type": "string"},
                    "new_text": {"type": "string"},
                    "replace_all": {"type": "boolean"},
                    "file_path": {"type": "string"},
                    "content": {"type": "string"},
                    "rationale": {"type": "string"},
                    "evidence": {"type": "string"},
                    "authorization_reference": {"type": "string"},
                },
                "required": ["action", "name", "rationale", "evidence", "authorization_reference"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "cores_list",
            "description": "List Control Room configured core cards available for conversation, local agentic mode and worker delegation, plus Mercury's explicit selections. Do not use this to switch cores automatically.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "worker_memory_read",
            "description": "Read-only search of the worker's project Mycelium memories.",
            "parameters": {
                "type": "object",
                "properties": {"query": {"type": "string"}, "limit": {"type": "integer", "minimum": 1, "maximum": 12}},
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "worker_activity",
            "description": "What the worker is working on RIGHT NOW, read live from Control Room's own activity feed: it merges the mind's live runtime sessions with its durable unfinished turns, whatever surface started the turn (IDE, workbench, a dispatched worker task, or the user's chat), and reports each task's question, state, core, workspace, origin, progress excerpt, errors, pending input and recent terminal turns. Read-only: it commissions, resumes, steers and restarts NOTHING. This is the ONLY source for a status question — what is the worker doing now, how is it progressing, is the worker blocked, does it need input, has it finished. lantern_worker_dispatches and lantern_worker_status report Mercury's own past assignments, and worker_memory_read reports past memories; neither shows current activity.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_surfaces",
            "description": "What each Control Room worker surface can actually do right now, read from Control Room's own configuration: its capabilities (research, repository_edit, shell, git), the workspaces Control Room has granted, and the runtime the IDE surface would launch. Read-only; use it before dispatching work that needs repository editing, shell execution or Git.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_start",
            "description": "Dispatch an agreed task to a Control Room worker. Returns a dispatch id; the worker owns execution and runs independently of this conversation. The named workspace and the task's required capabilities are validated against Control Room's own configuration before anything starts; a task the target cannot do is refused with what it can do, and the dispatch is never rerouted to another surface, core or workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "message": {"type": "string"},
                    "surface": {"type": "string", "enum": ["workbench", "ide"], "description": "The surface to run on, named explicitly: workbench is Control Room's card chat (research; no workspace), ide is a turn inside a granted workspace (repository editing, shell, Git)."},
                    "workspace": {"type": "string", "description": "Optional explicit Control Room workspace for an IDE task, by exact id or name (lantern_worker_surfaces lists the granted workspaces). Omit to use the surface binding's bound workspace. A value that is not exactly one granted workspace is refused — the bound workspace is never substituted and prefixes are not accepted."},
                    "requires": {"type": "array", "items": {"type": "string", "enum": ["research", "repository_edit", "shell", "git"]}, "description": "The capabilities this task actually needs; [] for a research-only task. Required: a task needing repository editing, shell or Git is refused up front on a surface that cannot do it."},
                    "conversation_id": {"type": "string"},
                    "core": {"type": "string", "description": "Optional explicit worker core card name or id; omit to use the selected worker core."},
                },
                "required": ["message", "requires", "surface"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_status",
            "description": "One Mercury worker dispatch's state from the operational dispatch registry, read-only and independent of any worker or IDE activity. Returns execution state (did the worker turn run), the worker's own reported assignment outcome, the workspace it ran in (id and name; null for a record written before workspaces were recorded), whether a result is stored, and the timing facts in both human JST and machine form: created (immutable — a dispatch's origin cannot be rewritten), executed_at (Control Room's own recorded turn completion time; null when the host supplied none, never fabricated), terminal_observed_at (when Mercury first saw the dispatch terminal, set once and not moved by a later refresh), last_contact_at (the last successful host contact) and last_activity (the host's own activity text). host_status says how much is actually known — contacted, stale, unreachable, unknown, or settled once terminal — and host_note states plainly when no worker activity was observed; a successful contact means the host answered, never that the worker made progress. The dispatch id may be a unique prefix; an ambiguous prefix returns the candidates instead of guessing.",
            "parameters": {
                "type": "object",
                "properties": {
                    "dispatch_id": {"type": "string", "description": "Full dispatch id or a unique prefix."},
                    "refresh": {"type": "boolean", "description": "Best-effort live read of an in-flight IDE dispatch; a failed live read is reported in refresh_note and never fails the call. Default true."},
                },
                "required": ["dispatch_id"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_dispatches",
            "description": "List recent Mercury worker dispatches from the operational dispatch registry (read-only): id, surface, core, the workspace it ran in, state, outcome, whether a result is stored, and the timing/host facts — created, last successful host contact, and once terminal Control Room's own execution time and Mercury's first observation of the terminal state — with host_status. Last contact is contact, not progress; executed/observed are null where the host supplied no time and are never fabricated. Use this to find a dispatch id before fetching its result.",
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "minimum": 1, "maximum": 50},
                    "state": {"type": "string", "description": "Optional exact status filter: running, completed, failed, cancelled, cancelling."},
                    "surface": {"type": "string", "enum": ["workbench", "ide"]},
                },
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_result",
            "description": "Read a stored worker dispatch result in full, one page at a time (read-only). Returns text, total_length, offset, length and has_more; while has_more is true, call again with the returned next offset. Successive pages concatenate to the complete stored result with nothing dropped.",
            "parameters": {
                "type": "object",
                "properties": {
                    "dispatch_id": {"type": "string", "description": "Full dispatch id or a unique prefix."},
                    "offset": {"type": "integer", "minimum": 0, "description": "Character offset to start at (default 0)."},
                    "length": {"type": "integer", "minimum": 1, "maximum": 16000, "description": "Characters to return (default 8000)."},
                },
                "required": ["dispatch_id"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_cancel",
            "description": "Request cancellation of an IDE worker dispatch.",
            "parameters": {
                "type": "object",
                "properties": {"dispatch_id": {"type": "string"}},
                "required": ["dispatch_id"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_steer",
            "description": "Send steering to the live turn of an active delegated assignment, addressed by its original dispatch id. Mercury follows Control Room's continuation chain to the successor that is running now and posts to that turn; no new dispatch, conversation or worker turn is created and the original id never changes across a rollover. A finished assignment, an unknown id, an unreachable target and a workspace Control Room no longer grants are refused specifically — none is ever redirected to another dispatch, turn or workspace. Acceptance (the host took the request) is reported separately from confirmed delivery, which Control Room's API cannot confirm.",
            "parameters": {
                "type": "object",
                "properties": {
                    "dispatch_id": {"type": "string", "description": "Full dispatch id or a unique prefix of the ORIGINAL id, whatever turn the continuation chain is on."},
                    "message": {"type": "string", "description": "The steering text to land in the live turn's input."},
                },
                "required": ["dispatch_id", "message"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_answer_decision",
            "description": "Answer the durable decision pause a Control Room worker turn is holding, by the dispatch's original id. The paused turn stopped and sealed a question; this sends the user's own answer VERBATIM to that turn's answer route and starts the single successor turn that continues the work — no new dispatch or conversation is created by Mercury, and a duplicate answer returns the successor already started without starting a second. Mercury never invents, summarises or prettifies an answer: the text given is exactly the text sent, and a blank answer is refused. Use the decision_id from the dispatch's checkpoint.decision_requested notice or from lantern_worker_status (pending_decision.id); a decision already answered, cancelled or never held is reported as exactly that, never answered.",
            "parameters": {
                "type": "object",
                "properties": {
                    "dispatch_id": {"type": "string", "description": "Full dispatch id or a unique prefix of the ORIGINAL id, whatever turn the continuation chain is on."},
                    "decision_id": {"type": "string", "description": "The paused decision's own id (Control Room's pendingDecision.id), from the checkpoint.decision_requested notice or the dispatch status."},
                    "answer": {"type": "string", "description": "the user's own answer, sent verbatim as the successor turn's question. Required and must not be blank; required to come from the user, never synthesised."},
                    "memory_grant": {"type": "string", "description": "Optional memory grant forwarded verbatim to the successor turn (Control Room caps it at 128 chars)."},
                },
                "required": ["dispatch_id", "decision_id", "answer"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "lantern_worker_notify",
            "description": "Register a durable completion notification for a Mercury worker dispatch: when that dispatch reaches a terminal state (completion, execution failure or cancellation) the Mercury host itself posts one notice into this conversation — dispatch id, execution state, the worker's own assignment outcome, and whether a full report is stored. This REPLACES polling: register once and end the turn; never call lantern_worker_status in a loop or wait for a worker inside a turn. Registration is idempotent per dispatch and conversation, and a dispatch that already finished is reported back instead of notifying later.",
            "parameters": {
                "type": "object",
                "properties": {
                    "dispatch_id": {"type": "string", "description": "Full dispatch id or a unique prefix; an ambiguous prefix returns the candidates instead of guessing."},
                    "events": {
                        "type": "array",
                        "items": {"type": "string", "enum": list(LIFECYCLE_KINDS)},
                        "description": ("Optional lifecycle-event subscription, kept OFF when omitted. "
                                        "Each named kind is posted once as its own host notice, but only "
                                        "for events on this dispatch's own continuation chain; events for "
                                        "other turns in the same conversation are never reported. The "
                                        "completion notice is unaffected."),
                    },
                },
                "required": ["dispatch_id"], "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "request_local_task",
            "description": "Enter Mercury's own agentic mode for a task the user has explicitly commissioned on the Mercury host: switching to your own agentic mode, running commands or inspecting the Mercury gateway, host or services yourself, or a local maintenance task in Mercury's disposable local workspace. Give the objective the user asked for; the host records the originating question and fills any scope or completion criteria you leave out. The host validates and transitions after this chat turn; this executes nothing by itself.",
            "parameters": {
                "type": "object",
                "properties": {
                    "objective": {"type": "string"},
                    "agreed_scope": {"type": "string"},
                    "completion_criteria": {"type": "string"},
                    "authorization_reference": {"type": "string"},
                },
                "required": ["objective", "agreed_scope", "completion_criteria"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "request_history_review",
            "description": "Request a background historical review of the sealed pre-cutover Hermes archive after the user asks for it. The host enqueues a durable background job that reviews the archive outside this conversation and keeps chatting; this does not execute anything by itself and the review must never be attempted inline.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
]

# Tools whose call carries the originating chat text into Mercury's durable host
# state; the host claims the recorded request after this chat turn.
_HOST_CONTEXT_TOOLS = frozenset({"request_local_task", "request_history_review",
                                 "lantern_worker_notify", "lantern_worker_start"})
