"""What ended a Mercury turn that produced no answer, and what to tell the operator.

An ordinary chat turn is one Control Room simple-chat request
(``gateway.handle_mercury_event``). It can settle without an answer to deliver,
and the host's own record says why: an empty answer, a failed memory write, a
timeout, a refusal. Each used to collapse into one generic sentence, which is how
a real failure reached the operator with no cause.

``classify`` is the one classifier: ``for_chat`` reads a simple-chat response
body and ``for_error`` reads the ``ControlRoomError`` that ended a turn instead
of answering it. A ``TurnOutcome`` carries the kind, the sentence shown in place
of the missing answer (empty only for a turn that produced its own), and a short
sanitized detail for the log.

No text here claims an exchange was saved: each failure names its own cause and
says only what the recorded facts prove. A save is never inferred from the
absence of an error, and a host error string is redacted rather than quoted back.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

# The complete vocabulary. A new way for a turn to end is added here, never as
# another sentence inside a call site.
COMPLETE = "complete"                    # the turn produced its own answer
MISSING_ANSWER = "missing_answer"        # terminal, nothing failed, no answer text
MEMORY_FAILED = "memory_failed"          # the host recorded that the memory write failed
TIMED_OUT = "timed_out"                  # the host or the provider did not answer in time
RECORDING_FAILED = "recording_failed"    # the host answered but returned no conversation to record
UNAVAILABLE = "unavailable"              # the personal Mycelium could not be reached
REJECTED = "rejected"                    # the host refused the request
PROVIDER_FAILED = "provider_failed"
KINDS = (COMPLETE, MISSING_ANSWER, MEMORY_FAILED, TIMED_OUT, RECORDING_FAILED,
         UNAVAILABLE, REJECTED, PROVIDER_FAILED)

_MISSING_ANSWER_TEXT = (
    "I couldn't produce a reply this turn: the turn settled without any answer text. "
    "Nothing was claimed as saved.")
_MEMORY_FAILED_TEXT = (
    "I couldn't produce a reply this turn, and the exchange could not be recorded in memory. "
    "Nothing was saved.")
_MEMORY_FAILED_ANSWERED_TEXT = (
    "This exchange could not be recorded in memory. Nothing was saved.")

# Credential shapes a host error string can carry. The classifier's text is shown
# to the operator, so a token is redacted rather than quoted back.
_BEARER = re.compile(r"(?i)\b(bearer|basic)\s+\S+")
_ASSIGNED = re.compile(
    r"(?i)\b(api[-_ ]?key|token|secret|password|credential|authorization)\b\s*[:=]\s*\S+")
_SPACE = re.compile(r"\s+")


def _redact(message: str) -> str:
    """One bounded line with credential shapes removed: never a provider body."""
    text = _SPACE.sub(" ", str(message or "")).strip()
    text = _BEARER.sub(r"\1 [redacted]", text)
    text = _ASSIGNED.sub(r"\1 [redacted]", text)
    return text[:300]


@dataclass(frozen=True)
class TurnOutcome:
    """One classified ending: its kind, the sentence to show, and a log detail."""

    kind: str
    text: str          # shown in place of a missing answer; empty for COMPLETE
    detail: str = ""

    def diagnostic(self) -> str:
        """One log line naming the kind and its sanitized cause, never the answer text."""
        return f"kind={self.kind} detail={self.detail or '-'}"


def classify(*, answer: str = "", status: int = 0,
             memory_failed: bool = False,
             message: str = "") -> TurnOutcome:
    """Classify one turn from the facts its own host recorded.

    ``answer`` is the text the turn produced (empty when it produced none),
    ``status`` the HTTP status of the ``ControlRoomError`` that ended the turn
    instead of answering it, ``memory_failed`` the host's record that a memory
    write failed, and ``message`` that error's own text.
    """
    answer = str(answer or "")
    status = int(status or 0)
    error_text = _redact(message)

    # A turn that raised ended before any answer existed: the status says which
    # failure it was, and none of them is the same as another.
    if status:
        detail = f"status {status}"
        if "completion provider" in error_text.lower():
            if "timed out" in error_text.lower():
                return TurnOutcome(TIMED_OUT, "The model provider timed out before I received an answer.", detail)
            return TurnOutcome(PROVIDER_FAILED,
                               f"The model provider failed. {error_text} Nothing was confirmed saved.",
                               detail)
        if status == 413:
            return TurnOutcome(REJECTED, error_text or "Please send smaller attachments.", detail)
        if status == 400:
            return TurnOutcome(REJECTED, f"I can't run this chat turn: {error_text}",
                               detail)
        if status in (408, 504):
            return TurnOutcome(
                TIMED_OUT,
                "The personal Mycelium did not answer this turn in time (a provider or host "
                f"timeout). Nothing was claimed as saved. ({error_text})", detail)
        if status == 502:
            return TurnOutcome(
                RECORDING_FAILED,
                "The personal Mycelium answered, but did not return this turn's conversation, "
                f"so the exchange could not be recorded. Nothing was saved. ({error_text})",
                detail)
        return TurnOutcome(
            UNAVAILABLE,
            "My personal Mycelium is unavailable right now, so I can't answer with "
            f"memory-backed conversation. Nothing was saved. ({error_text})", detail)

    if memory_failed:
        text = _MEMORY_FAILED_ANSWERED_TEXT if answer.strip() else _MEMORY_FAILED_TEXT
        return TurnOutcome(MEMORY_FAILED, text, "memory recording failed")
    if answer.strip():
        return TurnOutcome(COMPLETE, "", "answer present")
    return TurnOutcome(MISSING_ANSWER, _MISSING_ANSWER_TEXT, "no answer text")


def for_chat(result) -> TurnOutcome:
    """Classify one simple-chat response body (the card turn path).

    ``memoryWarning`` is the host's own record that this turn's memory write
    failed; it is the only memory evidence a simple-chat body carries.
    """
    return classify(answer=str(result.get("reply") or ""),
                    memory_failed=bool(result.get("memoryWarning")))


def for_error(error) -> TurnOutcome:
    """Classify the Control Room error that ended a turn instead of answering it."""
    return classify(status=getattr(error, "status", 0) or 0, message=str(error))
