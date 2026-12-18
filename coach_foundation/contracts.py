"""Pure request/response contracts for a *future* Kiarolabs coach.

No IO, SQL, external model calls, session verification or live routing.
The caller MUST independently authenticate student and lesson access.
"""
from dataclasses import dataclass
from enum import Enum


class Subject(str, Enum):
    SPELLING = "spelling"
    SYNONYMS = "synonyms"
    MATHS = "maths"
    NVR = "nvr"
    GRAMMAR = "grammar"
    COMPREHENSION = "comprehension"


class Mode(str, Enum):
    HINT = "hint"
    EXPLAIN = "explain"
    MISTAKE = "mistake"


@dataclass(frozen=True)
class CoachContext:
    subject: Subject
    lesson_id: str
    question_id: str
    mode: Mode
    verified_context: str
    authoritative_grading_available: bool = False
    visual_evidence_available: bool = False


@dataclass(frozen=True)
class CoachReply:
    mode: Mode
    source_question_id: str
    message: str
    follow_up_question: str = ""
    refusal_reason: str = ""


def validate_context(context: CoachContext) -> None:
    """Reject obviously incomplete contexts; NOT an authorisation check."""
    if not isinstance(context.subject, Subject):
        raise ValueError("subject must be a supported module")
    if not isinstance(context.mode, Mode):
        raise ValueError("unsupported coaching mode")
    if not context.lesson_id or not context.question_id:
        raise ValueError("verified lesson and question identifiers required")
    if not context.verified_context.strip() or len(context.verified_context) > 4000:
        raise ValueError("bounded verified question context required")
    if context.mode == Mode.MISTAKE and not context.authoritative_grading_available:
        raise ValueError("mistake coaching requires authoritative grading")
    if context.subject == Subject.NVR and not context.visual_evidence_available:
        raise ValueError("NVR requires validated visual evidence")


def validate_reply(context: CoachContext, reply: CoachReply) -> None:
    """Check minimal response shape; semantic safety needs independent evaluation."""
    validate_context(context)
    if reply.mode != context.mode or reply.source_question_id != context.question_id:
        raise ValueError("reply must match selected question and mode")
    if not reply.message.strip() or len(reply.message) > 1200:
        raise ValueError("short nonempty coaching message required")
    if len(reply.follow_up_question) > 240:
        raise ValueError("follow-up question too long")
    if len(reply.refusal_reason) > 120:
        raise ValueError("refusal reason too long")
