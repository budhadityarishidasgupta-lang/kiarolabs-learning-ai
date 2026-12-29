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


def _identifier(value: object) -> bool:
    return type(value) is str and bool(value.strip()) and value == value.strip() and len(value) <= 128


def validate_context(context: CoachContext) -> None:
    """Validate the typed envelope, not authenticity or authorisation of evidence."""
    if type(context) is not CoachContext:
        raise ValueError("typed coaching context required")
    if not isinstance(context.subject, Subject):
        raise ValueError("subject must be a supported module")
    if not isinstance(context.mode, Mode):
        raise ValueError("unsupported coaching mode")
    if not _identifier(context.lesson_id) or not _identifier(context.question_id):
        raise ValueError("verified lesson and question identifiers required")
    if (type(context.verified_context) is not str or not context.verified_context.strip()
            or len(context.verified_context) > 4000):
        raise ValueError("bounded verified question context required")
    # Python truthiness would accept strings such as "false", 1, or nonempty
    # containers as proof of grading/visual evidence. Reject these for every
    # mode, including pre-grade contexts. A Boolean True is still NOT proof:
    # only a trusted server may derive it from verified evidence.
    if (type(context.authoritative_grading_available) is not bool
            or type(context.visual_evidence_available) is not bool):
        raise ValueError("explicit Boolean evidence flags required")
    if context.mode is Mode.MISTAKE and context.authoritative_grading_available is not True:
        raise ValueError("mistake coaching requires authoritative grading")
    if context.subject is Subject.NVR and context.visual_evidence_available is not True:
        raise ValueError("NVR requires validated visual evidence")


def validate_reply(context: CoachContext, reply: CoachReply) -> None:
    """Check minimal response shape; semantic safety needs independent evaluation."""
    validate_context(context)
    if type(reply) is not CoachReply:
        raise ValueError("typed coaching reply required")
    if (reply.mode is not context.mode or type(reply.source_question_id) is not str
            or reply.source_question_id != context.question_id):
        raise ValueError("reply must match selected question and mode")
    if any(type(value) is not str for value in (
        reply.message, reply.follow_up_question, reply.refusal_reason
    )):
        raise ValueError("coaching reply text fields must be strings")
    if not reply.message.strip() or len(reply.message) > 1200:
        raise ValueError("short nonempty coaching message required")
    if len(reply.follow_up_question) > 240:
        raise ValueError("follow-up question too long")
    if len(reply.refusal_reason) > 120:
        raise ValueError("refusal reason too long")
