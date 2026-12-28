"""Offline UAT-only boundary for selecting a single learner's fixture context.

Only a future trusted server may supply the authorization callback and enable
switch. The callback must independently authenticate a STUDENT, verify its
current entitlement and exact subject/lesson/question/mode. It must not be
constructed from a client role label, model response or user-supplied boolean.
This is not a token validator, login implementation, or live route.

No model calls, database access, attempts or persistence. No answer key,
source explanation or example is returned in the pre-grade context.
"""
from collections.abc import Callable
import unicodedata

from coach_foundation.contracts import CoachContext, Mode, Subject, validate_context
from coach_foundation.uat_curriculum import CurriculumItem, load_recovered_lesson


class StudentContextDenied(PermissionError):
    """No authorized context for the selected request."""


def _identifier(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= 128 and bool(value.strip()) and value == value.strip()


def _normalized(value: str) -> str:
    return unicodedata.normalize("NFKC", value).casefold()


def _safe_hint(item: CurriculumItem) -> str | None:
    # Conservative lexical filter: do not expose a source hint containing the
    # correct answer. This is not semantic safety or a model-response check.
    if item.hint and _normalized(item.answer) not in _normalized(item.hint):
        return item.hint
    return None


def _pregrade_text(subject: Subject, item: CurriculumItem) -> str:
    if subject is Subject.SPELLING:
        # The source "word" is the hidden spelling answer.
        lines = ["Spelling practice: use only the verified clue."]
    elif subject is Subject.SYNONYMS:
        lines = ["Find a synonym for: " + item.source_text]
    elif subject is Subject.MATHS:
        lines = ["Question: " + item.source_text]
    elif subject is Subject.GRAMMAR:
        # These options are already the question's visible choices. Keep all
        # options equally labelled; do not identify a correct option.
        lines = ["Question: " + item.source_text, "Unmarked choices:"]
        lines.extend(f"{letter}. {option}" for letter, option in zip("ABCD", item.options))
    else:
        raise StudentContextDenied("verified subject context unavailable")
    hint = _safe_hint(item)
    if hint:
        lines.append("Curriculum clue: " + hint)
    else:
        lines.append("No verified non-answer clue is available.")
    return "\n".join(lines)


def _require_current_student(
    subject: Subject, lesson_id: str, question_id: str, mode: Mode,
    authorize: Callable[[Subject, str, str, Mode], bool] | None,
) -> None:
    if not callable(authorize):
        raise StudentContextDenied("trusted student authorization required")
    try:
        allowed = authorize(subject, lesson_id, question_id, mode)
    except Exception:
        # Do not expose verifier errors, which may contain sensitive details.
        raise StudentContextDenied("student authorization unavailable") from None
    if allowed is not True:
        raise StudentContextDenied("student scope denied")


def _authorized_student_material(
    subject: Subject, lesson_id: str, question_id: str, mode: Mode,
    *, authorize: Callable[[Subject, str, str, Mode], bool] | None = None,
    enabled: bool = False,
) -> tuple[CoachContext, CurriculumItem]:
    """Resolve one exact authorized fixture row for internal context and output checks.

    No authoritative grading integration has been verified; MISTAKE remains
    disabled. A successful authorization decision here is not UAT readiness.
    """
    if enabled is not True:
        raise StudentContextDenied("UAT context disabled")
    if (
        not isinstance(subject, Subject)
        or subject not in (Subject.SPELLING, Subject.SYNONYMS, Subject.MATHS, Subject.GRAMMAR)
        or not _identifier(lesson_id)
        or not _identifier(question_id)
        or not isinstance(mode, Mode)
        or mode not in (Mode.HINT, Mode.EXPLAIN)
    ):
        raise StudentContextDenied("verified pre-grade subject/question/mode required")
    _require_current_student(subject, lesson_id, question_id, mode, authorize)
    lesson = load_recovered_lesson(subject, lesson_id)
    item = lesson.question(question_id)
    context = CoachContext(subject, lesson_id, question_id, mode, _pregrade_text(subject, item))
    validate_context(context)
    return context, item


def build_authorized_student_context(
    subject: Subject, lesson_id: str, question_id: str, mode: Mode,
    *, authorize: Callable[[Subject, str, str, Mode], bool] | None = None,
    enabled: bool = False,
) -> CoachContext:
    """Public context builder: require the current scope at delivery too.

    Return only pre-grade context, never the internal answer-bearing item.
    The private material resolver remains a single initial check: the reply
    adapter independently checks authorization and provider admission at its
    own boundaries. This does not claim atomic distributed revocation.
    """
    context, _ = _authorized_student_material(
        subject, lesson_id, question_id, mode, authorize=authorize, enabled=enabled,
    )
    _require_current_student(subject, lesson_id, question_id, mode, authorize)
    return context
