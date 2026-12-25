"""Synthetic UAT harness: no network, SQL, model calls, or production data."""
from dataclasses import dataclass
from coach_foundation.contracts import CoachContext, CoachReply, Mode, Subject, validate_context, validate_reply
from coach_foundation.teacher_gate import VerifiedTeacherGrant, TeacherRequest, require_teacher_scope


@dataclass(frozen=True)
class SyntheticCase:
    label: str
    context: CoachContext
    response: CoachReply


def coach_case() -> SyntheticCase:
    context = CoachContext(
        subject=Subject.SPELLING, lesson_id="synthetic-lesson-1",
        question_id="synthetic-question-1", mode=Mode.HINT,
        verified_context="Synthetic example: spell 'cat' without revealing the answer.",
    )
    reply = CoachReply(
        mode=Mode.HINT, source_question_id=context.question_id,
        message="Listen to the first sound. Which letter makes it?",
    )
    validate_context(context)
    validate_reply(context, reply)
    return SyntheticCase("Student coach: spelling hint", context, reply)


def teacher_case() -> dict[str, str]:
    grant = VerifiedTeacherGrant(
        teacher_id="synthetic-teacher", subject="spelling",
        course_ids=frozenset({"synthetic-course"}),
        student_ids=frozenset({"synthetic-student"}),
        allowed_actions=frozenset(),
    )
    request = TeacherRequest(
        teacher_id="synthetic-teacher", subject="spelling",
        course_id="synthetic-course", action="progress_read",
        student_id="synthetic-student",
    )
    # This untyped request is intentionally rejected: never infer a permission.
    try:
        require_teacher_scope(grant, request)
    except PermissionError:
        return {"label": "Teacher assistant: unauthorized request", "result": "DENIED"}
    raise AssertionError("Teacher request unexpectedly authorized")


def run_offline_uat() -> dict[str, str]:
    coach = coach_case()
    teacher = teacher_case()
    return {coach.label: "PASS", teacher["label"]: teacher["result"]}


if __name__ == "__main__":
    for label, result in run_offline_uat().items():
        print(f"{label}: {result}")
