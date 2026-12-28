"""Fail-closed, offline teacher tool-scope gate.

This is NOT authentication, a production permission source, or a database adapter.
A trusted server would need to construct the verified grant after authenticating
and authorising the user. Never populate a grant from model output.
"""
from dataclasses import dataclass
from enum import Enum

from coach_foundation.contracts import Subject


class TeacherAction(str, Enum):
    PROGRESS_READ = "progress_read"
    COURSE_REVIEW = "course_review"
    LESSON_DRAFT = "lesson_draft"
    EXAM_DRAFT = "exam_draft"
    CHANGE_PREVIEW = "change_preview"


@dataclass(frozen=True)
class VerifiedTeacherGrant:
    """Synthetic stand-in for an authorisation decision made by a trusted server.

    For a student-bound request, the issuer must have verified the exact
    course/student pair and issue a grant narrowed to that pair. Independent
    sets alone cannot establish a relationship between courses and students.
    """
    teacher_id: str
    subject: str
    course_ids: frozenset[str]
    student_ids: frozenset[str]
    allowed_actions: frozenset[TeacherAction]


@dataclass(frozen=True)
class TeacherRequest:
    teacher_id: str
    subject: str
    course_id: str
    action: TeacherAction
    student_id: str | None = None


class TeacherAccessDenied(PermissionError):
    """A teacher's requested action exceeds a verified grant."""


def _identifier(value: object) -> bool:
    return type(value) is str and bool(value.strip()) and value == value.strip()


def require_teacher_scope(grant: VerifiedTeacherGrant, request: TeacherRequest) -> None:
    """Check a single subject's scope with no data access or side effects.

    This is only a second-stage scope assertion. Production authentication,
    entitlement, ownership and grant issuing are out of scope.
    """
    # Dataclass type annotations do not enforce types at runtime. In particular,
    # membership on a string is a substring check, and a str Enum compares
    # equal to its raw string value. Reject malformed grants before membership.
    if not isinstance(grant, VerifiedTeacherGrant) or not isinstance(request, TeacherRequest):
        raise TeacherAccessDenied("verified grant and typed request required")
    if (
        type(grant.course_ids) is not frozenset
        or not all(_identifier(value) for value in grant.course_ids)
        or type(grant.student_ids) is not frozenset
        or not all(_identifier(value) for value in grant.student_ids)
        or type(grant.allowed_actions) is not frozenset
        or not all(isinstance(action, TeacherAction) for action in grant.allowed_actions)
    ):
        raise TeacherAccessDenied("malformed grant scope")
    if not isinstance(request.action, TeacherAction):
        raise TeacherAccessDenied("unsupported action")
    if not _identifier(grant.teacher_id) or not _identifier(request.teacher_id) or grant.teacher_id != request.teacher_id:
        raise TeacherAccessDenied("teacher mismatch")
    if (
        type(grant.subject) is not str
        or type(request.subject) is not str
        or grant.subject not in {subject.value for subject in Subject}
        or request.subject != grant.subject
    ):
        raise TeacherAccessDenied("subject mismatch")
    if not _identifier(request.course_id) or request.course_id not in grant.course_ids:
        raise TeacherAccessDenied("course not authorised")
    if request.action not in grant.allowed_actions:
        raise TeacherAccessDenied("action not authorised")
    if request.action == TeacherAction.PROGRESS_READ and not request.student_id:
        raise TeacherAccessDenied("student required for progress read")
    if request.student_id is not None:
        if not _identifier(request.student_id) or request.student_id not in grant.student_ids:
            raise TeacherAccessDenied("student not authorised")
        # Independent sets are not an entitlement relation. Accepting their
        # Cartesian product could expose another course's student progress.
        # Until the actual relationship contract is verified, require the
        # trusted issuer to narrow a student-bound grant to this exact pair.
        # Course-level requests without a student retain their existing scope.
        if len(grant.course_ids) != 1 or len(grant.student_ids) != 1:
            raise TeacherAccessDenied("exact course/student grant required")
