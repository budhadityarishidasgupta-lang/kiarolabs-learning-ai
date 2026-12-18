"""Fail-closed, offline teacher tool-scope gate.

This is NOT authentication, a production permission source, or a database adapter.
A trusted server would need to construct the verified grant after authenticating
and authorising the user. Never populate a grant from model output.
"""
from dataclasses import dataclass
from enum import Enum


class TeacherAction(str, Enum):
    PROGRESS_READ = "progress_read"
    COURSE_REVIEW = "course_review"
    LESSON_DRAFT = "lesson_draft"
    EXAM_DRAFT = "exam_draft"
    CHANGE_PREVIEW = "change_preview"


@dataclass(frozen=True)
class VerifiedTeacherGrant:
    """Synthetic stand-in for an authorisation decision made by a trusted server."""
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


def require_teacher_scope(grant: VerifiedTeacherGrant, request: TeacherRequest) -> None:
    """Check a single subject's scope with no data access or side effects.

    This is only a second-stage scope assertion. Production authentication,
    entitlement, ownership and grant issuing are out of scope.
    """
    if not isinstance(request.action, TeacherAction):
        raise TeacherAccessDenied("unsupported action")
    if not grant.teacher_id or not request.teacher_id or grant.teacher_id != request.teacher_id:
        raise TeacherAccessDenied("teacher mismatch")
    if not grant.subject or request.subject != grant.subject:
        raise TeacherAccessDenied("subject mismatch")
    if not request.course_id or request.course_id not in grant.course_ids:
        raise TeacherAccessDenied("course not authorised")
    if request.action not in grant.allowed_actions:
        raise TeacherAccessDenied("action not authorised")
    if request.action == TeacherAction.PROGRESS_READ and not request.student_id:
        raise TeacherAccessDenied("student required for progress read")
    if request.student_id is not None and (not request.student_id or request.student_id not in grant.student_ids):
        raise TeacherAccessDenied("student not authorised")
