"""Synthetic-only tests. No network, external libraries, credentials or database."""
import unittest
from coach_foundation.teacher_gate import (
    TeacherAccessDenied, TeacherAction, TeacherRequest,
    VerifiedTeacherGrant, require_teacher_scope,
)


def grant(**changes):
    fields = dict(teacher_id="teacher-1", subject="grammar",
                  course_ids=frozenset({"course-a"}),
                  student_ids=frozenset({"student-a"}),
                  allowed_actions=frozenset({TeacherAction.PROGRESS_READ, TeacherAction.LESSON_DRAFT}))
    fields.update(changes)
    return VerifiedTeacherGrant(**fields)


def req(**changes):
    fields = dict(teacher_id="teacher-1", subject="grammar", course_id="course-a",
                  action=TeacherAction.PROGRESS_READ, student_id="student-a")
    fields.update(changes)
    return TeacherRequest(**fields)


class TeacherGateTests(unittest.TestCase):
    def test_allowed_read(self):
        self.assertIsNone(require_teacher_scope(grant(), req()))

    def test_other_teacher_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(teacher_id="teacher-2"))

    def test_other_subject_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(subject="maths"))

    def test_other_course_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(course_id="course-b"))

    def test_other_student_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(student_id="student-b"))

    def test_progress_without_student_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(student_id=None))

    def test_unapproved_action_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(action=TeacherAction.EXAM_DRAFT))

    def test_untyped_action_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(), req(action="execute_sql"))

    def test_draft_allowed_without_student(self):
        self.assertIsNone(require_teacher_scope(grant(), req(action=TeacherAction.LESSON_DRAFT, student_id=None)))

    def test_empty_course_scope_denied(self):
        with self.assertRaises(TeacherAccessDenied):
            require_teacher_scope(grant(course_ids=frozenset()), req())


    def test_string_scopes_do_not_authorize_substrings(self):
        for malformed in (
            grant(course_ids="prefix-course-a-suffix"),
            grant(student_ids="prefix-student-a-suffix"),
            grant(allowed_actions="prefix-progress_read-suffix"),
        ):
            with self.subTest(malformed=malformed), self.assertRaises(TeacherAccessDenied):
                require_teacher_scope(malformed, req())

    def test_untyped_action_values_in_grant_denied(self):
        for malformed in (
            grant(allowed_actions=frozenset({"progress_read"})),
            grant(allowed_actions=[TeacherAction.PROGRESS_READ]),
            grant(course_ids={"course-a"}),
            grant(student_ids=frozenset({"student-a", 123})),
        ):
            with self.subTest(malformed=malformed), self.assertRaises(TeacherAccessDenied):
                require_teacher_scope(malformed, req())

    def test_missing_and_untyped_objects_denied(self):
        for g, r in (
            (None, req()), ({"teacher_id": "teacher-1"}, req()),
            (grant(), None), (grant(), {"action": TeacherAction.PROGRESS_READ}),
        ):
            with self.assertRaises(TeacherAccessDenied):
                require_teacher_scope(g, r)

    def test_malformed_subject_identity_and_request_ids_denied(self):
        cases = (
            (grant(subject="unknown"), req(subject="unknown")),
            (grant(teacher_id=" "), req(teacher_id=" ")),
            (grant(), req(course_id=["course-a"])),
            (grant(), req(student_id=["student-a"])),
            (grant(course_ids=frozenset({" course-a"})), req(course_id=" course-a")),
            (grant(), req(subject=["grammar"])),
        )
        for g, r in cases:
            with self.subTest(g=g, r=r), self.assertRaises(TeacherAccessDenied):
                require_teacher_scope(g, r)

if __name__ == "__main__":
    unittest.main()
