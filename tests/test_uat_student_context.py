"""Offline tests with synthetic authorization decisions and approved fixtures."""
import unittest
from unittest.mock import Mock, patch

from coach_foundation.contracts import Mode, Subject
from coach_foundation.uat_curriculum import CurriculumItem, FixtureError, load_recovered_lesson
from coach_foundation.uat_student_context import (
    StudentContextDenied, _safe_hint, build_authorized_student_context,
)

SCOPE = (Subject.SPELLING, "869", "932", Mode.HINT)


class AuthorizedStudentContextTests(unittest.TestCase):
    def test_default_off_and_non_boolean_switch(self):
        verifier = Mock(return_value=True)
        for enabled in (False, None, 1, "true"):
            with self.subTest(enabled=enabled), self.assertRaises(StudentContextDenied):
                build_authorized_student_context(*SCOPE, authorize=verifier, enabled=enabled)
        verifier.assert_not_called()

    def test_authorization_failure_precedes_fixture_io(self):
        with patch("coach_foundation.uat_student_context.load_recovered_lesson") as load:
            for decision in (False, None, 1, "true", {"allowed": True}):
                with self.subTest(decision=decision), self.assertRaises(StudentContextDenied):
                    build_authorized_student_context(*SCOPE, authorize=Mock(return_value=decision), enabled=True)
            with self.assertRaises(StudentContextDenied):
                build_authorized_student_context(*SCOPE, enabled=True)
            with self.assertRaises(StudentContextDenied) as err:
                build_authorized_student_context(*SCOPE, authorize=Mock(side_effect=RuntimeError("private")), enabled=True)
            self.assertNotIn("private", str(err.exception))
            load.assert_not_called()

    def test_exact_authorization_scope_before_read(self):
        events = []
        def verify(*args):
            events.append(("verify", args))
            return args == SCOPE
        def read(*args):
            events.append(("read", args))
            return load_recovered_lesson(*args)
        with patch("coach_foundation.uat_student_context.load_recovered_lesson", side_effect=read):
            context = build_authorized_student_context(*SCOPE, authorize=verify, enabled=True)
            self.assertEqual((context.subject, context.lesson_id, context.question_id, context.mode), SCOPE)
            self.assertEqual(events, [("verify", SCOPE), ("read", SCOPE[:2]), ("verify", SCOPE)])
            for denied in (
                (Subject.MATHS, "4", "FRAC_Q01", Mode.HINT),
                (Subject.SPELLING, "869", "933", Mode.HINT),
                (Subject.SPELLING, "1", "932", Mode.HINT),
                (Subject.SPELLING, "869", "932", Mode.EXPLAIN),
            ):
                with self.assertRaises(StudentContextDenied):
                    build_authorized_student_context(*denied, authorize=verify, enabled=True)
            self.assertEqual(sum(event[0] == "read" for event in events), 1)

    def test_current_scope_required_at_direct_context_delivery(self):
        for subject, lesson_id in (
            (Subject.SPELLING, "869"), (Subject.SYNONYMS, "1"),
            (Subject.MATHS, "4"), (Subject.GRAMMAR, "10"),
        ):
            lesson = load_recovered_lesson(subject, lesson_id)
            for mode in (Mode.HINT, Mode.EXPLAIN):
                scope = (subject, lesson_id, lesson.items[0].question_id, mode)
                for denied in (False, None, 1, RuntimeError("private verifier error")):
                    auth = Mock(side_effect=[True, denied])
                    with self.subTest(scope=scope, denied=denied), patch(
                        "coach_foundation.uat_student_context.load_recovered_lesson",
                        wraps=load_recovered_lesson,
                    ) as read, self.assertRaises(StudentContextDenied) as err:
                        build_authorized_student_context(*scope, authorize=auth, enabled=True)
                    self.assertNotIn("private verifier error", str(err.exception))
                    self.assertEqual(auth.call_args_list, [unittest.mock.call(*scope)] * 2)
                    read.assert_called_once_with(*scope[:2])

    def test_unsupported_and_ungraded_requests_fail_closed(self):
        verify = Mock(return_value=True)
        for invalid in (
            (Subject.NVR, "1", "1", Mode.HINT),
            (Subject.COMPREHENSION, "1", "1", Mode.EXPLAIN),
            (Subject.SPELLING, "869", "932", Mode.MISTAKE),
            ("spelling", "869", "932", Mode.HINT),
            (Subject.SPELLING, 869, "932", Mode.HINT),
            (Subject.SPELLING, "869", ["932"], Mode.HINT),
            (Subject.SPELLING, "869", "932", "hint"),
            (Subject.SPELLING, "869", " 932", Mode.HINT),
        ):
            with self.subTest(invalid=invalid), self.assertRaises(StudentContextDenied):
                build_authorized_student_context(*invalid, authorize=verify, enabled=True)
        verify.assert_not_called()

    def test_all_recovered_pregrade_contexts_hide_explicit_answer_keys(self):
        for subject, lesson_id in (
            (Subject.SPELLING, "869"), (Subject.SYNONYMS, "1"),
            (Subject.MATHS, "4"), (Subject.GRAMMAR, "10"),
        ):
            lesson = load_recovered_lesson(subject, lesson_id)
            for item in lesson.items:
                for mode in (Mode.HINT, Mode.EXPLAIN):
                    requested = (subject, lesson_id, item.question_id, mode)
                    with self.subTest(requested=requested):
                        context = build_authorized_student_context(
                            *requested, authorize=lambda *scope: scope == requested, enabled=True
                        )
                        text = context.verified_context
                        self.assertFalse(context.authoritative_grading_available)
                        self.assertFalse(context.visual_evidence_available)
                        self.assertEqual(context.question_id, item.question_id)
                        if subject is Subject.GRAMMAR:
                            for letter, option in zip("ABCD", item.options):
                                self.assertIn(f"{letter}. {option}", text)
                            self.assertIn("Unmarked choices:", text)
                        else:
                            self.assertNotIn(item.answer.casefold(), text.casefold())
                        if item.explanation:
                            self.assertNotIn(item.explanation, text)
                        if item.example:
                            self.assertNotIn(item.example, text)

    def test_filter_rejects_case_and_unicode_normalized_literal_answer(self):
        for hint in ("The answer is PRESERVE.", "The answer is ｐｒｅｓｅｒｖｅ."):
            item = CurriculumItem("q", "preserve", (), "preserve", hint, None, None)
            self.assertIsNone(_safe_hint(item))

    def test_grant_does_not_create_unknown_question_or_lesson(self):
        for lesson, question in (("869", "999"), ("1", "932")):
            with self.assertRaises(FixtureError):
                build_authorized_student_context(
                    Subject.SPELLING, lesson, question, Mode.HINT,
                    authorize=Mock(return_value=True), enabled=True,
                )


if __name__ == "__main__":
    unittest.main()
