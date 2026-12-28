"""Offline teacher draft tests using the approved recovered lesson samples."""
from dataclasses import replace
from fractions import Fraction
import csv
import io
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from coach_foundation.contracts import Subject
from coach_foundation.teacher_gate import (
    TeacherAccessDenied, TeacherAction, TeacherRequest, VerifiedTeacherGrant,
)
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson, parse_recovered_lesson
from coach_foundation.uat_teacher_drafts import (
    draft_fraction_exam, draft_grammar_csv, draft_maths_csv, review_course_snapshot,
)


def scope(subject="maths", action=TeacherAction.EXAM_DRAFT):
    # Synthetic test grant only; no claim that these IDs exist.
    return (
        VerifiedTeacherGrant("teacher-a", subject, frozenset({"course-a"}),
                             frozenset(), frozenset({action})),
        TeacherRequest("teacher-a", subject, "course-a", action),
    )


LESSONS = {"maths": ("4", 10), "grammar": ("10", 7),
           "spelling": ("869", 9), "synonyms": ("1", 2)}


def verify(request, lesson_id):
    return (
        request.teacher_id == "teacher-a" and request.course_id == "course-a"
        and request.subject in LESSONS and LESSONS[request.subject][0] == lesson_id
    )


class TeacherDraftTests(unittest.TestCase):
    def setUp(self):
        self.grant, self.request = scope()
        self.ids = tuple(f"FRAC_Q{i:02d}" for i in range(1, 11))

    def test_four_subject_reviews_match_approved_inventory(self):
        for subject, (lesson_id, count) in LESSONS.items():
            with self.subTest(subject=subject):
                g, r = scope(subject, TeacherAction.COURSE_REVIEW)
                report = review_course_snapshot(
                    g, r, lesson_id, enabled=True, verify_course_lesson=verify,
                )
                self.assertEqual((report.subject.value, report.lesson_id, report.question_count),
                                 (subject, lesson_id, count))
                self.assertEqual(sum(report.mcq_key_position_counts),
                                 count if subject in ("grammar", "maths") else 0)
                self.assertEqual(len(report.missing_hint_ids), 7 if subject == "grammar" else 0)
                self.assertIn("One recovered lesson only", report.limitations[0])
                self.assertNotIn("correct_answer", repr(report))

    def test_exact_key_position_counts_for_grammar(self):
        g, r = scope("grammar", TeacherAction.COURSE_REVIEW)
        report = review_course_snapshot(g, r, "10", enabled=True, verify_course_lesson=verify)
        self.assertEqual(report.mcq_key_position_counts, (1, 6, 0, 0))
        self.assertEqual(report.missing_hint_ids, ("342", "347", "357", "399", "441", "447", "448"))

    def test_review_flags_literal_answer_in_hint_without_returning_hint(self):
        lesson = load_recovered_lesson(Subject.SYNONYMS, "1")
        item = replace(lesson.items[0], hint="Try JOYFUL.")
        synthetic = replace(lesson, items=(item,))
        g, r = scope("synonyms", TeacherAction.COURSE_REVIEW)
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson", return_value=synthetic):
            report = review_course_snapshot(g, r, "1", enabled=True, verify_course_lesson=verify)
        self.assertEqual(report.literal_answer_in_hint_ids, (item.question_id,))
        self.assertNotIn("JOYFUL", repr(report))

    def test_default_disabled_and_missing_verifier_no_io(self):
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read:
            for options in ({}, {"enabled": 1, "verify_course_lesson": verify},
                            {"enabled": True}, {"enabled": True, "verify_course_lesson": None},
                            {"enabled": True, "verify_course_lesson": lambda r, l: 1},
                            {"enabled": True, "verify_course_lesson": lambda r, l: False}):
                with self.subTest(options=options), self.assertRaises(TeacherAccessDenied):
                    draft_fraction_exam(self.grant, self.request, "4", self.ids, **options)
            read.assert_not_called()

    def test_wrong_role_subject_course_and_action_never_read(self):
        review_grant, review_request = scope("maths", TeacherAction.COURSE_REVIEW)
        cases = (
            (None, self.request, "4"),
            (self.grant, replace(self.request, teacher_id="student-a"), "4"),
            (self.grant, replace(self.request, teacher_id="admin-a"), "4"),
            (self.grant, replace(self.request, course_id="other-course"), "4"),
            (self.grant, replace(self.request, subject="grammar"), "4"),
            (self.grant, replace(self.request, action=TeacherAction.COURSE_REVIEW), "4"),
            (review_grant, review_request, "4"),
            (self.grant, replace(self.request, student_id="student-a"), "4"),
            (self.grant, self.request, "10"),
        )
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read:
            for g, r, lesson_id in cases:
                with self.subTest(request=r), self.assertRaises(TeacherAccessDenied):
                    draft_fraction_exam(g, r, lesson_id, self.ids, enabled=True, verify_course_lesson=verify)
            read.assert_not_called()

    def test_review_refuses_untrusted_course_binding_and_wrong_action(self):
        g, r = scope("grammar", TeacherAction.COURSE_REVIEW)
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read:
            for grant, request, lid, enabled, verifier in (
                (g, r, "10", False, verify),
                (g, r, "10", True, None),
                (g, r, "4", True, verify),
                (self.grant, self.request, "4", True, verify),
                (g, replace(r, teacher_id="student-a"), "10", True, verify),
                (g, replace(r, course_id="course-b"), "10", True, verify),
            ):
                with self.assertRaises(TeacherAccessDenied):
                    review_course_snapshot(grant, request, lid, enabled=enabled, verify_course_lesson=verifier)
            read.assert_not_called()

    def test_verifier_exception_denied_without_source_or_error_details(self):
        def broken(request, lesson):
            raise RuntimeError("internal detail")
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read:
            with self.assertRaisesRegex(TeacherAccessDenied, "^course/lesson authorization unavailable$"):
                draft_fraction_exam(self.grant, self.request, "4", self.ids,
                                    enabled=True, verify_course_lesson=broken)
            read.assert_not_called()

    def test_full_fraction_exam_has_exact_source_keys_and_separate_paper(self):
        exam = draft_fraction_exam(self.grant, self.request, "4", self.ids,
                                   enabled=True, verify_course_lesson=verify)
        source = load_recovered_lesson(Subject.MATHS, "4")
        self.assertEqual(exam.question_count, 10)
        self.assertEqual(exam.subject, Subject.MATHS)
        self.assertEqual(exam.difficulty_status, "Not independently assessed")
        self.assertIn("Draft only", exam.review_status)
        for number, item in enumerate(source.items, 1):
            operands = item.source_text.removesuffix(" = ?").split(" + ")
            expected = sum(map(Fraction, operands))
            indices = [j for j, choice in enumerate(item.options) if Fraction(choice) == expected]
            self.assertEqual(len(indices), 1)
            key = "ABCD"[indices[0]]
            self.assertIn(f"{number}. {item.source_text}\n", exam.student_paper)
            self.assertIn(f"{number}. {key} — {item.answer} | Source question {item.question_id}", exam.teacher_answer_key)
            self.assertNotIn(item.question_id, exam.student_paper)
            self.assertNotIn(item.explanation, exam.student_paper)
            self.assertNotIn(item.hint, exam.student_paper)
        self.assertNotIn("ANSWER KEY", exam.student_paper)
        self.assertNotIn("FRAC_Q01", repr(exam))

    def test_selection_order_and_exact_single_file_read(self):
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                   wraps=load_recovered_lesson) as read:
            result = draft_fraction_exam(self.grant, self.request, "4",
                                        (self.ids[3], self.ids[0]), enabled=True,
                                        verify_course_lesson=verify)
            read.assert_called_once_with(Subject.MATHS, "4")
        self.assertEqual(result.question_count, 2)
        self.assertIn("1. 6/7 + 3/7 = ?", result.student_paper)
        self.assertIn("2. 3/5 + 4/5 = ?", result.student_paper)
        self.assertNotIn("FRAC_Q02", result.teacher_answer_key)

    def test_invalid_selection_or_other_subject_never_reads(self):
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read:
            for selection in ((), ("FRAC_Q01", "FRAC_Q01"), ["FRAC_Q01"],
                              (" ",), (1,), self.ids + ("extra",)):
                with self.assertRaises(FixtureError):
                    draft_fraction_exam(self.grant, self.request, "4", selection,
                                        enabled=True, verify_course_lesson=verify)
            for subject in ("spelling", "synonyms", "grammar", "nvr", "comprehension"):
                g, r = scope(subject)
                with self.assertRaises(TeacherAccessDenied):
                    draft_fraction_exam(g, r, "4", self.ids, enabled=True, verify_course_lesson=verify)
            read.assert_not_called()

    def test_unknown_question_or_unknown_lesson_fails_closed(self):
        with self.assertRaises(FixtureError):
            draft_fraction_exam(self.grant, self.request, "4", ("unknown",),
                                enabled=True, verify_course_lesson=verify)
        with self.assertRaises(FixtureError):
            draft_fraction_exam(self.grant, self.request, "10", self.ids,
                                enabled=True, verify_course_lesson=lambda r, l: True)

    def test_wrong_or_ambiguous_arithmetic_key_blocks_entire_draft(self):
        lesson = load_recovered_lesson(Subject.MATHS, "4")
        item = lesson.items[0]
        bad_items = (
            replace(item, answer=item.options[0]),
            replace(item, options=("14/10", "7/5", "9/5", "7/25")),
            replace(item, source_text="3/0 + 4/0 = ?"),
            replace(item, source_text="3/5 + 4/7 = ?"),
            replace(item, source_text="Unverified visual problem"),
        )
        for bad in bad_items:
            with self.subTest(bad=bad), patch(
                "coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                return_value=replace(lesson, items=(bad, *lesson.items[1:])),
            ), self.assertRaises(FixtureError):
                draft_fraction_exam(self.grant, self.request, "4", self.ids,
                                    enabled=True, verify_course_lesson=verify)


    def test_verifier_mutation_cannot_redirect_scope_or_read_another_subject(self):
        for field, value in (
            ("subject", "maths"), ("teacher_id", "other-teacher"),
            ("course_id", "other-course"), ("action", TeacherAction.EXAM_DRAFT),
            ("action", TeacherAction.COURSE_REVIEW.value), ("student_id", "other-student"),
        ):
            g, r = scope("spelling", TeacherAction.COURSE_REVIEW)
            def mutate(candidate, lesson):
                object.__setattr__(candidate, field, value)
                return True
            with self.subTest(field=field), patch(
                "coach_foundation.uat_teacher_drafts.load_recovered_lesson"
            ) as read, self.assertRaises(TeacherAccessDenied):
                review_course_snapshot(g, r, "4", enabled=True, verify_course_lesson=mutate)
            read.assert_not_called()
            self.assertEqual(r, scope("spelling", TeacherAction.COURSE_REVIEW)[1])

    def test_verifier_closure_mutating_original_grant_or_request_is_denied(self):
        for field, value, target in (
            ("subject", "maths", "request"), ("course_ids", frozenset({"course-a", "course-b"}), "grant"),
            ("allowed_actions", frozenset({"course_review"}), "grant"),
        ):
            g, r = scope("spelling", TeacherAction.COURSE_REVIEW)
            def mutate(candidate, lesson):
                object.__setattr__(g if target == "grant" else r, field, value)
                return True
            with self.subTest(field=field), patch(
                "coach_foundation.uat_teacher_drafts.load_recovered_lesson"
            ) as read, self.assertRaises(TeacherAccessDenied):
                review_course_snapshot(g, r, "869", enabled=True, verify_course_lesson=mutate)
            read.assert_not_called()

    def test_current_teacher_decision_required_at_delivery_for_each_artifact(self):
        for fn, subject, action, extra in (
            (review_course_snapshot, "spelling", TeacherAction.COURSE_REVIEW, ()),
            (draft_fraction_exam, "maths", TeacherAction.EXAM_DRAFT, (("FRAC_Q01",),)),
            (draft_grammar_csv, "grammar", TeacherAction.LESSON_DRAFT, ()),
            (draft_maths_csv, "maths", TeacherAction.LESSON_DRAFT, ()),
        ):
            for decision in (False, None, 1, RuntimeError("private verifier error"), True):
                g, r = scope(subject, action)
                lid = LESSONS[subject][0]
                seen = []
                def verifier(candidate, lesson):
                    self.assertIsNot(candidate, r)
                    self.assertEqual((candidate, lesson), (r, lid))
                    seen.append(candidate)
                    if len(seen) == 1:
                        return True
                    if isinstance(decision, Exception):
                        raise decision
                    return decision
                with self.subTest(fn=fn.__name__, decision=decision), patch(
                    "coach_foundation.uat_teacher_drafts.load_recovered_lesson", wraps=load_recovered_lesson
                ) as read:
                    if decision is True:
                        result = fn(g, r, lid, *extra, enabled=True, verify_course_lesson=verifier)
                        self.assertEqual(result.subject.value, subject)
                    else:
                        with self.assertRaises(TeacherAccessDenied) as err:
                            fn(g, r, lid, *extra, enabled=True, verify_course_lesson=verifier)
                        self.assertNotIn("private verifier error", str(err.exception))
                    read.assert_called_once_with(Subject(subject), lid)
                    self.assertEqual(len(seen), 2)
                    self.assertIsNot(seen[0], seen[1])


class GrammarCsvDraftTests(unittest.TestCase):
    def setUp(self):
        self.grant, self.request = scope("grammar", TeacherAction.LESSON_DRAFT)

    def test_round_trip_exact_approved_fields_with_unresolved_metadata(self):
        # Independent oracle: parse the raw, already approved fixture in tests;
        # production draft must go through its digest-bound loader.
        path = Path(__file__).resolve().parents[1] / "fixtures/uat/recovered/grammar.json"
        raw = json.loads(path.read_text(encoding="utf-8"))
        source = json.loads(raw["raw"]["text"])[0]["lesson_content"]
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                   wraps=load_recovered_lesson) as read:
            draft = draft_grammar_csv(self.grant, self.request, "10", enabled=True,
                                      verify_course_lesson=verify)
            read.assert_called_once_with(Subject.GRAMMAR, "10")
        self.assertEqual((draft.subject, draft.lesson_id, draft.question_count),
                         (Subject.GRAMMAR, "10", 7))
        self.assertEqual(draft.source_question_ids, tuple(str(row["question_id"]) for row in source))
        self.assertIs(draft.upload_allowed, False)
        self.assertIn("INCOMPLETE DRAFT", draft.review_status)
        reader = csv.DictReader(io.StringIO(draft.csv_text, newline=""), strict=True)
        self.assertEqual(tuple(reader.fieldnames), (
            "course_name", "lesson_code", "lesson_name", "sort_order", "question_type",
            "question_text", "option_a", "option_b", "option_c", "option_d",
            "correct_option", "explanation", "difficulty", "skill_tag", "source_ref",
        ))
        actual = list(reader)
        self.assertEqual(len(actual), len(source))
        self.assertEqual(draft.unresolved_columns,
                         ("course_name", "lesson_code", "lesson_name", "sort_order", "source_ref"))
        for row, original in zip(actual, source, strict=True):
            self.assertTrue(all(row[field] == "" for field in draft.unresolved_columns))
            # The inspected importer skips empty lesson_name rows; do not
            # call it to prove this, since it opens a database connection.
            self.assertFalse(row["lesson_name"])
            for field in ("question_type", "question_text", "correct_option", "explanation", "skill_tag"):
                self.assertEqual(row[field], original[field])
            self.assertEqual([row["option_" + letter] for letter in "abcd"], original["options"])
            self.assertEqual(row["difficulty"], str(original["difficulty"]))
        self.assertEqual([row["difficulty"] for row in actual], ["1", "1", "1", "5", "1", "1", "5"])
        self.assertNotIn(source[0]["explanation"], repr(draft))
        self.assertNotIn("question_text", repr(draft))

    def test_missing_role_action_subject_or_verification_denied_before_fixture_read(self):
        read = "coach_foundation.uat_teacher_drafts.load_recovered_lesson"
        with patch(read) as loader:
            for grant, request, lid, enabled, verifier in (
                (self.grant, self.request, "10", False, verify),
                (self.grant, self.request, "10", 1, verify),
                (None, self.request, "10", True, verify),
                (self.grant, self.request, "10", True, None),
                (self.grant, self.request, "10", True, lambda *_: 1),
                (self.grant, self.request, "10", True, lambda *_: False),
                (self.grant, replace(self.request, teacher_id="student-a"), "10", True, verify),
                (self.grant, replace(self.request, teacher_id="admin-a"), "10", True, verify),
                (self.grant, replace(self.request, student_id="student-a"), "10", True, verify),
                (self.grant, replace(self.request, course_id="other-course"), "10", True, verify),
                (self.grant, replace(self.request, action=TeacherAction.COURSE_REVIEW), "10", True, verify),
                (self.grant, self.request, "869", True, verify),
                (*scope("maths", TeacherAction.LESSON_DRAFT), "4", True, verify),
            ):
                with self.subTest(request=request, lesson=lid), self.assertRaises(TeacherAccessDenied):
                    draft_grammar_csv(grant, request, lid, enabled=enabled, verify_course_lesson=verifier)
            loader.assert_not_called()

    def test_unknown_lesson_or_tampered_snapshot_denied(self):
        with self.assertRaises(FixtureError):
            draft_grammar_csv(self.grant, self.request, "bogus", enabled=True,
                              verify_course_lesson=lambda *_: True)
        with patch("pathlib.Path.read_bytes", return_value=b"unapproved"):
            with self.assertRaisesRegex(FixtureError, "^approved fixture integrity check failed$"):
                draft_grammar_csv(self.grant, self.request, "10", enabled=True,
                                  verify_course_lesson=verify)

    def test_parser_refuses_unverified_grammar_difficulty(self):
        path = Path(__file__).resolve().parents[1] / "fixtures/uat/recovered/grammar.json"
        for value in (None, True, "5", 0, -1):
            outer = json.loads(path.read_text(encoding="utf-8"))
            inner = json.loads(outer["raw"]["text"])
            inner[0]["lesson_content"][0]["difficulty"] = value
            outer["raw"]["text"] = json.dumps(inner)
            with self.subTest(value=value), self.assertRaises(FixtureError):
                parse_recovered_lesson(Subject.GRAMMAR, "10", json.dumps(outer))

    def test_missing_difficulty_or_formula_prefix_or_collision_blocks_entire_draft(self):
        lesson = load_recovered_lesson(Subject.GRAMMAR, "10")
        first, second = lesson.items[:2]
        bad = (
            replace(first, grammar_difficulty=None),
            replace(first, grammar_difficulty=True),
            replace(first, explanation="=1+1"),
            replace(first, source_text="  " + first.source_text),
            replace(first, answer="unverified answer"),
            replace(first, source_text=second.source_text.upper()),
        )
        for item in bad:
            with self.subTest(item=item.question_id), patch(
                "coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                return_value=replace(lesson, items=(item, *lesson.items[1:])),
            ), self.assertRaises(FixtureError):
                draft_grammar_csv(self.grant, self.request, "10", enabled=True,
                                  verify_course_lesson=verify)


class MathsCsvDraftTests(unittest.TestCase):
    def setUp(self):
        self.grant, self.request = scope("maths", TeacherAction.LESSON_DRAFT)

    def test_exact_source_round_trip_and_missing_required_headers(self):
        path = Path(__file__).resolve().parents[1] / "fixtures/uat/recovered/math.json"
        raw = json.loads(path.read_text(encoding="utf-8"))
        source = json.loads(raw["raw"]["text"])[0]["lesson_content"]
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                   wraps=load_recovered_lesson) as read:
            draft = draft_maths_csv(self.grant, self.request, "4", enabled=True,
                                    verify_course_lesson=verify)
            read.assert_called_once_with(Subject.MATHS, "4")
        self.assertEqual((draft.subject, draft.lesson_id, draft.question_count),
                         (Subject.MATHS, "4", 10))
        self.assertIs(draft.upload_allowed, False)
        self.assertIn("do not upload", draft.review_status)
        # Reference importer rejects missing column names before get_connection.
        expected = ("question_id", "topic", "difficulty", "stem", "option_a", "option_b",
                    "option_c", "option_d", "correct_option", "option_e", "explanation",
                    "hint", "geometry_schema")
        self.assertEqual(draft.expected_columns, expected)
        self.assertEqual(draft.unresolved_columns, ("topic", "difficulty"))
        reader = csv.DictReader(io.StringIO(draft.csv_text, newline=""), strict=True)
        self.assertEqual(tuple(reader.fieldnames), tuple(c for c in expected if c not in ("topic", "difficulty")))
        self.assertEqual(set(expected[:9]) - set(reader.fieldnames), {"topic", "difficulty"})
        rows = list(reader)
        self.assertEqual(len(rows), len(source))
        for row, original in zip(rows, source, strict=True):
            for field in ("question_id", "stem", "correct_option", "explanation", "hint"):
                self.assertEqual(row[field], original[field])
            self.assertEqual([row["option_" + letter] for letter in "abcde"], original["options"])
            self.assertEqual(row["geometry_schema"], "")
            self.assertIsNone(original["geometry_schema"])
            self.assertNotIn(None, row)
        self.assertNotIn(source[0]["explanation"], repr(draft))
        self.assertNotIn(source[0]["question_id"], repr(draft))

    def test_denial_precedes_fixture_read(self):
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as loader:
            for grant, request, lid, enabled, verifier in (
                (self.grant, self.request, "4", False, verify),
                (self.grant, self.request, "4", 1, verify),
                (None, self.request, "4", True, verify),
                (self.grant, self.request, "4", True, None),
                (self.grant, self.request, "4", True, lambda *_: 1),
                (self.grant, self.request, "4", True, lambda *_: False),
                (self.grant, replace(self.request, teacher_id="student-a"), "4", True, verify),
                (self.grant, replace(self.request, teacher_id="admin-a"), "4", True, verify),
                (self.grant, replace(self.request, student_id="student-a"), "4", True, verify),
                (self.grant, replace(self.request, course_id="other-course"), "4", True, verify),
                (self.grant, replace(self.request, action=TeacherAction.EXAM_DRAFT), "4", True, verify),
                (self.grant, self.request, "10", True, verify),
                (*scope("grammar", TeacherAction.LESSON_DRAFT), "10", True, verify),
            ):
                with self.subTest(request=request, lesson=lid), self.assertRaises(TeacherAccessDenied):
                    draft_maths_csv(grant, request, lid, enabled=enabled, verify_course_lesson=verifier)
            loader.assert_not_called()

    def test_unknown_lesson_tampered_snapshot_denied(self):
        with self.assertRaises(FixtureError):
            draft_maths_csv(self.grant, self.request, "bogus", enabled=True,
                            verify_course_lesson=lambda *_: True)
        with patch("pathlib.Path.read_bytes", return_value=b"unapproved"):
            with self.assertRaisesRegex(FixtureError, "^approved fixture integrity check failed$"):
                draft_maths_csv(self.grant, self.request, "4", enabled=True,
                                verify_course_lesson=verify)

    def test_invalid_key_or_content_or_identifier_collision_blocks_whole_preview(self):
        lesson = load_recovered_lesson(Subject.MATHS, "4")
        first, second = lesson.items[:2]
        variants = (
            (replace(first, answer=first.options[0]), *lesson.items[1:]),
            (replace(first, options=("14/10", "7/5", "9/5", "7/25")), *lesson.items[1:]),
            (replace(first, hint="=1+1"), *lesson.items[1:]),
            (replace(first, explanation="  " + first.explanation), *lesson.items[1:]),
            (replace(first, question_id=second.question_id), *lesson.items[1:]),
            (replace(first, question_id="@formula"), *lesson.items[1:]),
            (),
        )
        for items in variants:
            with self.subTest(count=len(items)), patch(
                "coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                return_value=replace(lesson, items=items),
            ), self.assertRaises(FixtureError):
                draft_maths_csv(self.grant, self.request, "4", enabled=True,
                                verify_course_lesson=verify)


if __name__ == "__main__":
    unittest.main()
