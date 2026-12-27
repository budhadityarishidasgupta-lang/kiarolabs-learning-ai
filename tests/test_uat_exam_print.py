"""Offline-only local print proof. Optional renderer tests require existing tools."""
from dataclasses import replace
from fractions import Fraction
from importlib.util import find_spec
from io import BytesIO
import re
import sys
import unittest
from unittest.mock import patch

from coach_foundation.contracts import Subject
from coach_foundation.teacher_gate import (
    TeacherAccessDenied, TeacherAction, TeacherRequest, VerifiedTeacherGrant,
)
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson
from coach_foundation.uat_exam_print import (
    ExamPrintDocument, PrintProofUnavailable, render_fraction_exam_pdf,
)
from coach_foundation.uat_teacher_drafts import draft_fraction_exam


def scope():
    # Synthetic decision fixture; not a real teacher/course identity.
    grant = VerifiedTeacherGrant("print-qc", "maths", frozenset({"qc-course"}),
                                 frozenset(), frozenset({TeacherAction.EXAM_DRAFT}))
    request = TeacherRequest("print-qc", "maths", "qc-course", TeacherAction.EXAM_DRAFT)
    return grant, request


def verify(request, lesson_id):
    return request == scope()[1] and lesson_id == "4"


IDS = tuple(f"FRAC_Q{i:02d}" for i in range(1, 11))


class PrintBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.grant, self.request = scope()

    def test_denial_before_fixture_or_renderer(self):
        bad_requests = (
            replace(self.request, teacher_id="student-role-probe"),
            replace(self.request, teacher_id="admin-role-probe"),
            replace(self.request, subject="grammar"),
            replace(self.request, course_id="other"),
            replace(self.request, action=TeacherAction.COURSE_REVIEW),
            replace(self.request, student_id="student"),
        )
        with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read, \
             patch("coach_foundation.uat_exam_print._canvas") as renderer:
            for document in ExamPrintDocument:
                for grant, request, lesson, kwargs in (
                    (self.grant, self.request, "4", {}),
                    (self.grant, self.request, "4", {"enabled": False, "verify_course_lesson": verify}),
                    (self.grant, self.request, "4", {"enabled": 1, "verify_course_lesson": verify}),
                    (self.grant, self.request, "4", {"enabled": True}),
                    (self.grant, self.request, "4", {"enabled": True, "verify_course_lesson": lambda r,l: 1}),
                    (None, self.request, "4", {"enabled": True, "verify_course_lesson": verify}),
                    (self.grant, self.request, "10", {"enabled": True, "verify_course_lesson": verify}),
                    *((self.grant, r, "4", {"enabled": True, "verify_course_lesson": verify})
                      for r in bad_requests),
                ):
                    with self.subTest(document=document, request=request), self.assertRaises(TeacherAccessDenied):
                        render_fraction_exam_pdf(grant, request, lesson, IDS, document, **kwargs)
            read.assert_not_called()
            renderer.assert_not_called()

    def test_invalid_document_never_reads_or_renders(self):
        with patch("coach_foundation.uat_exam_print.draft_fraction_exam") as draft, \
             patch("coach_foundation.uat_exam_print._canvas") as renderer:
            for invalid in ("student_paper", None, ["student_paper", "teacher_answer_key"]):
                with self.assertRaises(FixtureError):
                    render_fraction_exam_pdf(self.grant, self.request, "4", IDS, invalid,
                                             enabled=True, verify_course_lesson=verify)
            draft.assert_not_called()
            renderer.assert_not_called()

    def test_invalid_selection_before_renderer(self):
        with patch("coach_foundation.uat_exam_print._canvas") as renderer:
            for doc in ExamPrintDocument:
                for ids in ((), ("FRAC_Q01", "FRAC_Q01"), ("unknown",)):
                    with self.assertRaises(FixtureError):
                        render_fraction_exam_pdf(self.grant, self.request, "4", ids, doc,
                                                 enabled=True, verify_course_lesson=verify)
            renderer.assert_not_called()

    def test_unavailable_optional_renderer_fails_explicitly(self):
        # No installation or fallback to an external renderer.
        with patch.dict(sys.modules, {"reportlab": None, "reportlab.lib.pagesizes": None,
                                      "reportlab.pdfgen.canvas": None}):
            for doc in ExamPrintDocument:
                with self.assertRaisesRegex(PrintProofUnavailable, "local ReportLab"):
                    render_fraction_exam_pdf(self.grant, self.request, "4", IDS, doc,
                                             enabled=True, verify_course_lesson=verify)

    def test_corrupted_paper_or_key_fails_before_render(self):
        draft = draft_fraction_exam(self.grant, self.request, "4", IDS, enabled=True,
                                    verify_course_lesson=verify)
        bad = (
            (ExamPrintDocument.STUDENT_PAPER, replace(draft, student_paper=draft.student_paper + "ANSWER KEY")),
            (ExamPrintDocument.STUDENT_PAPER, replace(draft, student_paper=draft.student_paper.replace("   A. ", "   X. ", 1))),
            (ExamPrintDocument.TEACHER_ANSWER_KEY, replace(draft, teacher_answer_key=draft.teacher_answer_key.replace("Source question FRAC_Q01", "Source question FRAC_Q02"))),
            (ExamPrintDocument.TEACHER_ANSWER_KEY, replace(draft, teacher_answer_key=draft.teacher_answer_key + "\nextra")),
        )
        with patch("coach_foundation.uat_exam_print._canvas") as renderer:
            for document, corrupt in bad:
                with patch("coach_foundation.uat_exam_print.draft_fraction_exam", return_value=corrupt), \
                     self.assertRaises(FixtureError):
                    render_fraction_exam_pdf(self.grant, self.request, "4", IDS, document,
                                             enabled=True, verify_course_lesson=verify)
            renderer.assert_not_called()


    def test_plausible_but_mismatched_draft_never_renders_either_document(self):
        # Actual approved two-row selection; corrupt only serialized output,
        # not the fixture or authorization. All fields retain plausible shape.
        ids = IDS[:2]
        draft = draft_fraction_exam(self.grant, self.request, "4", ids, enabled=True,
                                    verify_course_lesson=verify)
        lines = draft.teacher_answer_key.splitlines()
        first_payload = lines[6].split(". ", 1)[1]
        second_payload = lines[7].split(". ", 1)[1]
        self.assertNotEqual(first_payload.split(" | ")[0], second_payload.split(" | ")[0])

        def first_key(new_row):
            return replace(draft, teacher_answer_key="\n".join(lines[:6] + [new_row, lines[7]]))

        variants = (
            replace(draft, teacher_answer_key="\n".join(lines[:6] + [
                lines[6].replace(ids[0], ids[1]), lines[7].replace(ids[1], ids[0])])),
            first_key(lines[6].replace(ids[0], IDS[2])),
            first_key("1. " + second_payload.replace(ids[1], ids[0])),
            first_key(lines[6].replace(first_payload[0], "ABCD"[("ABCD".index(first_payload[0])+1)%4], 1)),
            replace(draft, subject=Subject.GRAMMAR),
            replace(draft, lesson_id="unverified-lesson",
                    teacher_answer_key=draft.teacher_answer_key.replace("Lesson 4 |", "Lesson unverified-lesson |")),
            replace(draft, question_count=1),
            replace(draft, student_paper=draft.student_paper.replace("3/5 + 4/5", "3/0 + 4/0", 1)),
            replace(draft, student_paper=draft.student_paper.replace("3/5 + 4/5", "3/5 + 4/7", 1)),
        )
        self.assertNotEqual(variants[-1].student_paper, draft.student_paper)
        self.assertNotEqual(variants[-2].student_paper, draft.student_paper)
        for document in ExamPrintDocument:
            for i, corrupt in enumerate(variants):
                with self.subTest(document=document, variant=i), \
                     patch("coach_foundation.uat_exam_print.draft_fraction_exam", return_value=corrupt), \
                     patch("coach_foundation.uat_exam_print._canvas") as renderer:
                    with self.assertRaises(FixtureError):
                        render_fraction_exam_pdf(self.grant, self.request, "4", ids, document,
                                                 enabled=True, verify_course_lesson=verify)
                    renderer.assert_not_called()

    def test_print_reads_exactly_one_authorized_snapshot(self):
        for document in ExamPrintDocument:
            with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                       wraps=load_recovered_lesson) as read, \
                 patch("coach_foundation.uat_exam_print._canvas", side_effect=PrintProofUnavailable):
                with self.assertRaises(PrintProofUnavailable):
                    render_fraction_exam_pdf(self.grant, self.request, "4", IDS, document,
                                             enabled=True, verify_course_lesson=verify)
                read.assert_called_once_with(Subject.MATHS, "4")


@unittest.skipUnless(find_spec("reportlab") and find_spec("pypdf"),
                     "Optional local print proof needs existing ReportLab and pypdf; not a verified print pass")
class LocalPdfProofTests(unittest.TestCase):
    def render(self, document, ids=IDS):
        from pypdf import PdfReader
        g, r = scope()
        data = render_fraction_exam_pdf(g, r, "4", ids, document,
                                        enabled=True, verify_course_lesson=verify)
        self.assertTrue(data.startswith(b"%PDF-"))
        return data, PdfReader(BytesIO(data))

    def test_document_types_are_separate_and_reproducible(self):
        paper_bytes, paper = self.render(ExamPrintDocument.STUDENT_PAPER)
        key_bytes, key = self.render(ExamPrintDocument.TEACHER_ANSWER_KEY)
        self.assertNotEqual(paper_bytes, key_bytes)
        self.assertEqual(paper_bytes, self.render(ExamPrintDocument.STUDENT_PAPER)[0])
        self.assertEqual(key_bytes, self.render(ExamPrintDocument.TEACHER_ANSWER_KEY)[0])
        self.assertEqual(len(paper.pages), 2)
        self.assertEqual(len(key.pages), 1)
        for reader in (paper, key):
            self.assertFalse(reader.is_encrypted)
            self.assertFalse(reader.attachments)
            for page in reader.pages:
                self.assertAlmostEqual(float(page.mediabox.width), 595.28, places=1)
                self.assertAlmostEqual(float(page.mediabox.height), 841.89, places=1)
                self.assertIsNone(page.get("/Annots"))
        student_text = "\n".join(page.extract_text() for page in paper.pages)
        teacher_text = key.pages[0].extract_text()
        self.assertNotIn("ANSWER KEY", student_text)
        self.assertNotIn("FRAC_Q", student_text)
        for forbidden in ("SOURCE QUESTION", "FRAC_Q", "ANSWER KEY"):
            self.assertNotIn(forbidden, str(paper.metadata).upper())
        self.assertIn("DRAFT TEACHER ANSWER KEY", teacher_text)
        self.assertNotIn("DRAFT STUDENT PAPER", teacher_text)
        self.assertIn("Page 1 of 1", teacher_text)

    def test_exact_questions_options_answers_and_page_boundaries(self):
        _, paper = self.render(ExamPrintDocument.STUDENT_PAPER)
        _, key = self.render(ExamPrintDocument.TEACHER_ANSWER_KEY)
        source = load_recovered_lesson(Subject.MATHS, "4")
        teacher = " ".join(key.pages[0].extract_text().split())
        for page_number, page in enumerate(paper.pages, 1):
            text = "\n".join(line.strip() for line in page.extract_text().splitlines()) + "\n"
            self.assertIn(f"Page {page_number} of 2", text)
            expected = source.items[(page_number - 1) * 5:page_number * 5]
            blocks = re.findall(r"(?m)^(\d+)\.\s+([^\n]+)\n((?:[ABCD]\.\s+[^\n]+\n){4})", text)
            self.assertEqual(len(blocks), len(expected))
            for (number, stem, options), item in zip(blocks, expected, strict=True):
                i = int(number)
                self.assertEqual(stem, item.source_text)
                self.assertEqual(tuple(re.findall(r"[ABCD]\.\s+([^\n]+)", options)), item.options)
                values = [Fraction(option) for option in item.options]
                left, right = item.source_text.removesuffix(" = ?").split(" + ")
                matches = [j for j, value in enumerate(values) if value == Fraction(left) + Fraction(right)]
                self.assertEqual(len(matches), 1)
                j = matches[0]
                self.assertIn(f"{i} {'ABCD'[j]}. {item.options[j]} {item.question_id}", teacher)
                self.assertNotIn(item.question_id, text)
            self.assertEqual([int(b[0]) for b in blocks], list(range((page_number - 1)*5 + 1, page_number*5 + 1)))

    def test_partial_selection_preserves_order_and_page_counts(self):
        for count in (1, 5, 6, 9):
            ids = IDS[::-1][:count]
            _, paper = self.render(ExamPrintDocument.STUDENT_PAPER, ids)
            _, key = self.render(ExamPrintDocument.TEACHER_ANSWER_KEY, ids)
            self.assertEqual(len(paper.pages), (count + 4)//5)
            self.assertEqual(len(key.pages), 1)
            key_text = key.pages[0].extract_text()
            self.assertEqual(re.findall(r"FRAC_Q\d+", key_text), list(ids))


if __name__ == "__main__":
    unittest.main()
