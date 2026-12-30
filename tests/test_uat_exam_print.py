"""Offline-only local print proof. Optional renderer tests require existing tools."""
from dataclasses import asdict, replace
from fractions import Fraction
from importlib.util import find_spec
from io import BytesIO
import re
import sys
import unittest
from unittest.mock import Mock, patch

from coach_foundation.contracts import Subject
from coach_foundation.teacher_gate import (
    TeacherAccessDenied, TeacherAction, TeacherRequest, VerifiedTeacherGrant,
)
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson
from coach_foundation.uat_exam_print import (
    AdminPrintReviewDenied, ExamPrintDocument, PrintProofUnavailable,
    render_fraction_exam_pdf, review_admin_fraction_pdf,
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

    def test_revocation_after_render_blocks_both_documents(self):
        for document in ExamPrintDocument:
            verifier = Mock(side_effect=(True, True, False))
            output = b"synthetic-rendered-bytes"
            # Exercise the actual delivery boundary even when ReportLab is absent.
            canvas = Mock()
            def make_canvas(buffer):
                buffer.write(output)
                return canvas, (595, 842)
            with self.subTest(document=document), patch(
                "coach_foundation.uat_exam_print._canvas", side_effect=make_canvas
            ), patch("coach_foundation.uat_exam_print._render_paper"), patch(
                "coach_foundation.uat_exam_print._render_key"
            ), self.assertRaises(TeacherAccessDenied):
                render_fraction_exam_pdf(self.grant, self.request, "4", IDS, document,
                                         enabled=True, verify_course_lesson=verifier)
            canvas.save.assert_called_once()
            self.assertEqual(verifier.call_count, 3)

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


# Framing-only synthetic bytes for dependency-order probes: not a real PDF
# and no curriculum. Match the observed ten-object/two-page raw envelope so
# fixture integrity and unavailable optional parser still have distinct tests.
def _framing_only_probe():
    data = b"%PDF-1.3\n%\x93\x8c\x8b\x9e ReportLab Generated PDF document (opensource)\n"
    offsets = []
    for number in range(1, 11):
        offsets.append(len(data))
        data += f"{number} 0 obj\n<< >>\nendobj\n".encode("ascii")
    xref = len(data)
    data += b"xref\n0 11\n0000000000 65535 f \n"
    data += b"".join(f"{offset:010d} 00000 n \n".encode("ascii") for offset in offsets)
    digest = b"0" * 32
    return (data + b"trailer\n<<\n/ID \n[<" + digest + b"><" + digest + b">]\n"
            b"% ReportLab generated PDF document -- digest (opensource)\n\n"
            b"/Info 7 0 R\n/Root 6 0 R\n/Size 11\n>>\nstartxref\n"
            + str(xref).encode("ascii") + b"\n%%EOF\n")


_FRAMED_PROBE = _framing_only_probe()


class AdminPrintBoundaryTests(unittest.TestCase):
    def test_denial_precedes_source_and_parser_for_all_scope_dimensions(self):
        for document in ExamPrintDocument:
            scope = (Subject.MATHS, "qc-course", "4", IDS, document)
            decision = lambda *args: args == scope
            other = (ExamPrintDocument.TEACHER_ANSWER_KEY if document is ExamPrintDocument.STUDENT_PAPER
                     else ExamPrintDocument.STUDENT_PAPER)
            def broken(*args):
                raise RuntimeError("internal detail")
            cases = [
                (scope, {}), (scope, {"enabled": 1, "authorize_admin": decision}),
                (scope, {"enabled": True}),
                (scope, {"enabled": True, "authorize_admin": lambda *_: False}),
                (scope, {"enabled": True, "authorize_admin": lambda *_: 1}),
                (scope, {"enabled": True, "authorize_admin": broken}),
            ]
            for bad in ((Subject.GRAMMAR, *scope[1:]), ("maths", *scope[1:]),
                        (scope[0], "other-course", *scope[2:]), (*scope[:2], "10", *scope[3:]),
                        (*scope[:3], IDS[::-1], document), (*scope[:3], (), document),
                        (*scope[:3], (IDS[0], IDS[0]), document), (*scope[:4], other),
                        (*scope[:4], document.value)):
                cases.append((bad, {"enabled": True, "authorize_admin": decision}))
            with patch("coach_foundation.uat_exam_print.load_recovered_lesson") as read,                  patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
                for args, kwargs in cases:
                    with self.subTest(document=document, args=args), self.assertRaises(AdminPrintReviewDenied) as cm:
                        review_admin_fraction_pdf(*args, b"unread", **kwargs)
                    self.assertNotIn("internal detail", str(cm.exception))
                read.assert_not_called(); parser.assert_not_called()

    def test_bounded_artifact_and_missing_source_before_parser(self):
        args = (Subject.MATHS, "qc-course", "4", IDS, ExamPrintDocument.STUDENT_PAPER)
        with patch("coach_foundation.uat_exam_print.load_recovered_lesson") as read,              patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
            for data in (b"", b"not-PDF", "%PDF-", b"%PDF-" + b"x" * 65536):
                with self.assertRaises(FixtureError):
                    review_admin_fraction_pdf(*args, data, enabled=True, authorize_admin=lambda *_: True)
            read.assert_not_called(); parser.assert_not_called()
        with patch("pathlib.Path.read_bytes", return_value=b"unapproved"),              patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
            with self.assertRaisesRegex(FixtureError, "^approved fixture integrity check failed$"):
                review_admin_fraction_pdf(*args, _FRAMED_PROBE, enabled=True, authorize_admin=lambda *_: True)
            parser.assert_not_called()

    def test_missing_local_verifier_is_blocked_not_fallback(self):
        with patch.dict(sys.modules, {"pypdf": None}):
            with self.assertRaisesRegex(PrintProofUnavailable, "local PDF verifier"):
                review_admin_fraction_pdf(Subject.MATHS, "qc-course", "4", IDS,
                                           ExamPrintDocument.STUDENT_PAPER, _FRAMED_PROBE,
                                           enabled=True, authorize_admin=lambda *_: True)


@unittest.skipUnless(find_spec("reportlab") and find_spec("pypdf"), "Existing local print tools required")
class AdminPrintReviewTests(unittest.TestCase):
    def render(self, document, ids=IDS):
        g, r = scope()
        return render_fraction_exam_pdf(g, r, "4", ids, document,
                                        enabled=True, verify_course_lesson=verify)

    def review(self, doc, data, ids=IDS, auth=None):
        return review_admin_fraction_pdf(Subject.MATHS, "qc-course", "4", ids, doc, data,
                                         enabled=True, authorize_admin=auth or (lambda *_: True))

    def test_single_document_authorized_exact_scope_and_summary_only(self):
        for ids in (IDS, IDS[::-1][:6], IDS[2:3]):
            for document in ExamPrintDocument:
                data = self.render(document, ids)
                auth = Mock(return_value=True)
                with patch("coach_foundation.uat_exam_print.load_recovered_lesson", wraps=load_recovered_lesson) as read:
                    result = self.review(document, data, ids, auth)
                    read.assert_called_once_with(Subject.MATHS, "4")
                self.assertEqual(auth.call_args_list, [unittest.mock.call(Subject.MATHS, "qc-course", "4", ids, document)] * 3)
                pages = (len(ids)+4)//5 if document is ExamPrintDocument.STUDENT_PAPER else 1
                self.assertEqual(asdict(result), {
                    "subject": Subject.MATHS, "lesson_id": "4", "document": document,
                    "question_count": len(ids), "page_count": pages, "publish_allowed": False,
                    "status": "SOURCE_MATCHED_DRAFT",
                })
                self.assertNotIn("FRAC_Q", repr(result))

    def test_admin_revocation_or_unavailable_decision_before_parser_and_delivery(self):
        from coach_foundation.uat_exam_print import _review_pdf_reader
        for doc in ExamPrintDocument:
            ids = IDS[::-1][:6]
            data = self.render(doc, ids)
            scope = (Subject.MATHS, "qc-course", "4", ids, doc)
            for stop in (1, 2, 3):
                for denied in (False, None, 1, RuntimeError("internal detail")):
                    auth = Mock(side_effect=[True] * (stop - 1) + [denied])
                    with self.subTest(document=doc, stop=stop, denied=denied), patch(
                        "coach_foundation.uat_exam_print.load_recovered_lesson",
                        wraps=load_recovered_lesson,
                    ) as read, patch("coach_foundation.uat_exam_print._review_pdf_reader", wraps=_review_pdf_reader) as parser:
                        with self.assertRaises(AdminPrintReviewDenied) as err:
                            self.review(doc, data, ids, auth)
                        self.assertNotIn("internal detail", str(err.exception))
                        self.assertEqual(read.call_count, int(stop > 1))
                        self.assertEqual(parser.call_count, int(stop > 2))
                        self.assertEqual(auth.call_args_list, [unittest.mock.call(*scope)] * stop)

    def test_wrong_document_selection_content_and_malformed_pdf_denied(self):
        paper, key = self.render(ExamPrintDocument.STUDENT_PAPER), self.render(ExamPrintDocument.TEACHER_ANSWER_KEY)
        for doc, data, ids in ((ExamPrintDocument.STUDENT_PAPER, key, IDS),
                               (ExamPrintDocument.TEACHER_ANSWER_KEY, paper, IDS),
                               (ExamPrintDocument.STUDENT_PAPER, paper, IDS[::-1]),
                               (ExamPrintDocument.TEACHER_ANSWER_KEY, key, IDS[::-1]),
                               (ExamPrintDocument.STUDENT_PAPER, paper, IDS[:5]),
                               (ExamPrintDocument.STUDENT_PAPER, paper[:-30], IDS)):
            with self.subTest(doc=doc, count=len(ids)), self.assertRaises(FixtureError):
                self.review(doc, data, ids)
        # A deliberately altered in-memory renderer result is internally
        # plausible but not from the exact selected curriculum. No new sample.
        from coach_foundation import uat_exam_print as module
        original = module._render_paper
        def swap(canvas, width, height, rows):
            stem, opts = rows[0]
            original(canvas, width, height, ((stem, (opts[1], opts[0], *opts[2:])), *rows[1:]))
        with patch.object(module, "_render_paper", side_effect=swap):
            bad = self.render(ExamPrintDocument.STUDENT_PAPER)
        with self.assertRaisesRegex(FixtureError, "^print source content mismatch$"):
            self.review(ExamPrintDocument.STUDENT_PAPER, bad)

    def test_noncanonical_pdf_framing_rejected_before_source_or_parser(self):
        ids = IDS[:2]
        for doc in ExamPrintDocument:
            data = self.render(doc, ids)
            self.assertEqual(self.review(doc, data, ids).question_count, len(ids))
            framing = re.search(rb"\nstartxref\n([0-9]+)\n%%EOF\n\Z", data)
            self.assertIsNotNone(framing)
            for malformed in (
                data + b"\n% synthetic hidden data marker\n",
                data + b"\n", data + b"%%EOF\n", data[:-1],
                data[:framing.start()] + b"\nstartxref\n1\n%%EOF\n",
                data[:framing.start()] + b"\nstartxref\n999999\n%%EOF\n",
                data[:framing.start()] + b"\nstartxref\n" + b"9" * 5000 + b"\n%%EOF\n",
                data[:framing.start()] + b"\n%%EOF\n" + data[framing.start():],
            ):
                auth = Mock(return_value=True)
                with self.subTest(doc=doc, length=len(malformed)), patch(
                    "coach_foundation.uat_exam_print.load_recovered_lesson"
                ) as read, patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
                    with self.assertRaisesRegex(FixtureError, "^unexpected print file framing$"):
                        self.review(doc, malformed, ids, auth)
                    read.assert_not_called()
                    parser.assert_not_called()
                    auth.assert_called_once_with(Subject.MATHS, "qc-course", "4", ids, doc)

    def test_hidden_unindexed_object_gaps_and_noncanonical_table_are_denied(self):
        def insert_before_xref(data, xref, where, payload):
            # Preserve the reader-visible document with correctly shifted
            # xref offsets and startxref. No real answer or private data.
            def adjust(match):
                offset = int(match.group(1))
                shifted = offset + (len(payload) if offset >= where else 0)
                return f"{shifted:010d} 00000 n \n".encode("ascii")
            trailer = re.sub(rb"(?m)^([0-9]{10}) 00000 n \n", adjust, data[xref:])
            trailer = re.sub(rb"\nstartxref\n[0-9]+\n%%EOF\n\Z",
                             b"\nstartxref\n" + str(xref + len(payload)).encode("ascii")
                             + b"\n%%EOF\n", trailer)
            return data[:where] + payload + data[where:xref] + trailer

        marker = b"% SYNTHETIC_UNINDEXED_MARKER\n"
        for doc in ExamPrintDocument:
            for ids in (IDS[:1], IDS):
                data = self.render(doc, ids)
                self.assertEqual(self.review(doc, data, ids).question_count, len(ids))
                xref = int(re.search(rb"\nstartxref\n([0-9]+)\n%%EOF\n\Z", data).group(1))
                trailer = data.index(b"trailer\n", xref)
                info = data.index(b"/Info ", trailer)
                first = data.index(b"1 0 obj\n")
                second = data.index(b"2 0 obj\n")
                cases = (
                    insert_before_xref(data, xref, xref, marker),
                    insert_before_xref(data, xref, xref, b"99 0 obj\n(SYNTHETIC_MARKER)\nendobj\n"),
                    insert_before_xref(data, xref, second, marker),
                    insert_before_xref(data, xref, first, marker),
                    data[:trailer] + marker + data[trailer:],
                    data[:info] + marker + data[info:],
                    data[:xref] + data[xref:].replace(b"0000000000 65535 f ", b"0000000000 00000 f ", 1),
                    data[:xref] + re.sub(rb"(?m)^[0-9]{10} 00000 n \n",
                                         b"0000000001 00000 n \n", data[xref:], count=1),
                )
                for tampered in cases:
                    auth = Mock(return_value=True)
                    with self.subTest(doc=doc, count=len(ids), size=len(tampered)), patch(
                        "coach_foundation.uat_exam_print.load_recovered_lesson"
                    ) as read, patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
                        with self.assertRaisesRegex(FixtureError, "^unexpected print object framing$"):
                            self.review(doc, tampered, ids, auth)
                        read.assert_not_called()
                        parser.assert_not_called()
                        auth.assert_called_once_with(Subject.MATHS, "qc-course", "4", ids, doc)

    def test_extractable_but_unreadable_print_layout_is_rejected(self):
        from coach_foundation import uat_exam_print as module
        for doc, renderer in ((ExamPrintDocument.STUDENT_PAPER, "_render_paper"),
                              (ExamPrintDocument.TEACHER_ANSWER_KEY, "_render_key")):
            original = getattr(module, renderer)
            ids = IDS[:2]
            for scenario in ("offpage", "overlap", "white_text", "overlay", "tiny_font"):
                def damaged(canvas, width, height, *args):
                    draw = canvas.drawString
                    if scenario == "offpage":
                        canvas.translate(1000, 0)
                    elif scenario == "overlap":
                        canvas.drawString = lambda x, y, text: draw(x, 400, text)
                    elif scenario == "white_text":
                        def white(x, y, text):
                            canvas.setFillColorRGB(1, 1, 1)
                            draw(x, y, text)
                        canvas.drawString = white
                    elif scenario == "tiny_font":
                        font = canvas.setFont
                        canvas.setFont = lambda name, size, *args, **kw: font(name, 1, *args, **kw)
                    else:
                        show = canvas.showPage
                        def covered():
                            canvas.setFillColorRGB(1, 1, 1)
                            canvas.rect(0, 0, width, height, fill=1, stroke=0)
                            show()
                        canvas.showPage = covered
                    original(canvas, width, height, *args)
                with self.subTest(doc=doc, scenario=scenario), patch.object(module, renderer, side_effect=damaged):
                    data = self.render(doc, ids)
                    # These artifacts still pass the previous text-only oracle.
                    with patch.object(module, "_verify_print_layout"):
                        self.assertEqual(self.review(doc, data, ids).question_count, 2)
                    with self.assertRaisesRegex(FixtureError, "^print visual layout mismatch$"):
                        self.review(doc, data, ids)

    def test_hidden_metadata_or_active_catalog_or_page_attachments_fail_closed(self):
        from pypdf import PdfReader
        from pypdf.generic import NameObject, TextStringObject, DictionaryObject, ArrayObject
        doc = ExamPrintDocument.STUDENT_PAPER
        data = self.render(doc)
        for mutate in (
            lambda pdf: pdf.trailer["/Info"].__setitem__(NameObject("/Subject"), TextStringObject("unexpected")),
            lambda pdf: pdf.trailer["/Root"].__setitem__(NameObject("/OpenAction"), DictionaryObject()),
            lambda pdf: pdf.pages[0].__setitem__(NameObject("/Annots"), ArrayObject()),
            lambda pdf: pdf.pages[0]["/Resources"].__setitem__(NameObject("/XObject"), DictionaryObject()),
        ):
            reader = PdfReader(BytesIO(data), strict=True)
            mutate(reader)
            with patch("coach_foundation.uat_exam_print._review_pdf_reader", return_value=reader):
                with self.assertRaises(FixtureError):
                    self.review(doc, data)


if __name__ == "__main__":
    unittest.main()
