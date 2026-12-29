"""Offline CSV syntax probes, not a curriculum sample or importer contract."""
import csv
import io
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from coach_foundation.contracts import Subject
from coach_foundation.csv_inspection import (
    AdminCsvReviewDenied, inspect_lesson_csv, review_admin_csv_draft,
)
from coach_foundation.teacher_gate import TeacherAction, TeacherRequest, VerifiedTeacherGrant
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson
from coach_foundation.uat_teacher_drafts import draft_grammar_csv, draft_maths_csv


class CsvInspectionTests(unittest.TestCase):
    def inspect(self, data: bytes):
        # Generic synthetic columns deliberately avoid any assumed app schema.
        with TemporaryDirectory() as directory:
            path = Path(directory) / "probe.csv"
            path.write_bytes(data)
            try:
                return inspect_lesson_csv(path)
            finally:
                self.assertEqual(path.read_bytes(), data)

    def test_malformed_header_or_data_quoting_is_rejected(self):
        for data in (
            b'"col_a"x,col_b\nvalue,cell\n',
            b'col_a,col_b\n"value"x,cell\n',
            b'col_a,col_b\nvalue,"unterminated',
            b'col_a,col_b\nfirst,second\nthird,"unterminated',
            b'col_a,col_b\n"unterminated,cell',
        ):
            with self.subTest(data=data), self.assertRaisesRegex(
                ValueError, "^malformed CSV quoting or record structure$"
            ):
                self.inspect(data)

    def test_valid_bom_quoted_comma_newline_and_escaped_quote(self):
        data = (b'\xef\xbb\xbfcol_a,col_b\r\n'
                b'"a,b","line one\r\nline two"\r\n'
                b'"a""b","  "\r\n')
        result = self.inspect(data)
        self.assertEqual(result.columns, ("col_a", "col_b"))
        self.assertEqual(result.rows, 2)
        self.assertEqual(result.empty_cells, {"col_a": 0, "col_b": 1})
        self.assertEqual(result.duplicate_headers, ())

    def test_existing_header_and_width_checks(self):
        for data in (
            b'', b'col_a,\nvalue,cell\n', b'col_a,col_a\nvalue,cell\n',
            b'col_a,col_b\nvalue\n', b'col_a,col_b\nvalue,cell,extra\n',
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.inspect(data)


class AdminCsvReviewTests(unittest.TestCase):
    def setUp(self):
        self.drafts = {}
        for subject, lid, render in ((Subject.MATHS, "4", draft_maths_csv),
                                     (Subject.GRAMMAR, "10", draft_grammar_csv)):
            act = TeacherAction.LESSON_DRAFT
            grant = VerifiedTeacherGrant("test-teacher", subject.value,
                                         frozenset({"test-course"}), frozenset(), frozenset({act}))
            req = TeacherRequest("test-teacher", subject.value, "test-course", act)
            draft = render(grant, req, lid, enabled=True,
                           verify_course_lesson=lambda r, l: r == req and l == lid)
            self.drafts[subject] = draft

    def review(self, subject, draft=None, **options):
        orig = self.drafts[subject]
        if draft is None:
            draft = orig
        params = dict(enabled=True, authorize_admin=lambda *args: args == (subject, "test-course", orig.lesson_id))
        params.update(options)
        return review_admin_csv_draft(subject, "test-course", orig.lesson_id, draft, **params)

    def test_exact_authorized_subject_only_and_no_content_or_mutation_capability(self):
        for subject, expected_rows in ((Subject.MATHS, 10), (Subject.GRAMMAR, 7)):
            draft = self.drafts[subject]
            scope = (subject, "test-course", draft.lesson_id)
            auth = Mock(return_value=True)
            with patch("coach_foundation.csv_inspection.load_recovered_lesson",
                       wraps=load_recovered_lesson) as load:
                result = self.review(subject, authorize_admin=auth)
                load.assert_called_once_with(subject, draft.lesson_id)
                self.assertEqual(auth.call_args_list, [unittest.mock.call(*scope)] * 3)
            self.assertEqual(asdict(result), {
                "subject": subject, "lesson_id": draft.lesson_id,
                "question_count": expected_rows, "unresolved_columns": draft.unresolved_columns,
                "upload_allowed": False, "status": "SOURCE_MATCHED_INCOMPLETE_DRAFT",
            })
            self.assertNotIn("csv_text", repr(result))
            self.assertNotIn("FRAC_Q01", repr(result))

    def test_admin_revocation_or_unavailable_decision_before_inspection_and_delivery(self):
        for subject, draft in self.drafts.items():
            scope = (subject, "test-course", draft.lesson_id)
            for stop in (1, 2, 3):
                for denied in (False, None, 1, RuntimeError("internal detail")):
                    auth = Mock(side_effect=[True] * (stop - 1) + [denied])
                    with self.subTest(subject=subject, stop=stop, denied=denied), patch(
                        "coach_foundation.csv_inspection.load_recovered_lesson",
                        wraps=load_recovered_lesson,
                    ) as read, patch("coach_foundation.csv_inspection.csv.reader", wraps=csv.reader) as parser:
                        with self.assertRaises(AdminCsvReviewDenied) as err:
                            self.review(subject, authorize_admin=auth)
                        self.assertNotIn("internal detail", str(err.exception))
                        self.assertEqual(read.call_count, int(stop > 1))
                        self.assertEqual(parser.call_count, int(stop > 2))
                        self.assertEqual(auth.call_args_list, [unittest.mock.call(*scope)] * stop)

    def test_mutated_artifact_after_authorization_cannot_receive_matching_summary(self):
        for subject, original in self.drafts.items():
            scope = (subject, "test-course", original.lesson_id)
            fields = (
                ("subject", Subject.SPELLING), ("subject", subject.value),
                ("lesson_id", "other"), ("upload_allowed", True),
                ("question_count", original.question_count + 1),
                ("csv_text", "synthetic changed artifact"), ("csv_text", "x" * 65537),
                ("unresolved_columns", ()), ("review_status", "synthetic changed status"),
                (("source_question_ids", ()) if subject is Subject.GRAMMAR
                 else ("expected_columns", ())),
            )
            for stop in (2, 3):
                for name, value in fields:
                    draft = replace(original)
                    events = []
                    def auth(*args):
                        events.append(args)
                        if len(events) == stop:
                            object.__setattr__(draft, name, value)
                        return True
                    with self.subTest(subject=subject, stage=stop, field=name), patch(
                        "coach_foundation.csv_inspection.load_recovered_lesson",
                        wraps=load_recovered_lesson,
                    ) as read, patch("coach_foundation.csv_inspection.csv.reader", wraps=csv.reader) as parser:
                        with self.assertRaises(FixtureError):
                            self.review(subject, draft, authorize_admin=auth)
                        read.assert_called_once_with(subject, original.lesson_id)
                        self.assertEqual(parser.call_count, int(stop == 3))
                        self.assertEqual(events, [scope] * stop)

    def test_default_off_student_teacher_wrong_course_subject_lesson_and_untrusted_decisions(self):
        draft = self.drafts[Subject.MATHS]
        scope = (Subject.MATHS, "test-course", "4")
        def decision(role):
            # Synthetic external authentication decision ONLY, not an issuer.
            return lambda *args: role == "admin" and args == scope
        def broken(*args):
            raise RuntimeError("credential-like internal detail")
        cases = (
            (scope, {}), (scope, {"enabled": 1, "authorize_admin": decision("admin")}),
            (scope, {"enabled": True}),
            (scope, {"enabled": True, "authorize_admin": decision("student")}),
            (scope, {"enabled": True, "authorize_admin": decision("teacher")}),
            (scope, {"enabled": True, "authorize_admin": lambda *_: 1}),
            (scope, {"enabled": True, "authorize_admin": broken}),
            (("maths", "test-course", "4"), {"enabled": True, "authorize_admin": lambda *_: True}),
            ((Subject.SPELLING, "test-course", "4"), {"enabled": True, "authorize_admin": lambda *_: True}),
            ((Subject.MATHS, "other-course", "4"), {"enabled": True, "authorize_admin": decision("admin")}),
            ((Subject.MATHS, "test-course", "10"), {"enabled": True, "authorize_admin": decision("admin")}),
            ((Subject.GRAMMAR, "test-course", "4"), {"enabled": True, "authorize_admin": decision("admin")}),
            ((Subject.MATHS, " ", "4"), {"enabled": True, "authorize_admin": lambda *_: True}),
        )
        with patch("coach_foundation.csv_inspection.load_recovered_lesson") as load:
            for params, kwargs in cases:
                with self.subTest(params=params), self.assertRaises(AdminCsvReviewDenied) as err:
                    review_admin_csv_draft(*params, draft, **kwargs)
                self.assertNotIn("internal detail", str(err.exception))
            load.assert_not_called()

    def test_mismatched_artifacts_denied_before_source_read(self):
        original = self.drafts[Subject.MATHS]
        for draft in (self.drafts[Subject.GRAMMAR], replace(original, lesson_id="10"),
                      replace(original, subject=Subject.GRAMMAR), replace(original, csv_text="x" * 65537),
                      replace(original, unresolved_columns=()), replace(original, expected_columns=()),
                      replace(original, question_count=True), {"subject": "maths"}):
            with patch("coach_foundation.csv_inspection.load_recovered_lesson") as load:
                with self.assertRaises(FixtureError):
                    self.review(Subject.MATHS, draft)
                load.assert_not_called()

    def test_every_cell_width_order_count_key_and_unavailable_metadata_are_checked(self):
        for subject in (Subject.MATHS, Subject.GRAMMAR):
            orig = self.drafts[subject]
            reader = csv.reader(io.StringIO(orig.csv_text), strict=True)
            header, *rows = list(reader)
            def encode(h, r):
                out = io.StringIO(newline="")
                writer = csv.writer(out)
                writer.writerow(h)
                writer.writerows(r)
                return out.getvalue()
            cases = [
                encode(header, [*rows, rows[-1]]), encode(header, rows[:-1]),
                encode(header, [rows[1], rows[0], *rows[2:]]),
                encode(header, [[*rows[0], "extra"], *rows[1:]]),
                encode(header, [rows[0][:-1], *rows[1:]]),
                encode(header + ["extra"], rows), orig.csv_text + '\n"unterminated',
            ]
            key = header.index("correct_option")
            bad = list(rows[0]); bad[key] = "A" if bad[key] != "A" else "B"
            cases.append(encode(header, [bad, *rows[1:]]))
            if subject is Subject.GRAMMAR:
                bad = list(rows[0]); bad[header.index("lesson_name")] = "invented"
                cases.append(encode(header, [bad, *rows[1:]]))
            else:
                cases.append(encode([*header, "topic", "difficulty"], [r + ["", ""] for r in rows]))
            for csv_text in cases:
                with self.subTest(subject=subject), self.assertRaises(FixtureError):
                    self.review(subject, replace(orig, csv_text=csv_text))
            with self.assertRaises(FixtureError):
                self.review(subject, replace(orig, question_count=orig.question_count - 1))
        grammar = self.drafts[Subject.GRAMMAR]
        with self.assertRaises(FixtureError):
            self.review(Subject.GRAMMAR, replace(grammar, source_question_ids=grammar.source_question_ids[::-1]))

    def test_tampered_approved_snapshot_fails_closed(self):
        with patch("pathlib.Path.read_bytes", return_value=b"unapproved"):
            with self.assertRaisesRegex(FixtureError, "^approved fixture integrity check failed$"):
                self.review(Subject.MATHS)


if __name__ == "__main__":
    unittest.main()
