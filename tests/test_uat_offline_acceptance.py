"""Integration/report tests. No real identities, provider, or production endpoints."""
import csv
import io
import json
from dataclasses import replace
from importlib.util import find_spec
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from coach_foundation.uat_exam_print import PrintProofUnavailable
from coach_foundation.uat_offline_acceptance import run_offline_acceptance

ROOT = Path(__file__).resolve().parents[1]
MODULE = "coach_foundation.uat_offline_acceptance"
PRINT_AVAILABLE = bool(find_spec("reportlab") and find_spec("pypdf"))
COUNTS = {
    "approved_inventory": 28, "student_pregrade": 56, "student_outage": 16,
    "student_denials": 12, "student_call_admission": 12, "student_delivery_boundary": 16, "student_context_delivery": 24, "teacher_review": 4, "teacher_delivery_boundary": 14, "maths_exam_draft": 10,
    "maths_print": 3, "teacher_denials": 33, "grammar_csv_preview": 7, "maths_csv_preview": 10, "admin_csv_review": 18, "admin_print_review": 20,
}


class OfflineAcceptanceTests(unittest.TestCase):
    def assert_no_live_claim(self, report):
        self.assertEqual(report["scope"], "OFFLINE_ONLY")
        self.assertEqual(report["release_decision"], "NO_GO")
        self.assertIs(report["live_uat_verified"], False)
        self.assertEqual(len(report["live_blockers"]), 8)
        self.assertTrue(all(b["status"] == "NOT_VERIFIED" for b in report["live_blockers"]))
        self.assertIn("three_authenticated_personas", {b["name"] for b in report["live_blockers"]})
        serialized = json.dumps(report)
        for marker in ("FRAC_Q01", "preserve", "offline-teacher", "offline-course",
                       "Think carefully about the question.", "7/5"):
            self.assertNotIn(marker, serialized)

    def test_integration_report_counts_and_explicit_release_no_go(self):
        report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "PASS" if PRINT_AVAILABLE else "BLOCKED")
        checks = {c["name"]: c for c in report["checks"]}
        self.assertEqual(set(checks), set(COUNTS))
        for name, count in COUNTS.items():
            expected = "PASS" if name not in ("maths_print", "admin_print_review") or PRINT_AVAILABLE else "BLOCKED"
            self.assertEqual(checks[name]["status"], expected)
            self.assertEqual(checks[name]["completed_cases"], count if expected == "PASS" else 0)

    def test_incomplete_or_invalid_case_count_is_not_a_pass(self):
        for count in (0, 55, 57, -1, True, 56.0, None):
            with self.subTest(count=count), patch(MODULE + "._student_pregrade", return_value=count):
                report = run_offline_acceptance()
                self.assert_no_live_claim(report)
                self.assertEqual(report["offline_status"], "FAIL")
                check = next(c for c in report["checks"] if c["name"] == "student_pregrade")
                self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    @unittest.skipUnless(PRINT_AVAILABLE, "Existing optional PDF tooling required")
    def test_wrong_rendered_answer_or_student_option_is_not_a_print_pass(self):
        import coach_foundation.uat_exam_print as renderer
        original_key = renderer._render_key
        original_paper = renderer._render_paper

        def wrong_key(canvas, width, height, rows, lesson_id, source):
            letter, answer, source_id = rows[0]
            bad = ("B" if letter == "A" else "A", answer, source_id)
            original_key(canvas, width, height, (bad, *rows[1:]), lesson_id, source)

        def wrong_paper(canvas, width, height, rows):
            stem, options = rows[0]
            bad = (stem, (options[1], options[0], *options[2:]))
            original_paper(canvas, width, height, (bad, *rows[1:]))

        for callback, corruption in (("_render_key", wrong_key), ("_render_paper", wrong_paper)):
            with self.subTest(callback=callback), patch.object(renderer, callback, side_effect=corruption):
                report = run_offline_acceptance()
            self.assert_no_live_claim(report)
            self.assertEqual(report["offline_status"], "FAIL")
            check = next(c for c in report["checks"] if c["name"] == "maths_print")
            self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_csv_wrong_key_or_guessed_mapping_is_not_a_pass(self):
        from coach_foundation.uat_teacher_drafts import draft_grammar_csv
        def corrupt(field, value):
            def callback(*args, **kwargs):
                draft = draft_grammar_csv(*args, **kwargs)
                reader = csv.DictReader(io.StringIO(draft.csv_text), strict=True)
                rows = list(reader)
                rows[0][field] = value
                out = io.StringIO(newline="")
                writer = csv.DictWriter(out, fieldnames=reader.fieldnames)
                writer.writeheader()
                writer.writerows(rows)
                return replace(draft, csv_text=out.getvalue())
            return callback
        for field, value in (("correct_option", "D"), ("lesson_name", "unverified")):
            with self.subTest(field=field), patch(MODULE + ".draft_grammar_csv", side_effect=corrupt(field, value)):
                report = run_offline_acceptance()
            self.assert_no_live_claim(report)
            self.assertEqual(report["offline_status"], "FAIL")
            check = next(c for c in report["checks"] if c["name"] == "grammar_csv_preview")
            self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_maths_csv_corruption_or_complete_import_header_fails_check(self):
        from coach_foundation.uat_teacher_drafts import draft_maths_csv
        def corrupt(field, value):
            def callback(*args, **kwargs):
                draft = draft_maths_csv(*args, **kwargs)
                reader = csv.DictReader(io.StringIO(draft.csv_text), strict=True)
                rows = list(reader)
                rows[0][field] = value
                columns = list(reader.fieldnames)
                if field not in columns:
                    columns.append(field)
                out = io.StringIO(newline="")
                writer = csv.DictWriter(out, fieldnames=columns)
                writer.writeheader()
                writer.writerows(rows)
                return replace(draft, csv_text=out.getvalue())
            return callback
        for field, value in (("correct_option", "D"), ("topic", ""),
                             ("difficulty", "Core"), ("question_id", "wrong-id")):
            with self.subTest(field=field), patch(MODULE + ".draft_maths_csv", side_effect=corrupt(field, value)):
                report = run_offline_acceptance()
            self.assert_no_live_claim(report)
            self.assertEqual(report["offline_status"], "FAIL")
            check = next(c for c in report["checks"] if c["name"] == "maths_csv_preview")
            self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_admin_review_incorrect_summary_is_not_a_pass(self):
        from coach_foundation.csv_inspection import review_admin_csv_draft
        def corrupt(*args, **kwargs):
            report = review_admin_csv_draft(*args, **kwargs)
            return replace(report, question_count=report.question_count - 1)
        with patch(MODULE + ".review_admin_csv_draft", side_effect=corrupt):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "admin_csv_review")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    @unittest.skipUnless(PRINT_AVAILABLE, "Existing local PDF tools required")
    def test_admin_print_wrong_summary_not_a_pass(self):
        from coach_foundation.uat_exam_print import review_admin_fraction_pdf
        def corrupt(*args, **kwargs):
            report = review_admin_fraction_pdf(*args, **kwargs)
            return replace(report, page_count=report.page_count + 1)
        with patch(MODULE + ".review_admin_fraction_pdf", side_effect=corrupt):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "admin_print_review")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    @unittest.skipUnless(PRINT_AVAILABLE, "Existing local print tools required")
    def test_print_visual_layout_check_bypass_fails_acceptance(self):
        with patch("coach_foundation.uat_exam_print._verify_print_layout"):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "admin_print_review")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_admin_late_revocation_bypass_fails_acceptance(self):
        from coach_foundation.csv_inspection import review_admin_csv_draft
        from coach_foundation.uat_exam_print import review_admin_fraction_pdf
        for name, actual in (("admin_csv_review", review_admin_csv_draft),
                             ("admin_print_review", review_admin_fraction_pdf)):
            if name == "admin_print_review" and not PRINT_AVAILABLE:
                continue
            def bypass(*args, **kwargs):
                authorize = kwargs.get("authorize_admin")
                if authorize is not None:
                    checks = 0
                    def ignore_final(*scope):
                        nonlocal checks
                        checks += 1
                        result = authorize(*scope)
                        return True if checks == 3 else result
                    kwargs["authorize_admin"] = ignore_final
                return actual(*args, **kwargs)
            with self.subTest(name=name), patch(MODULE + "." + actual.__name__, side_effect=bypass):
                report = run_offline_acceptance()
            self.assert_no_live_claim(report)
            self.assertEqual(report["offline_status"], "FAIL")
            check = next(c for c in report["checks"] if c["name"] == name)
            self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_admission_bypass_is_not_an_offline_acceptance_pass(self):
        from coach_foundation.uat_student_reply import request_student_reply
        def bypass(*args, **kwargs):
            # Simulate adapter regression ignoring the trusted admission.
            if kwargs.get("admit_call") is not None:
                kwargs["admit_call"] = lambda *_: True
            return request_student_reply(*args, **kwargs)
        with patch(MODULE + ".request_student_reply", side_effect=bypass):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "student_call_admission")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_revocation_bypass_is_not_an_offline_acceptance_pass(self):
        from coach_foundation.uat_student_reply import request_student_reply
        def bypass(*args, **kwargs):
            # Simulate adapter regression ignoring ongoing learner revocation.
            if kwargs.get("authorize") is not None:
                kwargs["authorize"] = lambda *_: True
            return request_student_reply(*args, **kwargs)
        with patch(MODULE + ".request_student_reply", side_effect=bypass):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "student_delivery_boundary")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_direct_context_delivery_bypass_fails_acceptance(self):
        from coach_foundation.uat_student_context import build_authorized_student_context
        def bypass(*args, **kwargs):
            authorize = kwargs.get("authorize")
            if authorize is not None:
                def ignore_denial(*scope):
                    authorize(*scope)
                    return True
                kwargs["authorize"] = ignore_denial
            return build_authorized_student_context(*args, **kwargs)
        with patch(MODULE + ".build_authorized_student_context", side_effect=bypass):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "student_context_delivery")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_teacher_delivery_bypass_is_not_an_offline_acceptance_pass(self):
        from coach_foundation.uat_teacher_drafts import review_course_snapshot
        def bypass(*args, **kwargs):
            verifier = kwargs.get("verify_course_lesson")
            if verifier is not None:
                # Simulate ignoring a subsequent denial/mutating decision.
                kwargs["verify_course_lesson"] = lambda *_: True
            return review_course_snapshot(*args, **kwargs)
        with patch(MODULE + ".review_course_snapshot", side_effect=bypass):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        check = next(c for c in report["checks"] if c["name"] == "teacher_delivery_boundary")
        self.assertEqual((check["status"], check["completed_cases"]), ("FAIL", 0))

    def test_missing_optional_renderer_reports_blocked_not_pass(self):
        with patch(MODULE + "._maths_print", side_effect=PrintProofUnavailable("private path")):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "BLOCKED")
        self.assertNotIn("private path", json.dumps(report))
        self.assertEqual(next(c for c in report["checks"] if c["name"] == "maths_print")["status"], "BLOCKED")

    def test_execution_failure_is_not_hidden_by_other_checks_or_blocker(self):
        with patch(MODULE + "._student_pregrade", side_effect=RuntimeError("private internal details")), \
             patch(MODULE + "._maths_print", side_effect=PrintProofUnavailable("private path")):
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        statuses = {check["name"]: check["status"] for check in report["checks"]}
        self.assertEqual(statuses["student_pregrade"], "FAIL")
        self.assertEqual(statuses["maths_print"], "BLOCKED")
        self.assertEqual(statuses["teacher_denials"], "PASS")
        self.assertNotIn("private", json.dumps(report))

    def test_missing_fixture_inventory_fails_without_exercising_other_paths(self):
        with patch(MODULE + ".load_recovered_lesson", side_effect=ValueError("private fixture text")), \
             patch(MODULE + "._student_pregrade") as student, patch(MODULE + "._maths_print") as print_proof:
            report = run_offline_acceptance()
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        self.assertEqual([c["name"] for c in report["checks"]], ["approved_inventory"])
        student.assert_not_called()
        print_proof.assert_not_called()
        self.assertNotIn("private", json.dumps(report))

    def test_cli_audit_guard_and_exit_code(self):
        run = subprocess.run([sys.executable, "-B", "-m", MODULE], cwd=ROOT,
                             capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0 if PRINT_AVAILABLE else 2, run.stderr)
        report = json.loads(run.stdout)
        self.assert_no_live_claim(report)
        guard = next(c for c in report["checks"] if c["name"] == "process_audit_guard")
        self.assertEqual(guard["status"], "PASS")
        self.assertEqual(guard["completed_cases"], 1)

    def test_cli_guard_detects_even_caught_prohibited_operations(self):
        # Attempt only local test file creation and socket construction. Audit
        # hook must block both before side effect; never connect to any endpoint.
        script = """
import socket, sys
import coach_foundation.uat_offline_acceptance as harness
original = harness.run_offline_acceptance
def injected():
    result = original()
    for operation in (lambda: open(sys.argv[1], "w"), lambda: socket.socket()):
        try:
            resource = operation()
        except harness.OfflineAcceptanceFailure:
            continue
        else:
            resource.close()
            raise AssertionError("guard failed to block test operation")
    return result
harness.run_offline_acceptance = injected
raise SystemExit(harness.main())
"""
        with tempfile.TemporaryDirectory() as directory:
            probe = Path(directory) / "must-not-exist"
            run = subprocess.run([sys.executable, "-B", "-c", script, str(probe)],
                                 cwd=ROOT, capture_output=True, text=True, timeout=30)
            self.assertFalse(probe.exists())
        self.assertEqual(run.returncode, 1, run.stderr)
        report = json.loads(run.stdout)
        self.assert_no_live_claim(report)
        self.assertEqual(report["offline_status"], "FAIL")
        guard = next(c for c in report["checks"] if c["name"] == "process_audit_guard")
        self.assertEqual(guard["status"], "FAIL")
        self.assertEqual(guard["completed_cases"], 0)


if __name__ == "__main__":
    unittest.main()
