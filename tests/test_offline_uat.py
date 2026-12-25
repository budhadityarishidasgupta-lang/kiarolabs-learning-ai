"""Offline UAT smoke checks: no credentials, network or database."""
import unittest
from coach_foundation.offline_uat import coach_case, teacher_case, run_offline_uat


class OfflineUatSmokeTests(unittest.TestCase):
    def test_student_hint_contract(self):
        case = coach_case()
        self.assertEqual(case.response.source_question_id, case.context.question_id)
        self.assertEqual(case.response.message, "Listen to the first sound. Which letter makes it?")

    def test_teacher_missing_grant_denied(self):
        self.assertEqual(teacher_case()["result"], "DENIED")

    def test_smoke_summary(self):
        self.assertEqual(run_offline_uat(), {
            "Student coach: spelling hint": "PASS",
            "Teacher assistant: unauthorized request": "DENIED",
        })


if __name__ == "__main__":
    unittest.main()
