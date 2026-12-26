"""Verify recovered source shapes locally. No network, DB, auth or model calls."""
import json
import re
import unittest
from fractions import Fraction
from pathlib import Path
from unittest.mock import patch

from coach_foundation.contracts import Subject
from coach_foundation.uat_curriculum import (
    FixtureError, load_recovered_lesson, parse_recovered_lesson,
)

ROOT = Path(__file__).resolve().parents[1] / "fixtures" / "uat"


def source(module):
    return json.loads((ROOT / "recovered" / (module + ".json")).read_text(encoding="utf-8"))


def changed_row(module, mutate):
    outer = source(module)
    inner = json.loads(outer["raw"]["text"])
    mutate(inner[0]["lesson_content"])
    outer["raw"]["text"] = json.dumps(inner)
    return json.dumps(outer)


class RecoveredCurriculumTests(unittest.TestCase):
    def test_exact_inventory_counts_and_question_ids(self):
        for subject, lesson_id, count, first, last in (
            (Subject.SPELLING, "869", 9, "932", "940"),
            (Subject.SYNONYMS, "1", 2, "1", "2"),
            (Subject.MATHS, "4", 10, "FRAC_Q01", "FRAC_Q10"),
            (Subject.GRAMMAR, "10", 7, "342", "448"),
        ):
            with self.subTest(subject=subject):
                lesson = load_recovered_lesson(subject, lesson_id)
                self.assertEqual((lesson.subject, lesson.lesson_id), (subject, lesson_id))
                self.assertEqual(len(lesson.items), count)
                self.assertEqual((lesson.items[0].question_id, lesson.items[-1].question_id), (first, last))
                self.assertEqual(lesson.question(last), lesson.items[-1])

    def test_words_recovered_values_match_preexisting_snapshot(self):
        earlier = json.loads((ROOT / "words" / "starter_words.json").read_text(encoding="utf-8"))
        lesson = load_recovered_lesson(Subject.SYNONYMS, "1")
        self.assertEqual(
            [{"word": i.source_text, "correct_answer": i.answer, "hint": i.hint, "example": i.example}
             for i in lesson.items], earlier["items"]
        )

    def test_math_correct_keys_match_independent_fraction_arithmetic(self):
        lesson = load_recovered_lesson(Subject.MATHS, "4")
        for item in lesson.items:
            with self.subTest(question=item.question_id):
                left, right = re.fullmatch(r"(\d+/\d+) \+ (\d+/\d+) = \?", item.source_text).groups()
                expected = Fraction(left) + Fraction(right)
                self.assertEqual(Fraction(item.answer), expected)
                self.assertEqual(sum(Fraction(choice) == expected for choice in item.options), 1)

    def test_spelling_and_grammar_preserve_actual_source_fields(self):
        spelling = load_recovered_lesson(Subject.SPELLING, "869")
        grammar = load_recovered_lesson(Subject.GRAMMAR, "10")
        self.assertEqual(spelling.question("932").answer, "preserve")
        self.assertIn("preserve", spelling.question("932").example)
        self.assertIsNone(grammar.question("342").hint)  # No fabricated hint.
        self.assertEqual(grammar.question("342").answer, "Every Saturday we go to swimming lessons.")
        self.assertNotIn("preserve", repr(spelling.question("932")))

    def test_wrong_subject_or_lesson_rejected_before_io(self):
        with patch("pathlib.Path.read_text", side_effect=AssertionError("unexpected read")):
            for subject, lesson in (
                (Subject.SPELLING, "1"), (Subject.SYNONYMS, "869"),
                (Subject.NVR, "1"), (Subject.COMPREHENSION, "1"),
                ("spelling", "869"), (Subject.MATHS, "../../spelling"),
                (Subject.MATHS, 4),
            ):
                with self.subTest(subject=subject, lesson=lesson), self.assertRaises(FixtureError):
                    load_recovered_lesson(subject, lesson)

    def test_exact_question_scope_no_fallback(self):
        lesson = load_recovered_lesson(Subject.SPELLING, "869")
        for key in ("1", "932 ", 932, "", "../932"):
            with self.subTest(key=key), self.assertRaises(FixtureError):
                lesson.question(key)

    def test_reject_cross_subject_payload_and_invalid_provenance(self):
        with self.assertRaises(FixtureError):
            parse_recovered_lesson(Subject.SYNONYMS, "1", json.dumps(source("spelling")))
        for key, value in (("source", "unknown"), ("lesson_id", True), ("module", "grammar")):
            outer = source("words")
            outer[key] = value
            with self.subTest(key=key), self.assertRaises(FixtureError):
                parse_recovered_lesson(Subject.SYNONYMS, "1", json.dumps(outer))

    def test_malformed_rows_and_duplicate_ids_rejected(self):
        changes = (
            lambda rows: rows.append(rows[0]),
            lambda rows: rows[0].pop("hint"),
            lambda rows: rows[0].update({"hint": ""}),
            lambda rows: rows[0].update({"word_id": True}),
            lambda rows: rows[0].update({"unexpected_field": "x"}),
            lambda rows: rows.clear(),
        )
        for mutate in changes:
            with self.subTest(mutate=mutate), self.assertRaises(FixtureError):
                parse_recovered_lesson(Subject.SYNONYMS, "1", changed_row("words", mutate))

    def test_invalid_math_answers_padding_and_visual_evidence_rejected(self):
        changes = (
            lambda rows: rows[0].update({"correct_option": "E"}),
            lambda rows: rows[0]["options"].__setitem__(4, "0"),
            lambda rows: rows[0]["options"].__setitem__(1, rows[0]["options"][0]),
            lambda rows: rows[0].update({"asset_ref": "unverified.png"}),
            lambda rows: rows[0].update({"question_id": ""}),
        )
        for mutate in changes:
            with self.subTest(mutate=mutate), self.assertRaises(FixtureError):
                parse_recovered_lesson(Subject.MATHS, "4", changed_row("math", mutate))

    def test_bad_json_and_missing_file_fail_closed(self):
        for bad in ("not json", '{"module":"words","module":"words"}', "null"):
            with self.subTest(bad=bad), self.assertRaises(FixtureError):
                parse_recovered_lesson(Subject.SYNONYMS, "1", bad)
        with patch("pathlib.Path.read_text", side_effect=FileNotFoundError):
            with self.assertRaises(FixtureError):
                load_recovered_lesson(Subject.SYNONYMS, "1")


if __name__ == "__main__":
    unittest.main()
