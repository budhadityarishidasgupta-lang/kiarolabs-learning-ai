"""Offline stdlib tests: python -m unittest discover -s tests -p test_coach_foundation.py"""
import unittest
from coach_foundation.contracts import CoachContext, CoachReply, Mode, Subject, validate_context, validate_reply


def example(**changes):
    values = dict(subject=Subject.SPELLING, lesson_id="l1", question_id="q1",
                  mode=Mode.HINT, verified_context="A word and its authorised hint")
    values.update(changes)
    return CoachContext(**values)


class CoachContractTests(unittest.TestCase):
    def test_valid_context(self):
        validate_context(example())

    def test_missing_lesson_rejected(self):
        with self.assertRaises(ValueError):
            validate_context(example(lesson_id=""))

    def test_ungraded_mistake_rejected(self):
        with self.assertRaises(ValueError):
            validate_context(example(mode=Mode.MISTAKE))

    def test_nvr_without_image_rejected(self):
        with self.assertRaises(ValueError):
            validate_context(example(subject=Subject.NVR))

    def test_mismatched_response_rejected(self):
        with self.assertRaises(ValueError):
            validate_reply(example(), CoachReply(Mode.HINT, "other", "Try the first syllable."))

    def test_valid_reply(self):
        validate_reply(example(), CoachReply(Mode.HINT, "q1", "Consider the first syllable."))


if __name__ == "__main__":
    unittest.main()
