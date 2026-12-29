"""Offline stdlib tests: python -m unittest discover -s tests -p test_coach_foundation.py"""
import unittest
from dataclasses import replace
from types import SimpleNamespace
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

    def test_evidence_flags_reject_coercion_in_all_modes(self):
        for malformed in ("false", "true", 0, 1, None, [], [True], {"verified": True}):
            for field in ("authoritative_grading_available", "visual_evidence_available"):
                for context in (example(), example(mode=Mode.MISTAKE, authoritative_grading_available=True),
                                example(subject=Subject.NVR, visual_evidence_available=True)):
                    with self.subTest(field=field, mode=context.mode, subject=context.subject, value=malformed):
                        with self.assertRaises(ValueError):
                            validate_context(replace(context, **{field: malformed}))

    def test_exact_true_evidence_preserves_typed_contract(self):
        # These are type-shape examples, not evidence that grading or NVR is live.
        validate_context(example(mode=Mode.MISTAKE, authoritative_grading_available=True))
        validate_context(example(subject=Subject.NVR, visual_evidence_available=True))
        both = example(subject=Subject.NVR, mode=Mode.MISTAKE,
                       authoritative_grading_available=True, visual_evidence_available=True)
        validate_context(both)
        for flag in ("authoritative_grading_available", "visual_evidence_available"):
            with self.assertRaises(ValueError):
                validate_context(replace(both, **{flag: False}))

    def test_context_rejects_malformed_identifiers_and_text(self):
        for field in ("lesson_id", "question_id"):
            for malformed in ("", " ", " q1", "q1 ", 1, True, None, ["q1"], "x" * 129):
                with self.subTest(field=field, value=malformed):
                    with self.assertRaises(ValueError):
                        validate_context(example(**{field: malformed}))
        for malformed in (None, 42, ["text"], "", "  ", "x" * 4001):
            with self.assertRaises(ValueError):
                validate_context(example(verified_context=malformed))
        with self.assertRaises(ValueError):
            validate_context(SimpleNamespace(**vars(example())))

    def test_reply_rejects_raw_enum_and_untyped_envelope(self):
        context = example()
        reply = CoachReply(Mode.HINT, "q1", "Consider the first syllable.")
        with self.assertRaises(ValueError):
            validate_reply(context, replace(reply, mode="hint"))
        with self.assertRaises(ValueError):
            validate_reply(context, SimpleNamespace(**vars(reply)))
        for field in ("message", "follow_up_question", "refusal_reason", "source_question_id"):
            for malformed in (None, 42, True, [], ["text"], {"text": "hint"}):
                with self.subTest(field=field, value=malformed):
                    with self.assertRaises(ValueError):
                        validate_reply(context, replace(reply, **{field: malformed}))

    def test_valid_reply(self):
        validate_reply(example(), CoachReply(Mode.HINT, "q1", "Consider the first syllable."))


if __name__ == "__main__":
    unittest.main()
