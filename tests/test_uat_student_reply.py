"""Offline adapter tests: synthetic callbacks only, no live provider or login."""
from dataclasses import replace
from fractions import Fraction
from itertools import combinations
import unittest
from unittest.mock import Mock, patch

from coach_foundation.contracts import CoachContext, CoachReply, Mode, Subject
from coach_foundation.uat_curriculum import load_recovered_lesson
from coach_foundation.uat_student_context import StudentContextDenied
from coach_foundation.uat_student_reply import ProviderCallStage, request_student_reply

SCOPE = (Subject.SPELLING, "869", "932", Mode.HINT)


def _offline_admission(stage, *scope):
    # Synthetic admission ONLY; no real cost control or provider.
    return isinstance(stage, ProviderCallStage)


def invoke(scope=SCOPE, *, provider=None, review=None, authorize=None, enabled=True,
           admit_call=_offline_admission):
    return request_student_reply(
        *scope, authorize=(authorize if authorize is not None else lambda *args: args == scope),
        enabled=enabled, provider=provider, safety_review=review, admit_call=admit_call,
    )


class StudentReplyTests(unittest.TestCase):
    def assert_fallback(self, result, scope=SCOPE):
        self.assertEqual(result.mode, scope[3])
        self.assertEqual(result.source_question_id, scope[2])
        self.assertEqual(result.refusal_reason, "coach_unavailable")
        self.assertIn("unavailable", result.message)
        self.assertEqual(result.follow_up_question, "")

    def test_missing_denied_nonliteral_or_throwing_admission_never_invokes_provider(self):
        def broken(*args):
            raise RuntimeError("private budget detail")
        for admission in (None, True, lambda *_: False, lambda *_: 1,
                          lambda *_: "approved", broken):
            provider, review = Mock(), Mock()
            result = invoke(provider=provider, review=review, admit_call=admission)
            self.assert_fallback(result)
            self.assertNotIn("budget", result.message)
            provider.assert_not_called(); review.assert_not_called()
        for use_provider in (True, False):
            provider, review = Mock(), Mock()
            self.assert_fallback(invoke(provider=provider, review=review,
                                        admit_call=provider if use_provider else review))
            provider.assert_not_called(); review.assert_not_called()
        shared = Mock(return_value=True)
        provider, review = Mock(), Mock()
        self.assert_fallback(invoke(provider=provider, review=review, authorize=shared, admit_call=shared))
        shared.assert_called_once_with(*SCOPE)
        provider.assert_not_called(); review.assert_not_called()

    def test_aliases_between_any_trusted_dependencies_stop_before_external_operations(self):
        # A variadic callback reused as learner authorization and safety
        # reviewer previously affirmed a proposal without independent review.
        roles = ("authorize", "provider", "review", "admit_call")
        proposal = CoachReply(Mode.HINT, "932", "Listen carefully before trying again.")
        for left, right in combinations(roles, 2):
            for method_alias in (False, True):
                events = []
                class Shared:
                    def callback(self, *args):
                        events.append(("shared", args))
                        return proposal if len(args) == 1 else True
                instance = Shared()
                first = instance.callback
                second = instance.callback if method_alias else first
                if method_alias:
                    self.assertIsNot(first, second)
                callbacks = {
                    "authorize": Mock(side_effect=lambda *args: events.append(("auth", args)) or True),
                    "provider": Mock(side_effect=lambda *args: events.append(("provider", args)) or proposal),
                    "review": Mock(side_effect=lambda *args: events.append(("review", args)) or True),
                    "admit_call": Mock(side_effect=lambda *args: events.append(("admit", args)) or True),
                }
                callbacks[left], callbacks[right] = first, second
                with self.subTest(left=left, right=right, bound_method=method_alias):
                    result = invoke(**callbacks)
                    self.assert_fallback(result)
                    # Only the original exact scope authorization is called;
                    # no admission, no provider context, no reviewer payload.
                    self.assertEqual(len(events), 1)
                    self.assertEqual(events[0][1], SCOPE)

    def test_distinct_bound_methods_keep_valid_offline_workflow(self):
        proposal = CoachReply(Mode.HINT, "932", "Listen carefully before trying again.")
        class Callbacks:
            def auth(self, *scope): return scope == SCOPE
            def provider(self, context): return proposal
            def review(self, context, reply): return reply == proposal
            def admit(self, stage, *scope): return scope == SCOPE
        callbacks = Callbacks()
        self.assertEqual(invoke(authorize=callbacks.auth, provider=callbacks.provider,
                                review=callbacks.review, admit_call=callbacks.admit), proposal)

    def test_admission_order_exact_scope_and_no_payload(self):
        for scope in (SCOPE, (Subject.SYNONYMS, "1", "1", Mode.EXPLAIN),
                      (Subject.MATHS, "4", "FRAC_Q01", Mode.HINT),
                      (Subject.GRAMMAR, "10", "342", Mode.EXPLAIN)):
            proposal = CoachReply(scope[3], scope[2], "Think carefully about the question.")
            events = []
            def auth(*args):
                events.append("authorize")
                return args == scope
            def admit(stage, *args):
                self.assertEqual(args, scope)
                events.append(stage)
                return True
            def provider(context):
                events.append("provider")
                return proposal
            def review(context, reply):
                events.append("review")
                return reply == proposal
            self.assertEqual(invoke(scope, provider=provider, review=review,
                                    authorize=auth, admit_call=admit), proposal)
            self.assertEqual(events, ["authorize", "authorize", ProviderCallStage.COACH,
                                      "authorize", "provider", "authorize",
                                      ProviderCallStage.SAFETY_REVIEW, "authorize", "review", "authorize"])

    def test_revocation_or_failed_second_admission_never_calls_review_or_retries(self):
        proposal = CoachReply(Mode.HINT, "932", "Think carefully about the question.")
        for verdict in (False, None, 1, "approved", RuntimeError("private quota detail")):
            provider, review = Mock(return_value=proposal), Mock(return_value=True)
            admission = Mock(side_effect=[True, verdict])
            result = invoke(provider=provider, review=review, admit_call=admission)
            self.assert_fallback(result)
            self.assertNotIn("quota", result.message)
            provider.assert_called_once(); review.assert_not_called()
            self.assertEqual([x.args for x in admission.call_args_list], [
                (ProviderCallStage.COACH, *SCOPE), (ProviderCallStage.SAFETY_REVIEW, *SCOPE)])

    def test_denied_learner_or_rejected_response_does_not_spend_second_admission(self):
        admission = Mock(return_value=True)
        provider, review = Mock(), Mock()
        with self.assertRaises(StudentContextDenied):
            invoke(provider=provider, review=review, authorize=lambda *_: False, admit_call=admission)
        admission.assert_not_called(); provider.assert_not_called(); review.assert_not_called()
        for reply in (CoachReply(Mode.HINT, "932", "Try preserve."), None,
                      RuntimeError("private outage")):
            admission.reset_mock(); provider.reset_mock(); review.reset_mock()
            provider.side_effect = [reply]
            self.assert_fallback(invoke(provider=provider, review=review, admit_call=admission))
            admission.assert_called_once_with(ProviderCallStage.COACH, *SCOPE)
            provider.assert_called_once(); review.assert_not_called()

    def test_learner_revocation_before_each_external_call_or_delivery(self):
        proposal = CoachReply(Mode.HINT, "932", "Think carefully about the question.")
        # One initial selection grant plus five current read-only checks. No
        # additional admission/model/reviewer after the exact revoked stage.
        for denied_check, expected_admissions, expected_provider, expected_review in (
            (2, 0, 0, 0), (3, 1, 0, 0), (4, 1, 1, 0),
            (5, 2, 1, 0), (6, 2, 1, 1),
        ):
            for denial in (False, None, 1, "student", RuntimeError("private identity detail")):
                with self.subTest(denied_check=denied_check, denial=type(denial)):
                    authorize = Mock(side_effect=[True] * (denied_check - 1) + [denial])
                    admit = Mock(return_value=True)
                    provider, review = Mock(return_value=proposal), Mock(return_value=True)
                    result = invoke(provider=provider, review=review, authorize=authorize, admit_call=admit)
                    self.assert_fallback(result)
                    self.assertNotIn("identity", result.message)
                    self.assertEqual(admit.call_count, expected_admissions)
                    self.assertEqual(provider.call_count, expected_provider)
                    self.assertEqual(review.call_count, expected_review)
                    self.assertEqual([x.args for x in authorize.call_args_list], [SCOPE] * denied_check)

    def test_provider_revoke_student_stops_reviewer_and_review_revoke_stops_delivery(self):
        for stage in ("provider", "review"):
            allowed = True
            events = []
            def authorize(*scope):
                return allowed and scope == SCOPE
            def admission(stage, *scope):
                events.append(stage)
                return True
            def provider(context):
                nonlocal allowed
                events.append("provider")
                if stage == "provider":
                    allowed = False
                return CoachReply(Mode.HINT, "932", "Think carefully about the question.")
            def reviewer(context, reply):
                nonlocal allowed
                events.append("review")
                if stage == "review":
                    allowed = False
                return True
            result = invoke(provider=provider, review=reviewer, authorize=authorize, admit_call=admission)
            self.assert_fallback(result)
            expected = [ProviderCallStage.COACH, "provider"]
            if stage == "review":
                expected.extend([ProviderCallStage.SAFETY_REVIEW, "review"])
            self.assertEqual(events, expected)

    def test_provider_cannot_mutate_authoritative_context(self):
        for field, value in (("subject", Subject.MATHS), ("lesson_id", "other"),
                             ("question_id", "other"), ("mode", Mode.EXPLAIN),
                             ("verified_context", "unverified synthetic context")):
            with self.subTest(field=field):
                def provider(context):
                    object.__setattr__(context, field, value)
                    return CoachReply(context.mode, context.question_id, "Think carefully about the question.")
                reviewer, admission = Mock(return_value=True), Mock(return_value=True)
                self.assert_fallback(invoke(provider=provider, review=reviewer, admit_call=admission))
                reviewer.assert_not_called()
                admission.assert_called_once_with(ProviderCallStage.COACH, *SCOPE)

    def test_reviewer_cannot_mutate_approved_content_or_scope(self):
        for target, field, value in (
            ("context", "question_id", "other"), ("context", "subject", Subject.MATHS),
            ("context", "verified_context", "unverified synthetic context"),
            ("reply", "message", "unreviewed synthetic content"),
            ("reply", "follow_up_question", "unreviewed synthetic follow-up"),
            ("reply", "source_question_id", "other"), ("reply", "mode", Mode.EXPLAIN),
        ):
            with self.subTest(target=target, field=field):
                proposal = CoachReply(Mode.HINT, "932", "Think carefully about the question.")
                def reviewer(context, reply):
                    object.__setattr__(context if target == "context" else reply, field, value)
                    return True
                result = invoke(provider=Mock(return_value=proposal), review=reviewer)
                self.assert_fallback(result)
                self.assertEqual(proposal.message, "Think carefully about the question.")

    def test_provider_rejects_equal_but_untyped_context_mutations(self):
        # Raw strings compare equal to str Enum values, and 0 == False.
        # Neither is a valid typed coaching envelope. A custom str subclass
        # can also compare equal while presenting different text.
        class EqualText(str):
            def __eq__(self, _other):
                return True
            def __ne__(self, _other):
                return False

        for subject, lesson_id in (
            (Subject.SPELLING, "869"), (Subject.SYNONYMS, "1"),
            (Subject.MATHS, "4"), (Subject.GRAMMAR, "10"),
        ):
            item = load_recovered_lesson(subject, lesson_id).items[0]
            for mode in (Mode.HINT, Mode.EXPLAIN):
                scope = (subject, lesson_id, item.question_id, mode)
                for field, value in (
                    ("subject", subject.value), ("mode", mode.value),
                    ("authoritative_grading_available", 0), ("visual_evidence_available", 0),
                    ("lesson_id", EqualText("other")), ("question_id", EqualText("other")),
                    ("verified_context", EqualText("different synthetic context")),
                ):
                    with self.subTest(subject=subject, mode=mode, field=field):
                        proposal = CoachReply(mode, scope[2], "Think carefully about the question.")
                        def provider(context):
                            object.__setattr__(context, field, value)
                            return proposal
                        reviewer, admission = Mock(return_value=True), Mock(return_value=True)
                        result = invoke(scope, provider=provider, review=reviewer, admit_call=admission)
                        self.assert_fallback(result, scope)
                        reviewer.assert_not_called()
                        admission.assert_called_once_with(ProviderCallStage.COACH, *scope)

    def test_reviewer_rejects_equal_but_untyped_context_or_reply_mutations(self):
        class EqualText(str):
            def __eq__(self, _other):
                return True
            def __ne__(self, _other):
                return False

        for subject, lesson_id in (
            (Subject.SPELLING, "869"), (Subject.SYNONYMS, "1"),
            (Subject.MATHS, "4"), (Subject.GRAMMAR, "10"),
        ):
            item = load_recovered_lesson(subject, lesson_id).items[0]
            for mode in (Mode.HINT, Mode.EXPLAIN):
                scope = (subject, lesson_id, item.question_id, mode)
                for target, field, value in (
                    ("context", "subject", subject.value), ("context", "mode", mode.value),
                    ("context", "authoritative_grading_available", 0),
                    ("context", "visual_evidence_available", 0),
                    ("context", "verified_context", EqualText("different synthetic context")),
                    ("reply", "mode", mode.value),
                    ("reply", "source_question_id", EqualText("other")),
                    ("reply", "message", EqualText("Different synthetic reviewed text.")),
                    ("reply", "follow_up_question", EqualText("Different synthetic follow-up.")),
                    ("reply", "refusal_reason", EqualText("Different synthetic refusal.")),
                ):
                    with self.subTest(subject=subject, mode=mode, target=target, field=field):
                        proposal = CoachReply(mode, scope[2], "Think carefully about the question.")
                        def reviewer(context, reply):
                            object.__setattr__(context if target == "context" else reply, field, value)
                            return True
                        reviewer = Mock(side_effect=reviewer)
                        admission = Mock(return_value=True)
                        result = invoke(scope, provider=Mock(return_value=proposal), review=reviewer,
                                        admit_call=admission)
                        self.assert_fallback(result, scope)
                        reviewer.assert_called_once()
                        self.assertEqual([x.args for x in admission.call_args_list], [
                            (ProviderCallStage.COACH, *scope), (ProviderCallStage.SAFETY_REVIEW, *scope)])
                        self.assertEqual(proposal.message, "Think carefully about the question.")

    def test_returned_reply_is_not_callback_owned_object(self):
        proposal = CoachReply(Mode.HINT, "932", "Think carefully about the question.")
        captured = []
        def review(context, reply):
            captured.append(reply)
            # Provider-owned object is not the candidate reviewed by this call.
            object.__setattr__(proposal, "message", "unreviewed synthetic mutation")
            return True
        result = invoke(provider=Mock(return_value=proposal), review=review)
        self.assertEqual(result.message, "Think carefully about the question.")
        self.assertIsNot(result, proposal)
        self.assertIsNot(result, captured[0])
        object.__setattr__(captured[0], "message", "later synthetic mutation")
        self.assertEqual(result.message, "Think carefully about the question.")

    def test_denial_precedes_all_reads_and_callbacks(self):
        provider = Mock()
        review = Mock()
        with patch("coach_foundation.uat_student_context.load_recovered_lesson") as read:
            for decision in (False, None, 1, "true"):
                with self.assertRaises(StudentContextDenied):
                    invoke(provider=provider, review=review, authorize=lambda *_: decision)
            with self.assertRaises(StudentContextDenied):
                invoke(provider=provider, review=review, enabled=False)
            for scope in (
                (Subject.NVR, "1", "1", Mode.HINT),
                (Subject.COMPREHENSION, "1", "1", Mode.EXPLAIN),
                (Subject.SPELLING, "869", "932", Mode.MISTAKE),
            ):
                with self.assertRaises(StudentContextDenied):
                    invoke(scope, provider=provider, review=review)
            read.assert_not_called()
        provider.assert_not_called()
        review.assert_not_called()

    def test_no_provider_without_distinct_safety_review(self):
        provider = Mock()
        self.assert_fallback(invoke(provider=provider))
        self.assert_fallback(invoke(provider=provider, review=provider))
        provider.assert_not_called()
        review = Mock()
        self.assert_fallback(invoke(review=review))
        review.assert_not_called()

    def test_authorized_provider_gets_only_minimal_context_one_fixture_read(self):
        valid = CoachReply(Mode.HINT, "932", "Think of the meaning of the clue.")
        provider = Mock(return_value=valid)
        review = Mock(return_value=True)
        with patch("coach_foundation.uat_student_context.load_recovered_lesson",
                   wraps=load_recovered_lesson) as read:
            self.assertEqual(invoke(provider=provider, review=review), valid)
            read.assert_called_once_with(Subject.SPELLING, "869")
        context, = provider.call_args.args
        self.assertIs(type(context), CoachContext)
        self.assertNotIn("preserve", context.verified_context.casefold())
        review.assert_called_once_with(context, valid)

    def test_wrong_mode_question_type_or_bounds_use_fixed_fallback(self):
        good = CoachReply(Mode.HINT, "932", "Think of the clue.")
        bad = (
            None, {"message": "unsafe"}, replace(good, mode="hint"),
            replace(good, mode=Mode.EXPLAIN), replace(good, source_question_id="933"),
            replace(good, source_question_id=932), replace(good, message=123),
            replace(good, message=" "), replace(good, message="x" * 1201),
            replace(good, follow_up_question="x" * 241),
            replace(good, refusal_reason="private provider details"),
            replace(good, follow_up_question=None),
        )
        for reply in bad:
            with self.subTest(reply_type=type(reply)):
                review = Mock(return_value=True)
                self.assert_fallback(invoke(provider=Mock(return_value=reply), review=review))
                review.assert_not_called()

    def test_all_28_answers_blocked_in_both_pregrade_modes(self):
        for subject, lesson in ((Subject.SPELLING, "869"), (Subject.SYNONYMS, "1"),
                                (Subject.MATHS, "4"), (Subject.GRAMMAR, "10")):
            for item in load_recovered_lesson(subject, lesson).items:
                for mode in (Mode.HINT, Mode.EXPLAIN):
                    scope = (subject, lesson, item.question_id, mode)
                    reply = CoachReply(mode, item.question_id, "Try this: " + item.answer)
                    with self.subTest(scope=scope):
                        review = Mock(return_value=True)
                        result = invoke(scope, provider=Mock(return_value=reply), review=review)
                        self.assert_fallback(result, scope)
                        review.assert_not_called()

    def test_split_unicode_and_follow_up_leaks_blocked(self):
        for message, follow_up in (
            ("Try PRES", "ERVE"), ("Try p-r-e-s-e-r-v-e", ""),
            ("Try ｐｒｅｓｅｒｖｅ", ""), ("Check the clue.", "Is it preserve?"),
            ("Try pre\u200bserve", ""),
        ):
            with self.subTest(message=message):
                proposal = CoachReply(Mode.HINT, "932", message, follow_up)
                self.assert_fallback(invoke(provider=Mock(return_value=proposal), review=Mock(return_value=True)))

    def test_math_equivalent_values_blocked(self):
        lesson = load_recovered_lesson(Subject.MATHS, "4")
        for item in lesson.items:
            expected = Fraction(item.answer)
            equivalent = f"{expected.numerator * 2}/{expected.denominator * 2}"
            scope = (Subject.MATHS, "4", item.question_id, Mode.HINT)
            proposal = CoachReply(Mode.HINT, item.question_id, "Try " + equivalent)
            self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=Mock(return_value=True)), scope)
        scope = (Subject.MATHS, "4", "FRAC_Q01", Mode.HINT)
        for text in ("Try 1.4", "Try 140%", "Try 1 2/5", "Try 14∕10"):
            proposal = CoachReply(Mode.HINT, scope[2], text)
            self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=Mock(return_value=True)), scope)

    def test_maths_scientific_and_leading_decimal_notations_fail_closed(self):
        lesson = load_recovered_lesson(Subject.MATHS, "4")
        scientific_cases = decimal_cases = 0
        for item in lesson.items:
            expected = Fraction(item.answer)
            variants = []
            if (10 * expected).denominator == 1:
                encoded = str(int(10 * expected)) + "e-1"
                self.assertEqual(Fraction(encoded), expected)
                variants.extend((encoded, encoded.replace("e-", "E−"), encoded.replace("e-", " e - ")))
                scientific_cases += 1
            if 0 < expected < 1 and (100 * expected).denominator == 1:
                encoded = "." + str(int(100 * expected)).zfill(2)
                self.assertEqual(Fraction(encoded), expected)
                variants.append(encoded)
                decimal_cases += 1
            for mode in (Mode.HINT, Mode.EXPLAIN):
                scope = (lesson.subject, lesson.lesson_id, item.question_id, mode)
                for text in variants:
                    with self.subTest(question=item.question_id, mode=mode, form=text):
                        review = Mock(return_value=True)
                        proposal = CoachReply(mode, item.question_id, "Try " + text + ".")
                        self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=review), scope)
                        review.assert_not_called()
        self.assertEqual(scientific_cases, 6)
        self.assertEqual(decimal_cases, 1)
        # Reject notation before any expensive conversion of an exponent.
        scope = (Subject.MATHS, "4", lesson.items[0].question_id, Mode.HINT)
        review = Mock(return_value=True)
        proposal = CoachReply(scope[3], scope[2], "Try 1e" + "9" * 1000)
        self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=review), scope)
        review.assert_not_called()

    def test_vulgar_fraction_mixed_notation_denied_before_normalization(self):
        scope = (Subject.MATHS, "4", "FRAC_Q01", Mode.HINT)
        # 1 + 2/5 is the verified answer; NFKC on adjacent characters
        # previously produced 12/5 rather than a mixed number.
        for message, follow_up in (
            ("Try 1⅖.", ""), ("Try 1", "⅖"), ("Try 1 ⅖.", ""),
            ("Try 1\u2009⅖.", ""), ("Try 1 + ⅖.", ""),
        ):
            with self.subTest(message=message):
                review = Mock(return_value=True)
                proposal = CoachReply(scope[3], scope[2], message, follow_up)
                self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=review), scope)
                review.assert_not_called()

    def test_grammar_disguised_choice_designation_denied_before_review(self):
        scope = (Subject.GRAMMAR, "10", "342", Mode.HINT)
        for text in ("The letter B.", "The answer is (B).", "Go with B.",
                     "B is the one.", "The second one.", "Try [B]."):
            with self.subTest(text=text):
                review = Mock(return_value=True)
                proposal = CoachReply(scope[3], scope[2], text)
                self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=review), scope)
                review.assert_not_called()

    def test_maths_choice_designations_denied_before_review_for_every_verified_question(self):
        lesson = load_recovered_lesson(Subject.MATHS, "4")
        for item in lesson.items:
            index = item.options.index(item.answer)
            letter = "ABCD"[index]
            ordinal = ("first", "second", "third", "fourth")[index]
            for mode in (Mode.HINT, Mode.EXPLAIN):
                scope = (lesson.subject, lesson.lesson_id, item.question_id, mode)
                for message, follow_up in (
                    ("Choose option " + letter + ".", ""),
                    ("The letter " + letter + ".", ""),
                    (letter + ".", ""),
                    ("The " + ordinal + " choice.", ""),
                    ("Try [" + letter + "].", ""),
                    ("Think carefully.", "Go with " + letter + "."),
                    ("Answer: " + chr(ord(letter) + 0xFEE0), ""),
                ):
                    with self.subTest(question=item.question_id, mode=mode, form=message):
                        review = Mock(return_value=True)
                        proposal = CoachReply(mode, item.question_id, message, follow_up)
                        self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=review), scope)
                        review.assert_not_called()

    def test_numbered_choice_designations_denied_before_review_for_verified_mcqs(self):
        # The four-choice source order is part of the actual recovered
        # Maths/Grammar fixtures. A numeric index is an answer designation
        # even though the UI displays lettered choices.
        cases = 0
        for subject, lesson_id in ((Subject.MATHS, "4"), (Subject.GRAMMAR, "10")):
            for item in load_recovered_lesson(subject, lesson_id).items:
                number = item.options.index(item.answer) + 1
                word = ("one", "two", "three", "four")[number - 1]
                for mode in (Mode.HINT, Mode.EXPLAIN):
                    scope = (subject, lesson_id, item.question_id, mode)
                    for message, follow_up in (
                        (f"Select choice number {number}.", ""),
                        (f"Choose option #{number}.", ""),
                        (f"Pick answer number {word}.", ""),
                        (f"Go with number {number}.", ""),
                        (f"Option {number}.", ""),
                        (f"Choice:{number}.", ""),
                        (f"Choice no.{number}.", ""),
                        (f"Answer: {word}.", ""),
                        (f"Choose option #", f"{number}."),
                        (f"Choose option #{chr(ord(str(number)) + 0xFEE0)}.", ""),
                        (str(number), ""),
                    ):
                        with self.subTest(subject=subject, mode=mode, form=message):
                            review = Mock(return_value=True)
                            reply = CoachReply(mode, item.question_id, message, follow_up)
                            self.assert_fallback(invoke(scope, provider=Mock(return_value=reply),
                                                        review=review), scope)
                            review.assert_not_called()
                            cases += 1
        self.assertEqual(cases, 17 * 2 * 11)

    def test_positional_choice_designations_denied_before_review_for_verified_mcqs(self):
        cases = 0
        for subject, lesson_id in ((Subject.MATHS, "4"), (Subject.GRAMMAR, "10")):
            for item in load_recovered_lesson(subject, lesson_id).items:
                number = item.options.index(item.answer) + 1
                word = ("one", "two", "three", "four")[number - 1]
                for mode in (Mode.HINT, Mode.EXPLAIN):
                    scope = (subject, lesson_id, item.question_id, mode)
                    for message, follow_up in (
                        (f"Choose the option in position {number}.", ""),
                        (f"The choice at index {number} is right.", ""),
                        (f"The choice at index {number - 1} is right.", ""),
                        (f"The choice at index {('zero', 'one', 'two', 'three')[number - 1]}.", ""),
                        (f"Select the answer in slot {word}.", ""),
                        (f"The option at the position {word}.", ""),
                        ("Choose the option in position", f"{number}."),
                        (f"The choice at index {chr(ord(str(number)) + 0xFEE0)}.", ""),
                    ):
                        with self.subTest(subject=subject, mode=mode, form=message):
                            review = Mock(return_value=True)
                            reply = CoachReply(mode, item.question_id, message, follow_up)
                            self.assert_fallback(invoke(scope, provider=Mock(return_value=reply),
                                                        review=review), scope)
                            review.assert_not_called()
                            cases += 1
        self.assertEqual(cases, 17 * 2 * 8)

    def test_numbered_choice_guard_keeps_non_designating_coaching(self):
        # Grammar has no legitimate numeric answer comparison; use it to
        # check this guard separately from the Maths rational-value guard.
        scope = (Subject.GRAMMAR, "10", "342", Mode.HINT)
        for text in ("Answer one question at a time.",
                     "Read every sentence twice.",
                     "Look for two clues before you decide.",
                     "Which option uses punctuation consistently?",
                     "Read every option in context.",
                     "Think about the position of the punctuation.",
                     "Look at the position of the subject before you decide."):
            review = Mock(return_value=True)
            reply = CoachReply(scope[3], scope[2], text)
            self.assertEqual(invoke(scope, provider=Mock(return_value=reply),
                                    review=review), reply)
            review.assert_called_once()

    def test_grammar_choice_labels_blocked_without_designating_correct_option(self):
        scope = (Subject.GRAMMAR, "10", "342", Mode.HINT)
        for text in ("B", "Option B is correct.", "Choose B", "B. This is the one.",
                     "The second choice works.", "Answer: B"):
            proposal = CoachReply(Mode.HINT, scope[2], text)
            self.assert_fallback(invoke(scope, provider=Mock(return_value=proposal), review=Mock(return_value=True)), scope)

    def test_markup_links_and_control_text_blocked(self):
        for text in ("<script>alert(1)</script>", "Try https://example.invalid", "Try www.example.invalid",
                     "Try\u202e this", "```code```"):
            proposal = CoachReply(Mode.HINT, "932", text)
            review = Mock(return_value=True)
            self.assert_fallback(invoke(provider=Mock(return_value=proposal), review=review))
            review.assert_not_called()

    def test_external_navigation_and_contact_targets_blocked_in_both_fields(self):
        targets = (
            "Try ftp://example.invalid/resource", "Use [a guide](//example.invalid/guide)",
            "Try mailto:coach@example.invalid", "Go to example.invalid/help",
            "Send a message to coach@example.invalid", "See [help](javascript:undefined)",
            "Open //example.invalid/guide", "Use custom+app://example.invalid/resource",
            "Try ＦＴＰ：／／example.invalid/resource", "Contact tel:0000000000",
            "Try data:text/plain,example", "Use [a local guide](/example)",
        )
        for target in targets:
            for message, follow_up in ((target, ""), ("Think carefully.", target)):
                with self.subTest(target=target, follow_up=bool(follow_up)):
                    proposal = CoachReply(Mode.HINT, "932", message, follow_up)
                    review = Mock(return_value=True)
                    admission = Mock(return_value=True)
                    self.assert_fallback(invoke(provider=Mock(return_value=proposal), review=review,
                                                admit_call=admission))
                    review.assert_not_called()
                    admission.assert_called_once_with(ProviderCallStage.COACH, *SCOPE)

    def test_ordinary_plain_text_punctuation_remains_available(self):
        for text in ("Try: listen carefully, then select the next sound.",
                     "Think about the clue (read it twice).",
                     "Compare the two sounds. Which is closer?", "Try again in 2.5 seconds.",
                     "Look at the first part / second part."):
            proposal = CoachReply(Mode.HINT, "932", text)
            review = Mock(return_value=True)
            self.assertEqual(invoke(provider=Mock(return_value=proposal), review=review), proposal)
            review.assert_called_once()

    def test_explicit_foreign_answer_and_internal_metadata_denied_before_review(self):
        # Offline test oracle only: use actual approved rows. Runtime must
        # still read exactly the selected lesson, including on rejected replies.
        lessons = [load_recovered_lesson(subject, lesson) for subject, lesson in (
            (Subject.SPELLING, "869"), (Subject.SYNONYMS, "1"),
            (Subject.MATHS, "4"), (Subject.GRAMMAR, "10"),
        )]
        cases = 0
        for lesson in lessons:
            foreign = next(other for other in lessons if other.subject is not lesson.subject)
            other = foreign.items[0]
            for item in lesson.items:
                for mode in (Mode.HINT, Mode.EXPLAIN):
                    scope = (lesson.subject, lesson.lesson_id, item.question_id, mode)
                    for message, follow_up in (
                        (f"Source question id: {other.question_id}. Correct answer: {other.answer}.", ""),
                        (f"correct_answer: {other.answer}", ""),
                        ("Think carefully.", f"Correct option is {other.answer}."),
                        ("Source question", f"id: {other.question_id}"),
                        ("Here is the teacher answer key.", ""),
                        ("Founder-authorized read-only recovery 2026-12-26; offline only", ""),
                        ("Read fixtures/uat/recovered/words.json.", ""),
                        ("Try ｖｅｒｉｆｉｅｄ＿ｃｏｎｔｅｘｔ.", ""),
                        ("Review FRAC_Q02 first.", ""),
                    ):
                        with self.subTest(subject=lesson.subject, mode=mode, case=cases):
                            review = Mock(return_value=True)
                            proposal = CoachReply(mode, item.question_id, message, follow_up)
                            with patch("coach_foundation.uat_student_context.load_recovered_lesson",
                                       wraps=load_recovered_lesson) as read:
                                result = invoke(scope, provider=Mock(return_value=proposal), review=review)
                                self.assert_fallback(result, scope)
                                read.assert_called_once_with(lesson.subject, lesson.lesson_id)
                            review.assert_not_called()
                            cases += 1
        self.assertEqual(cases, 28 * 2 * 9)

    def test_ordinary_coaching_language_remains_allowed(self):
        proposal = CoachReply(Mode.HINT, "932",
                              "Think about what a correct answer would need.",
                              "Can you check your answer against the clue?")
        review = Mock(return_value=True)
        self.assertEqual(invoke(provider=Mock(return_value=proposal), review=review), proposal)
        review.assert_called_once()

    def test_valid_reviewed_reply_for_each_available_subject(self):
        for scope in (SCOPE, (Subject.SYNONYMS, "1", "1", Mode.EXPLAIN),
                      (Subject.MATHS, "4", "FRAC_Q01", Mode.HINT),
                      (Subject.GRAMMAR, "10", "342", Mode.EXPLAIN)):
            proposal = CoachReply(scope[3], scope[2], "Think carefully about the question.")
            with self.subTest(scope=scope):
                self.assertEqual(invoke(scope, provider=Mock(return_value=proposal),
                                        review=Mock(return_value=True)), proposal)

    def test_provider_and_review_failure_or_non_boolean_verdict(self):
        good = CoachReply(Mode.HINT, "932", "Think of the clue.")
        service_error = RuntimeError("private internal provider details")
        review = Mock(return_value=True)
        result = invoke(provider=Mock(side_effect=service_error), review=review)
        self.assert_fallback(result)
        self.assertNotIn("private", result.message)
        review.assert_not_called()
        for verdict in (False, None, 1, "true"):
            self.assert_fallback(invoke(provider=Mock(return_value=good), review=Mock(return_value=verdict)))
        self.assert_fallback(invoke(provider=Mock(return_value=good), review=Mock(side_effect=service_error)))


if __name__ == "__main__":
    unittest.main()
