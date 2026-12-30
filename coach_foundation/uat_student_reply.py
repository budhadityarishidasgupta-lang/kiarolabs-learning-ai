"""Offline UAT student reply seam: no provider SDK, network, routes or storage.

Dependencies are trusted-server-injected callables, not client or model input.
The provider receives only one authorized, minimal question context. The
internal source answer stays local for a conservative lexical/numeric guard.
A distinct trusted safety adjudicator must affirm every proposed reply; its
semantic correctness/safety and independence require external verification.
This module is not a live runtime, token verifier or release authorization.
"""
from collections.abc import Callable
from dataclasses import replace
from enum import Enum
from fractions import Fraction
from itertools import combinations
from types import MethodType
import re
import unicodedata

from coach_foundation.contracts import CoachContext, CoachReply, Mode, Subject, validate_context, validate_reply
from coach_foundation.uat_curriculum import CurriculumItem
from coach_foundation.uat_student_context import _authorized_student_material

_FALLBACK = "The coach is unavailable right now. Try working through the question one step at a time."
_NUMERIC = re.compile(r"(?<![\w/])[-+]?(?:\d+(?:\s*/\s*\d+|\.\d+)?|\.\d+)(?![\w/])")
_EXPONENT_NOTATION = re.compile(r"(?<![\w/])[-+]?(?:\d+(?:\.\d*)?|\.\d+)\s*e\s*[-+]?\s*\d+")
_CHOICE_SELECTION = re.compile(
    r"\b(?:option|choice|answer|pick|choose|select|letter|go\s+with)\s*"
    r"(?:is\s+|the\s+|[:=-]\s*)*(?:[\[(]\s*)?[a-d]\b"
    r"|\b[a-d]\s*(?:is\s+)?(?:correct|right|the\s+(?:one|correct\s+one|right\s+one))\b"
    r"|\b(?:first|second|third|fourth|1st|2nd|3rd|4th)\s+(?:option|choice|answer|one)\b"
    r"|[\[(]\s*[a-d]\s*[\])]",
    re.IGNORECASE,
)


# The verified Maths/Grammar choices are stored in a fixed four-option
# order. Numbered references to that order can reveal the same answer as A-D.
# Only match explicit choice labels/selection syntax, not ordinary discussion
# of quantities (e.g. "answer one question at a time").
_CHOICE_INDEX = r"(?:[1-4]|one|two|three|four)\b"
_INDEX_LABEL = r"(?:number(?:ed)?\s+|no\.?\s*|#\s*)"
_NUMBERED_CHOICE = re.compile(
    r"\b(?:option|choice|answer)\s*(?:is\s+|the\s+|[:=-]\s*)*" + _INDEX_LABEL + _CHOICE_INDEX
    + r"|\b(?:pick|choose|select|go\s+with)\s+(?:the\s+)?" + _INDEX_LABEL + _CHOICE_INDEX
    + r"|\b(?:option|choice)(?:\s*[:=-]\s*|\s+)" + _CHOICE_INDEX
    + r"|\banswer\s*(?:is\s+|[:=-]\s*)" + _CHOICE_INDEX
    # Position/index references designate a source-ordered choice without
    # repeating its answer value (e.g. "option in position two").
    + r"|\b(?:option|choice|answer)\s+(?:in|at)\s+(?:the\s+)?"
    + r"(?:position|slot)\s+" + _CHOICE_INDEX
    + r"|\b(?:option|choice|answer)\s+(?:in|at)\s+(?:the\s+)?"
    + r"index\s+(?:0|zero|[1-4]|one|two|three|four)\b",
    re.IGNORECASE,
)


# Restrict the *student-facing* text, not the structured internal envelope.
# These field names and provenance markers are from the existing recovered
# snapshot and CoachContext/CoachReply contracts; the fraction identifier
# shape is from the approved Maths snapshot. Never load another subject's
# answers to try to recognize them: that would violate context isolation.
_INTERNAL_METADATA = re.compile(
    r"\b(?:source[ _-]+)?(?:question|lesson|word|course|student|teacher)[ _-]+id\b"
    r"|\b(?:correct_answer|correct_option|verified_context|lesson_content|"
    r"example_sentence|asset_ref|geometry_schema)\b"
    r"|\bcorrect[ -]+(?:answer|option)\s*(?:[:=]|is\b)"
    r"|\b(?:teacher[ _-]+)?answer[ _-]+key\b"
    r"|\bfrac_q\d{2}\b"
    r"|founder[ -]+authorized read[ -]+only recovery"
    r"|fixtures[\\/]uat[\\/]",
    re.IGNORECASE,
)


def _contains_internal_metadata(reply: CoachReply) -> bool:
    # Inspect both fields together, including labels split across the message
    # and follow-up. Natural coaching language without a field/answer-key
    # designation is still allowed. This is not a semantic foreign-answer
    # classifier; independent review remains mandatory for ordinary prose.
    return _INTERNAL_METADATA.search(_normalized(
        reply.message + " " + reply.follow_up_question
    )) is not None


def _fallback(context: CoachContext) -> CoachReply:
    return CoachReply(context.mode, context.question_id, _FALLBACK,
                      refusal_reason="coach_unavailable")


def _normalized(text: str) -> str:
    return unicodedata.normalize("NFKC", text).casefold()


def _compact(text: str) -> str:
    return "".join(char for char in _normalized(text) if char.isalnum())


# The student receives plain coaching text, not navigation/contact targets.
# Block explicit URI and Markdown-link forms even if a future renderer would
# make them clickable; bare domain/email strings are also not coaching text.
# This intentionally conservative detector is not a general URL parser or a
# substitute for independent semantic/child-safety review.
_EXTERNAL_TARGET = re.compile(
    r"\b[a-z][a-z0-9+.-]*://"
    r"|(?<!\w)(?:mailto|tel|sms|mms|data|javascript|vbscript|file|blob|intent|magnet|geo|ipfs|ipns|about)\s*:"
    r"|(?<![\w/])//[^\s/]"
    r"|\[[^\]\n]*\]\s*\("
    r"|(?<![\w.-])[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,63}\b"
    r"|(?<![\w.-])[a-z0-9._%+-]+@[a-z0-9.-]+"
)


def _plain(text: str) -> bool:
    # Plain text only; fail closed on controls, bidi/format characters,
    # markup and explicit external navigation/contact targets. The eventual
    # UI must still render as plain text with no linkification.
    lowered = _normalized(text)
    return (
        all(char == "\n" or not unicodedata.category(char).startswith("C") for char in lowered)
        and not any(marker in lowered for marker in ("<", ">", "http://", "https://", "www.", "```"))
        and _EXTERNAL_TARGET.search(lowered) is None
    )


def _leaks_answer(subject: Subject, item: CurriculumItem, reply: CoachReply) -> bool:
    # Include the follow-up in the same scan to catch split answer strings.
    combined = reply.message + " " + reply.follow_up_question
    answer = _compact(item.answer)
    if not answer or answer in _compact(combined):
        return True
    if subject is Subject.MATHS:
        # Exact equivalent fractions/decimals/integers from the recovered
        # fraction lesson also count as disclosure (not a general maths parser).
        try:
            expected = Fraction(item.answer)
        except (ValueError, ZeroDivisionError):
            return True
        # Compatibility normalization concatenates adjacent whole and vulgar
        # fraction digits (e.g. a mixed number becomes a different fraction).
        # Reject these notation forms before normalization rather than letting
        # an equivalent answer evade the exact rational comparison.
        if any(unicodedata.name(char, "").startswith(("VULGAR FRACTION", "FRACTION NUMERATOR ONE"))
               for char in combined):
            return True
        numeric = _normalized(combined).replace("⁄", "/").replace("∕", "/").replace("−", "-")
        # Scientific notation is not part of this verified fraction lesson.
        # Reject it without conversion: even a very large exponent must never
        # cause an expensive arbitrary-precision allocation.
        if _EXPONENT_NOTATION.search(numeric):
            return True
        for match in _NUMERIC.finditer(numeric):
            try:
                if Fraction(re.sub(r"\s+", "", match.group())) == expected:
                    return True
            except (ValueError, ZeroDivisionError):
                return True
        # Percent notation and mixed-number expressions are conservatively
        # blocked until a separately reviewed symbolic safety gate exists.
        if "%" in numeric or re.search(r"\b\d+\s+\d+\s*/\s*\d+", numeric):
            return True
    if item.options:
        # Learners may see their MCQ choices even when they are deliberately
        # omitted from the provider context (Maths). Block explicit choice
        # designations for every approved MCQ, not just Grammar.
        normalized = _normalized(combined)
        if (re.fullmatch(r"[a-d1-4][.)]?", normalized.strip())
                or _CHOICE_SELECTION.search(normalized)
                or _NUMBERED_CHOICE.search(normalized)):
            return True
        # A leading choice letter or an explicit answer label is unsafe even
        # when followed by extra text. Unmarked choices stay in the context.
        if re.search(r"(?:^|\n)\s*[a-d][.):]\s", normalized):
            return True
    return False


def _well_formed(context: CoachContext, reply: object) -> bool:
    if type(reply) is not CoachReply or reply.mode is not context.mode:
        return False
    if type(reply.source_question_id) is not str or reply.source_question_id != context.question_id:
        return False
    if any(type(value) is not str for value in (reply.message, reply.follow_up_question, reply.refusal_reason)):
        return False
    # Reject oversized content before normalization or lexical scanning.
    if len(reply.message) > 1200 or len(reply.follow_up_question) > 240 or reply.refusal_reason:
        return False
    # Provider refusals are never passed through; use the fixed neutral fallback.
    if not _plain(reply.message) or not _plain(reply.follow_up_question):
        return False
    try:
        validate_reply(context, reply)
    except ValueError:
        return False
    return True


class ProviderCallStage(Enum):
    """Potential external operations requiring separate trusted admission."""
    COACH = "coach"
    SAFETY_REVIEW = "safety_review"


def _same_callback(left: object, right: object) -> bool:
    # Each lookup of a Python bound method can produce a fresh wrapper. Check
    # the underlying instance/function identities as well as direct aliases.
    # This catches configuration mistakes, not deceptive wrappers or proof of
    # independent organizations/models. Trusted runtime QC remains mandatory.
    return left is right or (
        type(left) is MethodType and type(right) is MethodType
        and left.__self__ is right.__self__ and left.__func__ is right.__func__
    )


def request_student_reply(
    subject: Subject, lesson_id: str, question_id: str, mode: Mode,
    *, authorize: Callable[[Subject, str, str, Mode], bool] | None = None,
    enabled: bool = False,
    provider: Callable[[CoachContext], CoachReply] | None = None,
    safety_review: Callable[[CoachContext, CoachReply], bool] | None = None,
    admit_call: Callable[[ProviderCallStage, Subject, str, str, Mode], bool] | None = None,
) -> CoachReply:
    """Authorize before reads or callbacks; accept only independently reviewed output.

    No provider or safety adjudicator is invoked without separate, current
    trusted admission for that operation and the exact authorized scope.
    Revalidate learner authorization before reserving either call, after
    admission immediately before each callback, and before returning a reply.
    Authorization, provider, reviewer and operation admission must be distinct
    callable dependencies; direct and same-bound-method aliases fail closed
    before handing context/reply to a provider, reviewer or admission control.
    This is not sufficient evidence of independent external safety review.
    The authorization callback must be a current trusted read-only check, not
    a captured role/entitlement or consumable admission decision. No absolute
    atomicity against concurrent revocation is implied; the real server must
    enforce current identity and entitlement at its delivery boundary.
    The future server must supply a distinct admission callback bound to its
    independently verified isolated runtime, hard spending cap/reservation and
    kill switch (atomic where needed), not a client flag, model output or
    static True. The actual provider still must enforce its own hard limit,
    timeout and cancellation; this local seam is neither a meter nor evidence
    those controls exist. Offline test decisions do not enable a live provider.
    Missing/failed/rejected controls or model results yield a fixed fallback,
    with no exception details or raw provider text. MISTAKE and unsupported
    subjects remain denied by the context boundary.
    """
    context, item = _authorized_student_material(
        subject, lesson_id, question_id, mode, authorize=authorize, enabled=enabled,
    )
    callbacks = (authorize, provider, safety_review, admit_call)
    if (not all(callable(callback) for callback in callbacks)
            or any(_same_callback(left, right) for left, right in combinations(callbacks, 2))):
        return _fallback(context)
    scope = (context.subject, context.lesson_id, context.question_id, context.mode)
    try:
        # A current learner grant and current operation admission are independent.
        # Deny before reserving costly calls if authorization changed during
        # fixture selection or the prior callback; recheck after admission too.
        if (authorize(*scope) is not True
                or admit_call(ProviderCallStage.COACH, *scope) is not True
                or authorize(*scope) is not True):
            return _fallback(context)

        # Frozen dataclasses are a convenience, not a trust boundary: injected
        # callbacks must not receive the authoritative context or output object.
        # Snapshot only immutable, validated fields; reject a changed scope or
        # changed review object. This guards accidental callback mutation, not
        # malicious code with arbitrary access to this process.
        provider_context = replace(context)
        proposal = provider(provider_context)
        # Equality alone does not establish that the received envelope is still
        # typed: str Enums equal raw strings, 0 equals False, and a str subclass
        # may override comparison. Validate before any equality comparison.
        validate_context(provider_context)
        if provider_context != context or type(proposal) is not CoachReply:
            return _fallback(context)
        reply = replace(proposal)
        if (not _well_formed(context, reply) or _contains_internal_metadata(reply)
                or _leaks_answer(context.subject, item, reply)):
            return _fallback(context)

        if (authorize(*scope) is not True
                or admit_call(ProviderCallStage.SAFETY_REVIEW, *scope) is not True
                or authorize(*scope) is not True):
            return _fallback(context)
        review_context, review_reply = replace(context), replace(reply)
        if safety_review(review_context, review_reply) is not True:
            return _fallback(context)
        # Validate both callback-owned envelopes before checking equality.
        # A reviewer may approve only the same typed context and reply that
        # would be delivered, not a coerced or comparison-spoofing copy.
        validate_reply(review_context, review_reply)
        if (review_context != context or review_reply != reply
                or authorize(*scope) is not True):
            return _fallback(context)
    except Exception:
        return _fallback(context)
    return reply
