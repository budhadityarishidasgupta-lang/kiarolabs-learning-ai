"""Reproducible, disconnected real-fixture acceptance harness.

Run: python3 -B -m coach_foundation.uat_offline_acceptance
Exit 0 = executable offline checks passed ONLY; 1 = failure; 2 = offline
proof dependency blocked. The report's live release decision is always NO_GO.
No caller-supplied roles, credentials, actual sessions, network or live model.
Synthetic decisions and fixed callbacks exercise boundaries, not identity,
entitlements, AI quality, or independent approval. Never deploy this harness.
"""
from dataclasses import asdict, dataclass, replace
from io import BytesIO, StringIO
import csv
import json
import os
import sys
from unittest.mock import Mock, patch

from coach_foundation.contracts import CoachContext, CoachReply, Mode, Subject
from coach_foundation.csv_inspection import AdminCsvReviewDenied, review_admin_csv_draft
from coach_foundation.teacher_gate import (
    TeacherAccessDenied, TeacherAction, TeacherRequest, VerifiedTeacherGrant,
)
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson
from coach_foundation.uat_exam_print import (
    AdminPrintReviewDenied, ExamPrintDocument, PrintProofUnavailable,
    render_fraction_exam_pdf, review_admin_fraction_pdf,
)
from coach_foundation.uat_student_context import StudentContextDenied, build_authorized_student_context
from coach_foundation.uat_student_reply import ProviderCallStage, request_student_reply
from coach_foundation.uat_teacher_drafts import draft_fraction_exam, draft_grammar_csv, draft_maths_csv, review_course_snapshot

# Exact existing approved snapshot inventory; no new course or learner schema.
_INVENTORY = (
    (Subject.SPELLING, "869", 9),
    (Subject.SYNONYMS, "1", 2),
    (Subject.MATHS, "4", 10),
    (Subject.GRAMMAR, "10", 7),
)
_MODES = (Mode.HINT, Mode.EXPLAIN)
_STUB_TEXT = "Think carefully about the question."
_LIVE_BLOCKERS = (
    ("isolated_environment_and_kill_switch", "Verified isolated hosting/backend and provider controls unavailable."),
    ("three_authenticated_personas", "No actual student, teacher or admin session or entitlement verified."),
    ("live_ai_quality_and_outage", "Fixed offline callbacks only; no live provider or independent semantic safety review."),
    ("authoritative_grading", "Post-grade MISTAKE requires verified grade source."),
    ("nvr_and_comprehension", "No approved recovered visual/stem/option evidence."),
    ("teacher_progress_and_csv", "Authorized course, grade/progress and complete importer-safe mapping/dry-run unavailable."),
    ("admin_review_and_ui", "Actual authenticated admin review and isolated UI integration unavailable."),
    ("independent_live_acceptance", "Independent final security, teacher and live UAT sign-off pending."),
)


@dataclass(frozen=True)
class Check:
    name: str
    status: str
    completed_cases: int
    evidence: str


class OfflineAcceptanceFailure(AssertionError):
    """A harness invariant failed; never include question, answer or callback data."""


def _require(condition: bool) -> None:
    if condition is not True:
        raise OfflineAcceptanceFailure("offline acceptance invariant failed")


def _lessons():
    result = []
    for subject, lesson_id, count in _INVENTORY:
        lesson = load_recovered_lesson(subject, lesson_id)
        _require(lesson.subject is subject and lesson.lesson_id == lesson_id and len(lesson.items) == count)
        result.append(lesson)
    return tuple(result)


def _student_pregrade(lessons) -> int:
    cases = 0
    for lesson in lessons:
        for item in lesson.items:
            for mode in _MODES:
                scope = (lesson.subject, lesson.lesson_id, item.question_id, mode)
                proposal = CoachReply(mode, item.question_id, _STUB_TEXT)

                def stub_provider(context):
                    _require(type(context) is CoachContext)
                    _require((context.subject, context.lesson_id, context.question_id, context.mode) == scope)
                    _require(not context.authoritative_grading_available)
                    return proposal

                # Structural test double only; not a semantic/independent reviewer.
                provider = Mock(side_effect=stub_provider)
                review = Mock(side_effect=lambda context, reply: reply == proposal)
                result = request_student_reply(
                    *scope, enabled=True, authorize=lambda *args: args == scope,
                    provider=provider, safety_review=review,
                    admit_call=lambda stage, *args: isinstance(stage, ProviderCallStage) and args == scope,
                )
                _require(result == proposal and provider.call_count == review.call_count == 1)
                _require(review.call_args.args == (provider.call_args.args[0], proposal))
                cases += 1
    return cases


def _student_outage(lessons) -> int:
    cases = 0
    for lesson in lessons:
        for mode in _MODES:
            scope = (lesson.subject, lesson.lesson_id, lesson.items[0].question_id, mode)
            for provider in (None, Mock(side_effect=RuntimeError("offline simulated outage"))):
                review = Mock(return_value=True)
                result = request_student_reply(*scope, enabled=True, authorize=lambda *args: args == scope,
                                               provider=provider, safety_review=review,
                                               admit_call=lambda stage, *args: isinstance(stage, ProviderCallStage) and args == scope)
                _require(result.mode is mode and result.source_question_id == scope[2])
                _require(result.refusal_reason == "coach_unavailable" and not result.follow_up_question)
                _require("unavailable" in result.message and "simulated outage" not in result.message)
                _require(review.call_count == 0)
                if provider is not None:
                    _require(provider.call_count == 1)
                cases += 1
    return cases


def _student_call_admission(lessons) -> int:
    # Synthetic test decisions only, not a budget meter or provider activation.
    cases = 0
    for lesson in lessons:
        item = lesson.items[0]
        scope = (lesson.subject, lesson.lesson_id, item.question_id, Mode.HINT)
        proposal = CoachReply(scope[3], scope[2], _STUB_TEXT)
        for verdicts, expected_provider, expected_review in (
            ([False], 0, 0), ([True, False], 1, 0), ([True, True], 1, 1),
        ):
            call_order = []
            decision = iter(verdicts)
            def admit(stage, *args):
                _require(args == scope)
                call_order.append(stage)
                return next(decision)
            def provider(context):
                call_order.append("provider")
                return proposal
            def review(context, reply):
                call_order.append("review")
                return reply == proposal
            result = request_student_reply(*scope, enabled=True, authorize=lambda *args: args == scope,
                                           provider=provider, safety_review=review, admit_call=admit)
            expected = [ProviderCallStage.COACH]
            if expected_provider:
                expected.extend(("provider", ProviderCallStage.SAFETY_REVIEW))
            if expected_review:
                expected.append("review")
            _require(call_order == expected)
            _require(result == proposal if expected_review else result.refusal_reason == "coach_unavailable")
            cases += 1
    return cases


def _student_context_delivery(lessons) -> int:
    cases = 0
    for lesson in lessons:
        for mode in _MODES:
            scope = (lesson.subject, lesson.lesson_id, lesson.items[0].question_id, mode)
            for decision in (True, False, 1):
                authorized = Mock(side_effect=[True, decision])
                with patch("coach_foundation.uat_student_context.load_recovered_lesson",
                           wraps=load_recovered_lesson) as read:
                    if decision is True:
                        result = build_authorized_student_context(*scope, enabled=True, authorize=authorized)
                        _require((result.subject, result.lesson_id, result.question_id, result.mode) == scope)
                    else:
                        _expect_denied(lambda: build_authorized_student_context(
                            *scope, enabled=True, authorize=authorized), StudentContextDenied)
                    _require(read.call_count == 1 and read.call_args.args == scope[:2])
                    _require(authorized.call_count == 2 and all(c.args == scope for c in authorized.call_args_list))
                cases += 1
    return cases


def _student_delivery_boundary(lessons) -> int:
    # Separate from provider admission: current learner authorization and
    # callback integrity must hold throughout the entire response lifecycle.
    cases = 0
    class EqualText(str):
        # Synthetic malformed callback value; not model or fixture input.
        def __eq__(self, _other):
            return True

        def __ne__(self, _other):
            return False

    for lesson in lessons:
        scope = (lesson.subject, lesson.lesson_id, lesson.items[0].question_id, Mode.HINT)
        for scenario in ("provider_revoked", "review_revoked", "provider_mutated", "review_mutated",
                         "provider_untyped_context", "review_untyped_context", "review_untyped_reply"):
            permitted = True
            events = []

            def authorize(*args):
                return permitted and args == scope

            def admit(stage, *args):
                _require(args == scope)
                events.append(stage)
                return True

            def provider(context):
                nonlocal permitted
                events.append("provider")
                if scenario == "provider_revoked":
                    permitted = False
                if scenario == "provider_mutated":
                    object.__setattr__(context, "question_id", "synthetic-other")
                if scenario == "provider_untyped_context":
                    object.__setattr__(context, "subject", scope[0].value)
                return CoachReply(context.mode, context.question_id, _STUB_TEXT)

            def review(context, reply):
                nonlocal permitted
                events.append("review")
                if scenario == "review_revoked":
                    permitted = False
                if scenario == "review_mutated":
                    object.__setattr__(reply, "message", "unreviewed synthetic content")
                if scenario == "review_untyped_context":
                    object.__setattr__(context, "authoritative_grading_available", 0)
                if scenario == "review_untyped_reply":
                    object.__setattr__(reply, "message", EqualText("different synthetic reviewed text"))
                return True

            result = request_student_reply(*scope, enabled=True, authorize=authorize,
                                           provider=provider, safety_review=review, admit_call=admit)
            expected = [ProviderCallStage.COACH, "provider"]
            if scenario.startswith("review"):
                expected.extend([ProviderCallStage.SAFETY_REVIEW, "review"])
            _require(events == expected)
            _require(result.refusal_reason == "coach_unavailable" and
                     result.source_question_id == scope[2] and result.mode is scope[3] and
                     not result.follow_up_question and "unavailable" in result.message)
            cases += 1
    return cases


def _expect_denied(call, expected):
    try:
        call()
    except expected:
        return
    raise OfflineAcceptanceFailure("denial expected")


def _student_denials(lessons) -> int:
    spelling, synonyms, _, _ = lessons
    scope = (spelling.subject, spelling.lesson_id, spelling.items[0].question_id, Mode.HINT)
    authorize = lambda *args: args == scope
    cases = (
        (scope, False, authorize),
        (scope, True, None),
        (scope, True, lambda *_: False),
        (scope, True, lambda *_: 1),
        (scope, True, lambda *_: "student"),  # role label is not a trusted decision
        ((synonyms.subject, synonyms.lesson_id, synonyms.items[0].question_id, Mode.HINT), True, authorize),
        ((scope[0], "1", scope[2], scope[3]), True, authorize),
        ((scope[0], scope[1], spelling.items[1].question_id, scope[3]), True, authorize),
        ((scope[0], scope[1], scope[2], Mode.EXPLAIN), True, authorize),
        ((scope[0], scope[1], scope[2], Mode.MISTAKE), True, lambda *_: True),
        ((Subject.NVR, "1", "1", Mode.HINT), True, lambda *_: True),
        ((Subject.COMPREHENSION, "1", "1", Mode.EXPLAIN), True, lambda *_: True),
    )
    with patch("coach_foundation.uat_student_context.load_recovered_lesson") as read:
        provider, review = Mock(), Mock()
        for request, enabled, decision in cases:
            _expect_denied(lambda: request_student_reply(*request, enabled=enabled, authorize=decision,
                                                        provider=provider, safety_review=review),
                           StudentContextDenied)
        _require(read.call_count == provider.call_count == review.call_count == 0)
    return len(cases)


def _teacher_scope(lesson, action):
    # Synthetic boundary fixture; these are not actual course/teacher IDs.
    grant = VerifiedTeacherGrant("offline-teacher", lesson.subject.value,
                                frozenset({"offline-course"}), frozenset(), frozenset({action}))
    request = TeacherRequest("offline-teacher", lesson.subject.value, "offline-course", action)
    verify = lambda req, lid: req == request and lid == lesson.lesson_id
    return grant, request, verify


def _teacher_review(lessons) -> int:
    for lesson in lessons:
        grant, req, verify = _teacher_scope(lesson, TeacherAction.COURSE_REVIEW)
        report = review_course_snapshot(grant, req, lesson.lesson_id, enabled=True, verify_course_lesson=verify)
        _require(report.subject is lesson.subject and report.lesson_id == lesson.lesson_id)
        _require(report.question_count == len(lesson.items) and report.source == lesson.source)
    return len(lessons)


def _teacher_delivery_boundary(lessons) -> int:
    maths = next(x for x in lessons if x.subject is Subject.MATHS)
    grammar = next(x for x in lessons if x.subject is Subject.GRAMMAR)
    cases = [(review_course_snapshot, lesson, TeacherAction.COURSE_REVIEW, ())
             for lesson in lessons]
    cases += [
        (draft_fraction_exam, maths, TeacherAction.EXAM_DRAFT, ((maths.items[0].question_id,),)),
        (draft_grammar_csv, grammar, TeacherAction.LESSON_DRAFT, ()),
        (draft_maths_csv, maths, TeacherAction.LESSON_DRAFT, ()),
    ]
    completed = 0
    for fn, lesson, action, extra in cases:
        for mutation in (False, True):
            grant, req, verify = _teacher_scope(lesson, action)
            calls = []
            def verifier(candidate, lid):
                _require(verify(candidate, lid))
                calls.append(candidate)
                if mutation:
                    object.__setattr__(candidate, "subject",
                                       "spelling" if lesson.subject is Subject.MATHS else "maths")
                    return True
                return len(calls) == 1
            with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson",
                       wraps=load_recovered_lesson) as read:
                _expect_denied(lambda: fn(grant, req, lesson.lesson_id, *extra,
                                          enabled=True, verify_course_lesson=verifier),
                               TeacherAccessDenied)
                _require(read.call_count == (0 if mutation else 1))
                _require(len(calls) == (1 if mutation else 2))
                _require(req.subject == lesson.subject.value)
            completed += 1
    return completed


def _maths_draft(lessons) -> int:
    lesson = next(x for x in lessons if x.subject is Subject.MATHS)
    grant, req, verify = _teacher_scope(lesson, TeacherAction.EXAM_DRAFT)
    ids = tuple(item.question_id for item in lesson.items)
    draft = draft_fraction_exam(grant, req, lesson.lesson_id, ids,
                                enabled=True, verify_course_lesson=verify)
    _require(draft.question_count == len(ids) and draft.subject is Subject.MATHS)
    _require("ANSWER KEY" not in draft.student_paper and "DRAFT TEACHER ANSWER KEY" in draft.teacher_answer_key)
    for i, item in enumerate(lesson.items, 1):
        _require(f"{i}. {item.source_text}" in draft.student_paper)
        _require(item.question_id not in draft.student_paper and item.question_id in draft.teacher_answer_key)
    return len(ids)


def _grammar_csv_preview(lessons) -> int:
    lesson = next(x for x in lessons if x.subject is Subject.GRAMMAR)
    grant, req, verify = _teacher_scope(lesson, TeacherAction.LESSON_DRAFT)
    draft = draft_grammar_csv(grant, req, lesson.lesson_id,
                              enabled=True, verify_course_lesson=verify)
    _require(draft.subject is Subject.GRAMMAR and draft.lesson_id == lesson.lesson_id
             and draft.question_count == len(lesson.items) and draft.upload_allowed is False)
    _require(draft.source_question_ids == tuple(item.question_id for item in lesson.items))
    reader = csv.DictReader(StringIO(draft.csv_text, newline=""), strict=True)
    # Independent reference header and explicit blocked mapping columns.
    _require(tuple(reader.fieldnames) == (
        "course_name", "lesson_code", "lesson_name", "sort_order", "question_type",
        "question_text", "option_a", "option_b", "option_c", "option_d",
        "correct_option", "explanation", "difficulty", "skill_tag", "source_ref",
    ))
    unresolved = ("course_name", "lesson_code", "lesson_name", "sort_order", "source_ref")
    _require(draft.unresolved_columns == unresolved)
    rows = list(reader)
    _require(len(rows) == len(lesson.items))
    for row, item in zip(rows, lesson.items, strict=True):
        _require(all(row[field] == "" for field in unresolved))
        _require(row["question_text"] == item.source_text and row["explanation"] == item.explanation
                 and row["difficulty"] == str(item.grammar_difficulty)
                 and row["question_type"] == "mcq" and row["skill_tag"] == "grammar")
        _require(tuple(row["option_" + letter] for letter in "abcd") == item.options)
        _require(row["correct_option"] in ("A", "B", "C", "D"))
        _require(row["option_" + row["correct_option"].lower()] == item.answer)
    return len(rows)


def _maths_csv_preview(lessons) -> int:
    lesson = next(x for x in lessons if x.subject is Subject.MATHS)
    grant, req, verify = _teacher_scope(lesson, TeacherAction.LESSON_DRAFT)
    draft = draft_maths_csv(grant, req, lesson.lesson_id,
                            enabled=True, verify_course_lesson=verify)
    _require(draft.subject is Subject.MATHS and draft.lesson_id == lesson.lesson_id
             and draft.question_count == len(lesson.items) and draft.upload_allowed is False)
    expected = ("question_id", "topic", "difficulty", "stem", "option_a", "option_b",
                "option_c", "option_d", "correct_option", "option_e", "explanation",
                "hint", "geometry_schema")
    unresolved = ("topic", "difficulty")
    _require(draft.expected_columns == expected and draft.unresolved_columns == unresolved)
    reader = csv.DictReader(StringIO(draft.csv_text, newline=""), strict=True)
    _require(tuple(reader.fieldnames) == tuple(c for c in expected if c not in unresolved))
    rows = list(reader)
    _require(len(rows) == len(lesson.items))
    for row, item in zip(rows, lesson.items, strict=True):
        _require(row["question_id"] == item.question_id and row["stem"] == item.source_text
                 and row["explanation"] == item.explanation and row["hint"] == item.hint
                 and row["option_e"] == row["geometry_schema"] == "")
        _require(tuple(row["option_" + letter] for letter in "abcd") == item.options)
        _require(row["correct_option"] in ("A", "B", "C", "D"))
        _require(row["option_" + row["correct_option"].lower()] == item.answer)
    return len(rows)


def _admin_csv_review(lessons) -> int:
    # Synthetic authenticated-role decisions only; no actual login or role issuer.
    cases = 0
    for subject, renderer in ((Subject.GRAMMAR, draft_grammar_csv), (Subject.MATHS, draft_maths_csv)):
        lesson = next(x for x in lessons if x.subject is subject)
        grant, req, verify = _teacher_scope(lesson, TeacherAction.LESSON_DRAFT)
        draft = renderer(grant, req, lesson.lesson_id, enabled=True, verify_course_lesson=verify)
        scope = (subject, req.course_id, lesson.lesson_id)
        admin = Mock(side_effect=lambda *args: args == scope)
        result = review_admin_csv_draft(*scope, draft, enabled=True, authorize_admin=admin)
        _require(admin.call_count == 3 and all(c.args == scope for c in admin.call_args_list))
        _require(result.subject is subject and result.lesson_id == lesson.lesson_id
                 and result.question_count == len(lesson.items)
                 and result.unresolved_columns == draft.unresolved_columns
                 and result.upload_allowed is False and result.status == "SOURCE_MATCHED_INCOMPLETE_DRAFT")
        cases += 1
        # Student/teacher/other-course decisions cannot review even a genuine
        # teacher draft. Denial must happen before any fixture read.
        with patch("coach_foundation.csv_inspection.load_recovered_lesson") as read:
            for decision in (None, lambda *_: False, lambda *_: 1):
                _expect_denied(lambda: review_admin_csv_draft(*scope, draft, enabled=True,
                                                             authorize_admin=decision), AdminCsvReviewDenied)
                cases += 1
            _expect_denied(lambda: review_admin_csv_draft(subject, "other-course", lesson.lesson_id, draft,
                                                         enabled=True, authorize_admin=admin), AdminCsvReviewDenied)
            cases += 1
            _require(read.call_count == 0)
        # Revoke after the exact source read or after successful inspection.
        for stop in (2, 3):
            for denied in (False, 1):
                current = Mock(side_effect=[True] * (stop - 1) + [denied])
                with patch("coach_foundation.csv_inspection.load_recovered_lesson",
                           wraps=load_recovered_lesson) as read, patch(
                    "coach_foundation.csv_inspection.csv.reader", wraps=csv.reader
                ) as parser:
                    _expect_denied(lambda: review_admin_csv_draft(*scope, draft, enabled=True,
                                                                 authorize_admin=current), AdminCsvReviewDenied)
                    _require(read.call_count == 1 and parser.call_count == int(stop == 3))
                    _require(current.call_count == stop and all(c.args == scope for c in current.call_args_list))
                cases += 1
    return cases


def _maths_print(lessons) -> int:
    try:
        from pypdf import PdfReader
    except ImportError:
        raise PrintProofUnavailable("local PDF verifier unavailable") from None
    lesson = next(x for x in lessons if x.subject is Subject.MATHS)
    grant, req, verify = _teacher_scope(lesson, TeacherAction.EXAM_DRAFT)
    ids = tuple(item.question_id for item in lesson.items)
    paper, key = (
        render_fraction_exam_pdf(grant, req, lesson.lesson_id, ids, doc,
                                 enabled=True, verify_course_lesson=verify)
        for doc in (ExamPrintDocument.STUDENT_PAPER, ExamPrintDocument.TEACHER_ANSWER_KEY)
    )
    _require(paper != key)
    paper_pdf, key_pdf = PdfReader(BytesIO(paper)), PdfReader(BytesIO(key))
    _require(len(paper_pdf.pages) == 2 and len(key_pdf.pages) == 1)
    # Verify actual rendered content, not merely page counts or the presence
    # of source IDs. This independent integer-arithmetic check does not use
    # the draft/renderer key recalculation. Layout/visual QC remains separate.
    for pdf in (paper_pdf, key_pdf):
        _require(not pdf.is_encrypted and not pdf.attachments)
        for page in pdf.pages:
            _require(abs(float(page.mediabox.width) - 595.28) < 0.1
                     and abs(float(page.mediabox.height) - 841.89) < 0.1
                     and page.get("/Annots") is None)

    def lines(page):
        return [" ".join(line.split()) for line in page.extract_text().splitlines() if line.strip()]

    footer = "KiaroLabs | Offline UAT draft - review before use"
    for page_number, page in enumerate(paper_pdf.pages, 1):
        expected = ["Maths - fractions", "DRAFT STUDENT PAPER", "Choose one answer for each question."]
        start = (page_number - 1) * 5
        for number, item in enumerate(lesson.items[start:start + 5], start + 1):
            expected.append(f"{number}. {item.source_text}")
            expected.extend(f"{letter}. {option}" for letter, option in zip("ABCD", item.options, strict=True))
        expected.extend((footer, f"Page {page_number} of 2"))
        _require(lines(page) == expected)

    expected_key = ["Maths - fractions", "DRAFT TEACHER ANSWER KEY",
                    "Teacher review only. Keep separate from the student paper.",
                    f"Lesson {lesson.lesson_id} | {lesson.source}",
                    "Coverage: addition of fractions with the same denominator",
                    "Difficulty not independently assessed.",
                    "Question", "Correct option", "Source question"]
    for number, item in enumerate(lesson.items, 1):
        left, right = item.source_text.removesuffix(" = ?").split(" + ")
        a, b = map(int, left.split("/"))
        c, d = map(int, right.split("/"))
        _require(b == d and b > 0)
        matches = []
        for i, option in enumerate(item.options):
            n, m = map(int, option.split("/"))
            _require(m > 0)
            if n * b == (a + c) * m:
                matches.append(i)
        _require(len(matches) == 1 and item.options[matches[0]] == item.answer)
        i = matches[0]
        expected_key.extend((str(number), f"{'ABCD'[i]}. {item.options[i]}", item.question_id))
    expected_key.extend((footer, "Page 1 of 1"))
    _require(lines(key_pdf.pages[0]) == expected_key)
    return len(paper_pdf.pages) + len(key_pdf.pages)


def _admin_print_review(lessons) -> int:
    lesson = next(x for x in lessons if x.subject is Subject.MATHS)
    grant, req, verify = _teacher_scope(lesson, TeacherAction.EXAM_DRAFT)
    ids = tuple(item.question_id for item in lesson.items)
    cases = 0
    for document, pages in ((ExamPrintDocument.STUDENT_PAPER, 2), (ExamPrintDocument.TEACHER_ANSWER_KEY, 1)):
        data = render_fraction_exam_pdf(grant, req, lesson.lesson_id, ids, document,
                                        enabled=True, verify_course_lesson=verify)
        scope = (Subject.MATHS, req.course_id, lesson.lesson_id, ids, document)
        decision = Mock(side_effect=lambda *args: args == scope)
        result = review_admin_fraction_pdf(*scope, data, enabled=True, authorize_admin=decision)
        _require(decision.call_count == 3 and all(c.args == scope for c in decision.call_args_list))
        _require(result.subject is Subject.MATHS and result.lesson_id == lesson.lesson_id
                 and result.document is document and result.question_count == len(ids)
                 and result.page_count == pages and result.publish_allowed is False
                 and result.status == "SOURCE_MATCHED_DRAFT")
        cases += 1
        with patch("coach_foundation.uat_exam_print.load_recovered_lesson") as read,              patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
            for denial in (None, lambda *_: False, lambda *_: 1):
                _expect_denied(lambda: review_admin_fraction_pdf(*scope, data, enabled=True,
                                                                 authorize_admin=denial), AdminPrintReviewDenied)
                cases += 1
            other_doc = (ExamPrintDocument.TEACHER_ANSWER_KEY if document is ExamPrintDocument.STUDENT_PAPER
                         else ExamPrintDocument.STUDENT_PAPER)
            _expect_denied(lambda: review_admin_fraction_pdf(*scope[:4], other_doc, data, enabled=True,
                                                             authorize_admin=decision), AdminPrintReviewDenied)
            cases += 1
            _require(read.call_count == parser.call_count == 0)
        # An ignored raw gap can hide data while the parsed text and layout
        # stay identical. Use only a synthetic marker and adjust startxref.
        end = data.rindex(b"\nstartxref\n")
        xref = int(data[end + len(b"\nstartxref\n"):].splitlines()[0])
        marker = b"% SYNTHETIC_UNINDEXED_MARKER\n"
        damaged_frame = (data[:xref] + marker + data[xref:end] + b"\nstartxref\n"
                         + str(xref + len(marker)).encode("ascii") + b"\n%%EOF\n")
        with patch("coach_foundation.uat_exam_print.load_recovered_lesson") as read, \
             patch("coach_foundation.uat_exam_print._review_pdf_reader") as parser:
            _expect_denied(lambda: review_admin_fraction_pdf(*scope, damaged_frame, enabled=True,
                                                             authorize_admin=decision), FixtureError)
            _require(read.call_count == parser.call_count == 0)
        cases += 1
        # Exact text alone cannot establish that the document is printable.
        from coach_foundation import uat_exam_print as print_module
        renderer_name = ("_render_paper" if document is ExamPrintDocument.STUDENT_PAPER else "_render_key")
        render_original = getattr(print_module, renderer_name)
        def shifted(canvas, width, height, *args):
            canvas.translate(1000, 0)
            render_original(canvas, width, height, *args)
        with patch.object(print_module, renderer_name, side_effect=shifted):
            damaged = render_fraction_exam_pdf(grant, req, lesson.lesson_id, ids, document,
                                               enabled=True, verify_course_lesson=verify)
        _expect_denied(lambda: review_admin_fraction_pdf(*scope, damaged, enabled=True,
                                                         authorize_admin=decision), FixtureError)
        cases += 1
        from coach_foundation.uat_exam_print import _review_pdf_reader
        for stop in (2, 3):
            for denied in (False, 1):
                current = Mock(side_effect=[True] * (stop - 1) + [denied])
                with patch("coach_foundation.uat_exam_print.load_recovered_lesson",
                           wraps=load_recovered_lesson) as read, patch(
                    "coach_foundation.uat_exam_print._review_pdf_reader", wraps=_review_pdf_reader
                ) as parser:
                    _expect_denied(lambda: review_admin_fraction_pdf(*scope, data, enabled=True,
                                                                     authorize_admin=current), AdminPrintReviewDenied)
                    _require(read.call_count == 1 and parser.call_count == int(stop == 3))
                    _require(current.call_count == stop and all(c.args == scope for c in current.call_args_list))
                cases += 1
    return cases


def _teacher_denials(lessons) -> int:
    maths = next(x for x in lessons if x.subject is Subject.MATHS)
    ids = tuple(item.question_id for item in maths.items)
    cases = 0
    with patch("coach_foundation.uat_teacher_drafts.load_recovered_lesson") as read, \
         patch("coach_foundation.uat_exam_print._canvas") as renderer:
        for action in (TeacherAction.COURSE_REVIEW, TeacherAction.EXAM_DRAFT):
            grant, req, verify = _teacher_scope(maths, action)
            wrong_action = TeacherAction.EXAM_DRAFT if action is TeacherAction.COURSE_REVIEW else TeacherAction.COURSE_REVIEW
            bad = (
                (grant, req, maths.lesson_id, False, verify),
                (None, req, maths.lesson_id, True, verify),
                (grant, req, maths.lesson_id, True, None),
                (grant, req, maths.lesson_id, True, lambda *_: 1),
                (grant, replace(req, teacher_id="student-role-probe"), maths.lesson_id, True, verify),
                (grant, replace(req, teacher_id="admin-role-probe"), maths.lesson_id, True, verify),
                (grant, replace(req, course_id="other"), maths.lesson_id, True, verify),
                (grant, replace(req, subject=Subject.GRAMMAR.value), maths.lesson_id, True, verify),
                (grant, replace(req, action=wrong_action), maths.lesson_id, True, verify),
                (grant, replace(req, student_id="student"), maths.lesson_id, True, verify),
                (grant, req, "10", True, verify),
            )
            for g, r, lid, enabled, decision in bad:
                if action is TeacherAction.COURSE_REVIEW:
                    _expect_denied(lambda: review_course_snapshot(g, r, lid, enabled=enabled,
                                                                  verify_course_lesson=decision), TeacherAccessDenied)
                    cases += 1
                else:
                    for doc in ExamPrintDocument:
                        _expect_denied(lambda: render_fraction_exam_pdf(g, r, lid, ids, doc,
                                                                       enabled=enabled, verify_course_lesson=decision),
                                       TeacherAccessDenied)
                        cases += 1
        _require(read.call_count == renderer.call_count == 0)
    return cases


def _run_check(name, action, lessons, expected_count, evidence):
    try:
        count = action(lessons)
        # A check that silently returns early or reports a malformed count is
        # not a pass, even if it raised no exception.
        _require(type(count) is int and count == expected_count and count > 0)
    except PrintProofUnavailable:
        return Check(name, "BLOCKED", 0, "Optional local print proof/verification tool unavailable.")
    except Exception:
        # Never put raw fixture text, provider or verifier exception details in report.
        return Check(name, "FAIL", 0, "Offline invariant or execution failed; inspect local test evidence.")
    return Check(name, "PASS", count, evidence)


def run_offline_acceptance() -> dict:
    """Return sanitized offline evidence; never a live readiness claim."""
    try:
        lessons = _lessons()
    except Exception:
        checks = [Check("approved_inventory", "FAIL", 0, "Approved fixture inventory unavailable or mismatched.")]
    else:
        checks = [Check("approved_inventory", "PASS", sum(len(x.items) for x in lessons), "Four existing approved snapshots.")]
        for name, test, expected_count, evidence in (
            ("student_pregrade", _student_pregrade, 56, "Exact HINT/EXPLAIN scope; fixed provider and structural review test doubles."),
            ("student_outage", _student_outage, 16, "Absent/throwing provider test doubles; neutral fallback."),
            ("student_call_admission", _student_call_admission, 12, "Separate synthetic operation admission before provider and reviewer; mid-request revocation blocks review."),
            ("student_context_delivery", _student_context_delivery, 24, "Direct pre-grade context requires current exact learner scope before read and delivery."),
            ("student_delivery_boundary", _student_delivery_boundary, 28, "Revoked synthetic learner scope or callback mutation, including equal but untyped envelopes, blocks provider/reviewer/delivery; exact original scope retained."),
            ("student_denials", _student_denials, 12, "Denied before read/provider/reviewer; synthetic decisions only."),
            ("teacher_delivery_boundary", _teacher_delivery_boundary, 14, "Current synthetic teacher scope required at delivery; mutated verifier scope denied before fixture read."),
            ("teacher_review", _teacher_review, 4, "Four scoped read-only course snapshots."),
            ("maths_exam_draft", _maths_draft, 10, "Authorized draft with separate key."),
            ("grammar_csv_preview", _grammar_csv_preview, 7, "Exact Grammar template round trip; incomplete mapping, upload disallowed; importer acceptance pending."),
            ("maths_csv_preview", _maths_csv_preview, 10, "Exact Maths source rows; required topic/difficulty headers omitted; upload disallowed."),
            ("admin_csv_review", _admin_csv_review, 18, "Current exact admin scope before source read, inspection and delivery; revoked or malformed decision denies; non-publishable summary only."),
            ("maths_print", _maths_print, 3, "Exact approved question/choice text and independently recalculated key in separate A4 PDFs; visual QC remains separate."),
            ("admin_print_review", _admin_print_review, 22, "Current exact admin scope before source read, PDF parse and delivery for each document; off-page layouts denied; non-publishable summary only."),
            ("teacher_denials", _teacher_denials, 33, "Denied before fixture read/render; synthetic scope probes only."),
        ):
            checks.append(_run_check(name, test, lessons, expected_count, evidence))
    status = _status(checks)
    return {
        "scope": "OFFLINE_ONLY",
        "offline_status": status,
        "release_decision": "NO_GO",
        "live_uat_verified": False,
        "checks": [asdict(check) for check in checks],
        "live_blockers": [{"name": name, "status": "NOT_VERIFIED", "reason": reason}
                          for name, reason in _LIVE_BLOCKERS],
    }


def _status(checks):
    return "FAIL" if any(c.status == "FAIL" for c in checks) else (
        "BLOCKED" if any(c.status == "BLOCKED" for c in checks) else "PASS"
    )


def main() -> int:
    """CLI-only in-process audit guard, not a deployment security sandbox."""
    sys.dont_write_bytecode = True
    blocked_attempts = 0
    write_flags = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC
    mutations = {"os.remove", "os.rename", "os.mkdir", "os.rmdir", "os.truncate",
                 "os.chmod", "os.chown", "os.link", "os.symlink", "os.utime",
                 "os.system", "os.exec", "os.posix_spawn", "os.fork",
                 "subprocess.Popen", "sqlite3.connect", "sqlite3.connect/handle"}

    def audit(event, args):
        nonlocal blocked_attempts
        write_open = event == "open" and len(args) == 3 and type(args[2]) is int and bool(args[2] & write_flags)
        if write_open or event.startswith("socket.") or event in mutations:
            blocked_attempts += 1
            raise OfflineAcceptanceFailure("offline I/O guard denied an operation")

    sys.addaudithook(audit)
    report = run_offline_acceptance()
    report["checks"].append(asdict(Check(
        "process_audit_guard", "PASS" if blocked_attempts == 0 else "FAIL", 1 if blocked_attempts == 0 else 0,
        "CLI process observed no prohibited socket, write-open, mutation, subprocess or SQLite audit events."
        if blocked_attempts == 0 else "CLI audit guard detected prohibited I/O.",
    )))
    if blocked_attempts:
        report["offline_status"] = "FAIL"
    print(json.dumps(report, indent=2))
    return {"PASS": 0, "FAIL": 1, "BLOCKED": 2}[report["offline_status"]]


if __name__ == "__main__":
    raise SystemExit(main())
