"""Offline teacher-only review and exam draft of approved recovered fixtures.

No authentication issuer, course/lesson mapping, runtime routing, model, SQL,
storage, or publishing. The trusted-server verifier must independently
authenticate the teacher and bind the exact subject/course/lesson/action.
A TeacherRequest or VerifiedTeacherGrant supplied by a caller is not proof.
"""
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from fractions import Fraction
import csv
import io
import re
import unicodedata

from coach_foundation.contracts import Subject
from coach_foundation.teacher_gate import (
    TeacherAccessDenied, TeacherAction, TeacherRequest, VerifiedTeacherGrant,
    require_teacher_scope,
)
from coach_foundation.uat_curriculum import (
    CurriculumItem, CurriculumLesson, FixtureError, load_recovered_lesson,
)


# No synthetic course-to-lesson mapping: the recovered records lack course IDs.
# The callback is a trusted dependency, not an input accepted from a UI/model.
VerifyCourseLesson = Callable[[TeacherRequest, str], bool]


@dataclass(frozen=True)
class CourseQualityReview:
    subject: Subject
    lesson_id: str
    source: str
    question_count: int
    missing_hint_ids: tuple[str, ...]
    literal_answer_in_hint_ids: tuple[str, ...]
    mcq_key_position_counts: tuple[int, int, int, int]
    limitations: tuple[str, ...]


@dataclass(frozen=True)
class ExamDraft:
    """Teacher-only preview. Export the two documents separately, never as UI JSON."""
    subject: Subject
    lesson_id: str
    source: str
    question_count: int
    student_paper: str = field(repr=False)
    teacher_answer_key: str = field(repr=False)
    coverage: str
    difficulty_status: str = "Not independently assessed"
    review_status: str = "Draft only; independent teacher and print review required"


def _bound_course_lesson_check(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    expected_action: TeacherAction, *, enabled: bool,
    verify_course_lesson: VerifyCourseLesson | None,
) -> tuple[Subject, Callable[[], None]]:
    """Pin one validated scope and recheck the trusted decision at delivery.

    The verifier receives a separate value copy, not the authoritative
    request. This is defensive in-process validation, not authentication
    or a sandbox against arbitrary Python execution.
    """
    if enabled is not True:
        raise TeacherAccessDenied("offline teacher draft disabled")
    if type(grant) is not VerifiedTeacherGrant or type(request) is not TeacherRequest:
        raise TeacherAccessDenied("verified grant and typed request required")
    require_teacher_scope(grant, request)
    if request.action is not expected_action or request.student_id is not None:
        raise TeacherAccessDenied("exact course-level action required")
    if type(lesson_id) is not str or not lesson_id or lesson_id != lesson_id.strip():
        raise TeacherAccessDenied("exact lesson identifier required")
    if not callable(verify_course_lesson):
        raise TeacherAccessDenied("trusted course/lesson verifier required")

    bound_grant, bound_request = replace(grant), replace(request)

    def check_unchanged(candidate: TeacherRequest) -> None:
        # Validate types as well as equality: str enums compare equal to
        # raw strings, which must not confer a valid action.
        require_teacher_scope(grant, request)
        require_teacher_scope(bound_grant, candidate)
        if grant != bound_grant or request != bound_request or candidate != bound_request:
            raise TeacherAccessDenied("course/lesson scope changed")

    def check() -> None:
        candidate = replace(bound_request)
        check_unchanged(candidate)
        try:
            verified = verify_course_lesson(candidate, lesson_id)
        except Exception:
            raise TeacherAccessDenied("course/lesson authorization unavailable") from None
        check_unchanged(candidate)
        if verified is not True:
            raise TeacherAccessDenied("course/lesson not authorized")

    return Subject(bound_request.subject), check


def _authorized_lesson(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    expected_action: TeacherAction, *, enabled: bool,
    verify_course_lesson: VerifyCourseLesson | None,
) -> tuple[CurriculumLesson, Callable[[], None]]:
    subject, check = _bound_course_lesson_check(
        grant, request, lesson_id, expected_action, enabled=enabled,
        verify_course_lesson=verify_course_lesson,
    )
    check()
    # Read only one subject-local, allowlisted snapshot using pinned scope.
    return load_recovered_lesson(subject, lesson_id), check


def _literal_answer_in_hint(item: CurriculumItem) -> bool:
    if item.hint is None:
        return False
    answer = unicodedata.normalize("NFKC", item.answer).casefold()
    hint = unicodedata.normalize("NFKC", item.hint).casefold()
    return re.search(r"(?<!\w)" + re.escape(answer) + r"(?!\w)", hint) is not None


def review_course_snapshot(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    *, enabled: bool = False,
    verify_course_lesson: VerifyCourseLesson | None = None,
) -> CourseQualityReview:
    """Report source-grounded lesson observations, never a full-course diagnosis."""
    lesson, check_delivery = _authorized_lesson(
        grant, request, lesson_id, TeacherAction.COURSE_REVIEW,
        enabled=enabled, verify_course_lesson=verify_course_lesson,
    )
    keys = [0, 0, 0, 0]
    for item in lesson.items:
        if item.options:
            keys[item.options.index(item.answer)] += 1
    result = CourseQualityReview(
        subject=lesson.subject, lesson_id=lesson.lesson_id, source=lesson.source,
        question_count=len(lesson.items),
        missing_hint_ids=tuple(item.question_id for item in lesson.items if item.hint is None),
        literal_answer_in_hint_ids=tuple(
            item.question_id for item in lesson.items if _literal_answer_in_hint(item)
        ),
        mcq_key_position_counts=tuple(keys),
        limitations=(
            "One recovered lesson only; no progress records or course-wide conclusions.",
            "Missing hints and literal answer matches are review signals, not semantic verdicts.",
            "Check answer-position balance, ambiguity, difficulty and pedagogy with a teacher.",
            "Draft review only; no changes or publication.",
        ),
    )
    check_delivery()
    return result


_FRACTION = r"[0-9]{1,6}/[0-9]{1,6}"
_ADDITION = re.compile(rf"({_FRACTION}) \+ ({_FRACTION}) = \?")


def _verified_fraction_key(item: CurriculumItem) -> int:
    """Recalculate the sole correct option using the actual recovered question format."""
    match = _ADDITION.fullmatch(item.source_text)
    if not match or len(item.options) != 4 or any(
        not re.fullmatch(_FRACTION, option) for option in item.options
    ):
        raise FixtureError("exam format lacks independent arithmetic verification")
    left, right = match.groups()
    if left.split("/")[1] != right.split("/")[1]:
        raise FixtureError("unsupported exam coverage")
    try:
        correct = Fraction(left) + Fraction(right)
        matches = [index for index, option in enumerate(item.options)
                   if Fraction(option) == correct]
    except (ValueError, ZeroDivisionError):
        raise FixtureError("invalid fraction in exam question") from None
    if len(matches) != 1 or item.options[matches[0]] != item.answer:
        raise FixtureError("exam answer ambiguous or inconsistent with source")
    return matches[0]


def draft_fraction_exam(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    question_ids: tuple[str, ...], *, enabled: bool = False,
    verify_course_lesson: VerifyCourseLesson | None = None,
) -> ExamDraft:
    """Printable plain-text draft, limited to verified maths MCQ content.

    No fabricated spelling prompts, grammar answer validation, comprehension
    passages or NVR diagrams. A final PDF and independent visual QC remain gates.
    """
    if (
        type(question_ids) is not tuple or not 1 <= len(question_ids) <= 10
        or any(type(q) is not str or not q or q != q.strip() for q in question_ids)
        or len(set(question_ids)) != len(question_ids)
    ):
        raise FixtureError("select one to ten unique exact question identifiers")
    if not isinstance(request, TeacherRequest) or request.subject != Subject.MATHS.value:
        raise TeacherAccessDenied("only verified fraction exam format supported")
    lesson, check_delivery = _authorized_lesson(
        grant, request, lesson_id, TeacherAction.EXAM_DRAFT,
        enabled=enabled, verify_course_lesson=verify_course_lesson,
    )
    # Resolve and validate the entire selection before rendering either document.
    selected = tuple(lesson.question(q) for q in question_ids)
    verified_keys = tuple(_verified_fraction_key(item) for item in selected)
    paper = ["MATHS — FRACTIONS: DRAFT STUDENT PAPER", "",
             "Choose one answer for each question.", ""]
    key = ["MATHS — FRACTIONS: DRAFT TEACHER ANSWER KEY", "",
           f"Lesson {lesson.lesson_id} | {lesson.source}", "",
           "Review before use. Keep separate from the student paper.", ""]
    for number, (item, index) in enumerate(zip(selected, verified_keys), 1):
        paper.append(f"{number}. {item.source_text}")
        paper.extend(f"   {letter}. {option}" for letter, option in zip("ABCD", item.options))
        paper.append("")
        key.append(f"{number}. {'ABCD'[index]} — {item.answer} | Source question {item.question_id}")
    result = ExamDraft(
        subject=lesson.subject, lesson_id=lesson.lesson_id, source=lesson.source,
        question_count=len(selected), student_paper="\n".join(paper),
        teacher_answer_key="\n".join(key),
        coverage="Addition of fractions with the same denominator",
    )
    check_delivery()
    return result


# Exact existing GrammarSprint Admin download/upload header, verified at
# growth-leap-studio 645f4fe0c9ab3fddc489dcb1459f3fca15983d81
# src/pages/AdminGrammarUpload.tsx. The backend source at membership-service
# 215117e78a219262aeb3d1e2abb1ed691b224a0e app/repositories/grammar_repository.py
# import_grammar_csv_rows / _ensure_question consumes these fields. This is
# a draft output representation, not a database schema or a second importer.
_GRAMMAR_CSV_COLUMNS = (
    "course_name", "lesson_code", "lesson_name", "sort_order", "question_type",
    "question_text", "option_a", "option_b", "option_c", "option_d",
    "correct_option", "explanation", "difficulty", "skill_tag", "source_ref",
)
_GRAMMAR_UNRESOLVED = (
    "course_name", "lesson_code", "lesson_name", "sort_order", "source_ref",
)


@dataclass(frozen=True)
class GrammarCsvDraft:
    """Teacher-only offline draft; never an uploadable or published artifact."""
    subject: Subject
    lesson_id: str
    question_count: int
    source_question_ids: tuple[str, ...] = field(repr=False)
    csv_text: str = field(repr=False)
    unresolved_columns: tuple[str, ...] = _GRAMMAR_UNRESOLVED
    upload_allowed: bool = field(default=False, init=False)
    review_status: str = "INCOMPLETE DRAFT - trusted metadata and independent importer review required"


def _grammar_csv_cell(value: object) -> str:
    # Preserve the approved source exactly. The reference importer strips
    # outer whitespace; don't silently change a source row to accommodate it.
    # Refuse spreadsheet-formula prefixes rather than altering the lesson.
    if (type(value) is not str or not value or value != value.strip()
            or value.startswith(("=", "+", "-", "@"))
            or any(unicodedata.category(char).startswith("C") and char != "\n"
                   for char in value)):
        raise FixtureError("grammar CSV content requires independent review")
    return value


def draft_grammar_csv(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    *, enabled: bool = False,
    verify_course_lesson: VerifyCourseLesson | None = None,
) -> GrammarCsvDraft:
    """Export a non-importable preview of one authorized recovered Grammar lesson.

    The snapshot does not contain actual course name, lesson code/name,
    sort order or source_ref. Leave every missing field blank, including
    lesson_name (the inspected importer skips rows without it). Never
    substitute a template default or guess a mapping. The inspected importer
    mutates data and can match question text at course scope, not necessarily
    lesson scope; no importer invocation or safe-idempotency claim here.
    """
    if not isinstance(request, TeacherRequest) or request.subject != Subject.GRAMMAR.value:
        raise TeacherAccessDenied("only verified grammar CSV draft supported")
    lesson, check_delivery = _authorized_lesson(
        grant, request, lesson_id, TeacherAction.LESSON_DRAFT,
        enabled=enabled, verify_course_lesson=verify_course_lesson,
    )
    rows = []
    stems = set()
    for item in lesson.items:
        stem = _grammar_csv_cell(item.source_text)
        normalized_stem = stem.casefold()
        if normalized_stem in stems:
            # Do not silently deduplicate or overwrite even within one lesson.
            raise FixtureError("grammar CSV question-text collision requires review")
        stems.add(normalized_stem)
        if (type(item.grammar_difficulty) is not int or item.grammar_difficulty <= 0
                or len(item.options) != 4 or len(set(item.options)) != 4
                or item.answer not in item.options):
            raise FixtureError("grammar CSV source evidence incomplete")
        options = tuple(_grammar_csv_cell(option) for option in item.options)
        explanation = _grammar_csv_cell(item.explanation)
        key = "ABCD"[options.index(item.answer)]
        rows.append(("", "", "", "", "mcq", stem, *options, key,
                     explanation, str(item.grammar_difficulty), "grammar", ""))
    if not rows:
        raise FixtureError("grammar CSV requires approved source rows")
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(_GRAMMAR_CSV_COLUMNS)
    writer.writerows(rows)
    result = GrammarCsvDraft(
        subject=lesson.subject, lesson_id=lesson.lesson_id, question_count=len(rows),
        source_question_ids=tuple(item.question_id for item in lesson.items),
        csv_text=buffer.getvalue(),
    )
    check_delivery()
    return result


# Existing MathSprint practice CSV template: AdminMathsUpload.tsx at
# growth-leap-studio 645f4fe0c9ab3fddc489dcb1459f3fca15983d81 and
# app/admin/repositories/math_practice_ingest_admin.py at membership-service
# 215117e78a219262aeb3d1e2abb1ed691b224a0e. Reference source only.
_MATHS_CSV_COLUMNS = (
    "question_id", "topic", "difficulty", "stem", "option_a", "option_b",
    "option_c", "option_d", "correct_option", "option_e", "explanation",
    "hint", "geometry_schema",
)
_MATHS_UNRESOLVED = ("topic", "difficulty")
_MATHS_PREVIEW_COLUMNS = tuple(c for c in _MATHS_CSV_COLUMNS if c not in _MATHS_UNRESOLVED)


@dataclass(frozen=True)
class MathsCsvDraft:
    """Teacher-only preview with required importer columns deliberately absent."""
    subject: Subject
    lesson_id: str
    question_count: int
    csv_text: str = field(repr=False)
    expected_columns: tuple[str, ...] = _MATHS_CSV_COLUMNS
    unresolved_columns: tuple[str, ...] = _MATHS_UNRESOLVED
    upload_allowed: bool = field(default=False, init=False)
    review_status: str = "INCOMPLETE DRAFT - missing required columns; do not upload"


def _maths_csv_cell(value: object) -> str:
    if (type(value) is not str or not value or value != value.strip()
            or value.startswith(("=", "+", "-", "@"))
            or any(unicodedata.category(char).startswith("C") and char != "\n"
                   for char in value)):
        raise FixtureError("maths CSV content requires independent review")
    return value


def draft_maths_csv(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    *, enabled: bool = False,
    verify_course_lesson: VerifyCourseLesson | None = None,
) -> MathsCsvDraft:
    """Map exact verified fraction rows without inventing topic/difficulty.

    Never emit the complete import header with blank required values: the
    reference importer uses pandas string conversion (blank -> 'nan') and
    upserts by topic and globally by question_id. Omitting both required
    columns makes that importer reject the preview before DB connection.
    Course/lesson binding and safe independent ingestion review remain gates.
    This is not an ingestion function or an uploadable artifact.
    """
    if not isinstance(request, TeacherRequest) or request.subject != Subject.MATHS.value:
        raise TeacherAccessDenied("only verified maths CSV draft supported")
    lesson, check_delivery = _authorized_lesson(
        grant, request, lesson_id, TeacherAction.LESSON_DRAFT,
        enabled=enabled, verify_course_lesson=verify_course_lesson,
    )
    rows = []
    identifiers = set()
    for item in lesson.items:
        question_id = _maths_csv_cell(item.question_id)
        if question_id in identifiers:
            raise FixtureError("maths CSV question identifier collision requires review")
        identifiers.add(question_id)
        # Independently recompute, retaining the exact original option order.
        key = "ABCD"[_verified_fraction_key(item)]
        rows.append((question_id, _maths_csv_cell(item.source_text),
                     *(_maths_csv_cell(option) for option in item.options), key,
                     "", _maths_csv_cell(item.explanation), _maths_csv_cell(item.hint), ""))
    if not rows:
        raise FixtureError("maths CSV requires approved source rows")
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(_MATHS_PREVIEW_COLUMNS)
    writer.writerows(rows)
    result = MathsCsvDraft(lesson.subject, lesson.lesson_id, len(rows), buffer.getvalue())
    check_delivery()
    return result
