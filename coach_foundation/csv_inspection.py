"""Read-only, offline CSV inspection. Never ingests or connects to a database."""
import csv
import io
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path

from coach_foundation.contracts import Subject
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson
from coach_foundation.uat_teacher_drafts import (
    GrammarCsvDraft, MathsCsvDraft, _GRAMMAR_CSV_COLUMNS, _GRAMMAR_UNRESOLVED,
    _MATHS_CSV_COLUMNS, _MATHS_PREVIEW_COLUMNS, _MATHS_UNRESOLVED,
)


@dataclass(frozen=True)
class LessonCsvInspection:
    columns: tuple[str, ...]
    rows: int
    empty_cells: dict[str, int]
    duplicate_headers: tuple[str, ...]


def inspect_lesson_csv(path: str | Path) -> LessonCsvInspection:
    """Describe an approved local CSV without assuming its importer schema."""
    with open(path, encoding="utf-8-sig", newline="") as stream:
        # The default csv.reader silently repairs certain broken quoted
        # records. Inspection must reject those, not report a valid shape.
        reader = csv.reader(stream, strict=True)
        try:
            headers = next(reader, None)
            if not headers or any(not h.strip() for h in headers):
                raise ValueError("CSV requires a nonempty header in every column")
            duplicates = tuple(sorted({h for h in headers if headers.count(h) > 1}))
            if duplicates:
                raise ValueError(f"duplicate CSV headers: {duplicates}")
            empty = {h: 0 for h in headers}
            count = 0
            for line in reader:
                if len(line) != len(headers):
                    raise ValueError(f"row {count + 2} has {len(line)} cells; expected {len(headers)}")
                count += 1
                for header, value in zip(headers, line):
                    if not value.strip():
                        empty[header] += 1
            return LessonCsvInspection(tuple(headers), count, empty, duplicates)
        except csv.Error:
            # A parser error can happen in the header or after valid rows.
            # Do not expose partial inspection or the underlying data.
            raise ValueError("malformed CSV quoting or record structure") from None


class AdminCsvReviewDenied(PermissionError):
    """The trusted admin review boundary has not authorised this scope."""


@dataclass(frozen=True)
class AdminCsvReview:
    """Non-sensitive structural review, never a publishing or ingestion grant."""
    subject: Subject
    lesson_id: str
    question_count: int
    unresolved_columns: tuple[str, ...]
    upload_allowed: bool = field(default=False, init=False)
    status: str = field(default="SOURCE_MATCHED_INCOMPLETE_DRAFT", init=False)


def _review_identifier(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= 128 and bool(value.strip()) and value == value.strip()


def review_admin_csv_draft(
    subject: Subject, course_id: str, lesson_id: str,
    draft: GrammarCsvDraft | MathsCsvDraft, *, enabled: bool = False,
    authorize_admin: Callable[[Subject, str, str], bool] | None = None,
) -> AdminCsvReview:
    """Review a single previously generated, incomplete UAT CSV draft offline.

    This is a separate admin review operation, NOT authentication, role
    provisioning or approval. The trusted server must bind the callback to a
    currently authenticated UAT ADMIN and verify the exact course/lesson and
    subject for this review action on each check (before source read, before
    inspection and before summary delivery). It must not be derived from a client role
    label, teacher grant, draft metadata or model response. No callback means
    no review. Course metadata remains unavailable in the recovered data.

    Re-read only the authorised digest-bound subject/lesson; independently
    compare every CSV row, width, order and answer with that source. Return
    only a non-sensitive summary, never source rows, answers or an upload
    capability. Reject a changed caller-owned artifact after the initial
    authorization; the exact pinned reviewed bytes and metadata must remain
    unchanged through delivery. Neither importer is called. No storage, SQL
    or network.
    """
    if (enabled is not True or (subject is not Subject.GRAMMAR and subject is not Subject.MATHS)
            or not _review_identifier(course_id) or not _review_identifier(lesson_id)
            or not callable(authorize_admin)):
        raise AdminCsvReviewDenied("verified admin review scope required")
    def require_current_admin() -> None:
        try:
            allowed = authorize_admin(subject, course_id, lesson_id)
        except Exception:
            raise AdminCsvReviewDenied("admin review authorization unavailable") from None
        if allowed is not True:
            raise AdminCsvReviewDenied("admin review scope denied")

    require_current_admin()

    # Verify artifact binding only after authorization; don't use the artifact
    # itself to choose a subject, lesson or permission. Keep a separate copy of
    # the exact validated immutable fields: frozen dataclasses can still be
    # mutated in-process by a callback holding the caller's original object.
    kind = GrammarCsvDraft if subject is Subject.GRAMMAR else MathsCsvDraft
    if subject is Subject.GRAMMAR:
        header, unresolved = _GRAMMAR_CSV_COLUMNS, _GRAMMAR_UNRESOLVED
    else:
        header, unresolved = _MATHS_PREVIEW_COLUMNS, _MATHS_UNRESOLVED

    def strings_tuple(value: object) -> bool:
        return type(value) is tuple and all(type(item) is str for item in value)

    def validate_artifact() -> None:
        if (type(draft) is not kind or draft.subject is not subject
                or type(draft.lesson_id) is not str or draft.lesson_id != lesson_id
                or draft.upload_allowed is not False or type(draft.question_count) is not int
                or type(draft.csv_text) is not str or not 0 < len(draft.csv_text) <= 65536
                or type(draft.review_status) is not str):
            raise FixtureError("CSV draft scope or integrity mismatch")
        if subject is Subject.MATHS and (
            not strings_tuple(draft.expected_columns) or draft.expected_columns != _MATHS_CSV_COLUMNS
        ):
            raise FixtureError("CSV draft template mismatch")
        if (not strings_tuple(draft.unresolved_columns) or draft.unresolved_columns != unresolved
                or (subject is Subject.GRAMMAR and not strings_tuple(draft.source_question_ids))):
            raise FixtureError("CSV draft metadata mismatch")

    validate_artifact()
    pinned_draft = replace(draft)

    def check_unchanged() -> None:
        validate_artifact()
        if draft != pinned_draft:
            raise FixtureError("CSV draft changed during review")

    lesson = load_recovered_lesson(subject, lesson_id)
    require_current_admin()
    check_unchanged()
    if pinned_draft.question_count != len(lesson.items) or not lesson.items:
        raise FixtureError("CSV draft row count mismatch")
    if subject is Subject.GRAMMAR and pinned_draft.source_question_ids != tuple(
        item.question_id for item in lesson.items
    ):
        raise FixtureError("CSV draft source identifiers mismatch")

    # Compare parsed rows to source independently of the draft renderer.
    # Use csv.reader (not DictReader) so extra/short rows cannot be ignored.
    try:
        reader = csv.reader(io.StringIO(pinned_draft.csv_text, newline=""), strict=True)
        if tuple(next(reader, ())) != header:
            raise FixtureError("CSV draft template mismatch")
        for item in lesson.items:
            if subject is Subject.GRAMMAR:
                expected = ("", "", "", "", "mcq", item.source_text, *item.options,
                            "ABCD"[item.options.index(item.answer)], item.explanation,
                            str(item.grammar_difficulty), "grammar", "")
            else:
                expected = (item.question_id, item.source_text, *item.options,
                            "ABCD"[item.options.index(item.answer)], "", item.explanation,
                            item.hint, "")
            if tuple(next(reader, ())) != expected:
                raise FixtureError("CSV draft source row mismatch")
        if next(reader, None) is not None:
            raise FixtureError("CSV draft has unexpected rows")
    except csv.Error:
        raise FixtureError("CSV draft malformed") from None
    result = AdminCsvReview(subject, lesson_id, len(lesson.items), unresolved)
    require_current_admin()
    check_unchanged()
    return result
