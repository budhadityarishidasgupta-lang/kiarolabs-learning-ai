"""Optional, disconnected local print proof of the approved Maths exam draft.

The renderer is an opt-in developer tool using an already installed ReportLab.
It is NOT a runtime dependency, endpoint, publishing flow or authentication
issuer. Do not install dependencies or wire this into a deployment as part of
the proof. Each call authenticates scope through the existing teacher draft
boundary and produces exactly one document in memory; no storage or network.
"""
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from fractions import Fraction
from io import BytesIO
import re

from coach_foundation.contracts import Subject
from coach_foundation.teacher_gate import TeacherAction, TeacherRequest, VerifiedTeacherGrant
from coach_foundation.uat_curriculum import FixtureError, load_recovered_lesson
from coach_foundation.uat_teacher_drafts import (
    ExamDraft, VerifyCourseLesson, _bound_course_lesson_check, draft_fraction_exam,
)


class ExamPrintDocument(Enum):
    STUDENT_PAPER = "student_paper"
    TEACHER_ANSWER_KEY = "teacher_answer_key"


class PrintProofUnavailable(RuntimeError):
    """The already approved local PDF renderer is unavailable."""


_FRACTION = r"[0-9]{1,6}/[0-9]{1,6}"
_STEM = rf"{_FRACTION} \+ {_FRACTION} = \?"
_KEY = re.compile(rf"([0-9]+)\. ([ABCD]) — ({_FRACTION}) \| Source question (FRAC_Q[0-9]+)")


def _paper_rows(paper: str, count: int) -> tuple[tuple[str, tuple[str, ...]], ...]:
    lines = paper.splitlines()
    if lines[:4] != ["MATHS — FRACTIONS: DRAFT STUDENT PAPER", "",
                     "Choose one answer for each question.", ""]:
        raise FixtureError("unexpected student paper format")
    # The existing draft is a fixed six-line block per question, final blank
    # separator is represented by the end-of-string instead.
    rows = lines[4:] + [""]
    if len(rows) != count * 6:
        raise FixtureError("student paper row count mismatch")
    result = []
    for i in range(count):
        q, *choices, blank = rows[i * 6:(i + 1) * 6]
        prefix = f"{i + 1}. "
        if not q.startswith(prefix) or not re.fullmatch(_STEM, q[len(prefix):]) or blank:
            raise FixtureError("unexpected student question format")
        opts = []
        for letter, line in zip("ABCD", choices, strict=True):
            option_prefix = f"   {letter}. "
            if not line.startswith(option_prefix) or not re.fullmatch(_FRACTION, line[len(option_prefix):]):
                raise FixtureError("unexpected student choice format")
            opts.append(line[len(option_prefix):])
        result.append((q[len(prefix):], tuple(opts)))
    return tuple(result)


def _key_rows(text: str, count: int, lesson_id: str, source: str) -> tuple[tuple[str, str, str], ...]:
    lines = text.splitlines()
    if lines[:6] != ["MATHS — FRACTIONS: DRAFT TEACHER ANSWER KEY", "",
                     f"Lesson {lesson_id} | {source}", "",
                     "Review before use. Keep separate from the student paper.", ""]:
        raise FixtureError("unexpected answer key format")
    if len(lines[6:]) != count:
        raise FixtureError("answer key row count mismatch")
    result = []
    for i, line in enumerate(lines[6:], 1):
        match = _KEY.fullmatch(line)
        if not match or match[1] != str(i):
            raise FixtureError("unexpected answer key row")
        result.append((match[2], match[3], match[4]))
    if len({row[2] for row in result}) != count:
        raise FixtureError("duplicate answer key source")
    return tuple(result)


def _validate_draft(draft: ExamDraft, lesson_id: str, question_ids: tuple[str, ...]) -> tuple:
    """Check that the two draft documents agree before rendering either one.

    The upstream authorized draft binds approved source content; this check
    guards against corrupted serialization or mismatched document selection.
    It reads no additional fixture and never grants authorization.
    """
    if (type(draft) is not ExamDraft or draft.subject is not Subject.MATHS
            or draft.lesson_id != lesson_id or type(draft.question_count) is not int
            or draft.question_count != len(question_ids)):
        raise FixtureError("print draft scope mismatch")
    paper = _paper_rows(draft.student_paper, draft.question_count)
    key = _key_rows(draft.teacher_answer_key, draft.question_count, draft.lesson_id, draft.source)
    if tuple(row[2] for row in key) != question_ids:
        raise FixtureError("answer key selection mismatch")
    for (stem, options), (letter, answer, _) in zip(paper, key, strict=True):
        left, right = stem.removesuffix(" = ?").split(" + ")
        if left.split("/")[1] != right.split("/")[1]:
            raise FixtureError("unsupported print question coverage")
        try:
            expected = Fraction(left) + Fraction(right)
            matches = [i for i, option in enumerate(options) if Fraction(option) == expected]
        except (ValueError, ZeroDivisionError):
            raise FixtureError("invalid print fraction") from None
        if (len(matches) != 1 or letter != "ABCD"[matches[0]]
                or answer != options[matches[0]]):
            raise FixtureError("print answer key does not match question")
    return paper, key


def _canvas(output: BytesIO):
    try:
        from reportlab.lib.pagesizes import A4
        from reportlab.pdfgen.canvas import Canvas
    except ImportError:
        raise PrintProofUnavailable("local ReportLab print-proof tool unavailable") from None
    return Canvas(output, pagesize=A4, invariant=1, pageCompression=1), A4


def _header(canvas, width: float, height: float, title: str, subtitle: str) -> None:
    canvas.setFillColorRGB(0.10, 0.13, 0.18)
    canvas.setFont("Helvetica-Bold", 21)
    canvas.drawString(44, height - 52, "Maths - fractions")
    canvas.setFont("Helvetica-Bold", 13)
    canvas.drawString(44, height - 75, title)
    canvas.setFont("Helvetica", 11)
    canvas.drawString(44, height - 96, subtitle)
    canvas.setStrokeColorRGB(0.65, 0.68, 0.72)
    canvas.line(44, height - 109, width - 44, height - 109)


def _footer(canvas, width: float, page: int, pages: int) -> None:
    canvas.setStrokeColorRGB(0.65, 0.68, 0.72)
    canvas.line(44, 44, width - 44, 44)
    canvas.setFont("Helvetica", 10)
    canvas.setFillColorRGB(0.25, 0.28, 0.30)
    canvas.drawString(44, 29, "KiaroLabs | Offline UAT draft - review before use")
    canvas.drawRightString(width - 44, 29, f"Page {page} of {pages}")


def _render_paper(canvas, width: float, height: float, rows: tuple) -> None:
    pages = (len(rows) + 4) // 5
    for page in range(pages):
        _header(canvas, width, height, "DRAFT STUDENT PAPER", "Choose one answer for each question.")
        start = page * 5
        for offset, (stem, options) in enumerate(rows[start:start + 5]):
            y = height - 140 - 124 * offset
            canvas.setFillColorRGB(0.10, 0.13, 0.18)
            canvas.setFont("Helvetica-Bold", 12)
            canvas.drawString(44, y, f"{start + offset + 1}.  {stem}")
            canvas.setFont("Helvetica", 12)
            for i, (letter, option) in enumerate(zip("ABCD", options, strict=True)):
                canvas.drawString(66, y - 22 - 19 * i, f"{letter}.  {option}")
        _footer(canvas, width, page + 1, pages)
        canvas.showPage()


def _render_key(canvas, width: float, height: float, rows: tuple, lesson_id: str, source: str) -> None:
    _header(canvas, width, height, "DRAFT TEACHER ANSWER KEY", "Teacher review only. Keep separate from the student paper.")
    canvas.setFillColorRGB(0.10, 0.13, 0.18)
    canvas.setFont("Helvetica", 11)
    canvas.drawString(44, height - 134, f"Lesson {lesson_id} | {source}")
    canvas.drawString(44, height - 153, "Coverage: addition of fractions with the same denominator")
    canvas.drawString(44, height - 172, "Difficulty not independently assessed.")
    columns = (44, 126, 285)
    y = height - 209
    canvas.setFont("Helvetica-Bold", 11)
    for x, label in zip(columns, ("Question", "Correct option", "Source question"), strict=True):
        canvas.drawString(x, y, label)
    canvas.line(44, y - 7, width - 44, y - 7)
    canvas.setFont("Helvetica", 12)
    for i, (letter, answer, source_id) in enumerate(rows, 1):
        line_y = y - 28 - (i - 1) * 29
        canvas.drawString(columns[0], line_y, str(i))
        canvas.drawString(columns[1], line_y, f"{letter}.  {answer}")
        canvas.drawString(columns[2], line_y, source_id)
        canvas.setStrokeColorRGB(0.85, 0.87, 0.89)
        canvas.line(44, line_y - 9, width - 44, line_y - 9)
    _footer(canvas, width, 1, 1)
    canvas.showPage()


def render_fraction_exam_pdf(
    grant: VerifiedTeacherGrant, request: TeacherRequest, lesson_id: str,
    question_ids: tuple[str, ...], document: ExamPrintDocument, *,
    enabled: bool = False, verify_course_lesson: VerifyCourseLesson | None = None,
) -> bytes:
    """Render a single authorized local draft PDF or fail closed.

    The student paper is a teacher-authorized export, NOT a student endpoint.
    Both document types require the exact verified teacher course/lesson scope.
    The key is never passed to the student-paper renderer. Nothing is written
    to disk by this function, and no document is returned on partial failure.
    """
    if type(document) is not ExamPrintDocument:
        raise FixtureError("select exactly one print document")
    _, check_delivery = _bound_course_lesson_check(
        grant, request, lesson_id, TeacherAction.EXAM_DRAFT, enabled=enabled,
        verify_course_lesson=verify_course_lesson,
    )
    draft = draft_fraction_exam(
        grant, request, lesson_id, question_ids, enabled=enabled,
        verify_course_lesson=verify_course_lesson,
    )
    paper_rows, key_rows = _validate_draft(draft, lesson_id, question_ids)
    output = BytesIO()
    canvas, (width, height) = _canvas(output)
    if document is ExamPrintDocument.STUDENT_PAPER:
        canvas.setTitle("KiaroLabs Maths - draft student paper")
        _render_paper(canvas, width, height, paper_rows)
    else:
        canvas.setTitle("KiaroLabs Maths - draft teacher answer key")
        _render_key(canvas, width, height, key_rows, draft.lesson_id, draft.source)
    canvas.save()
    result = output.getvalue()
    check_delivery()
    return result


class AdminPrintReviewDenied(PermissionError):
    """The trusted admin review boundary has not authorised this print scope."""


@dataclass(frozen=True)
class AdminPrintReview:
    """Summary of one internal draft; no data, key, PDF or publication grant."""
    subject: Subject
    lesson_id: str
    document: ExamPrintDocument
    question_count: int
    page_count: int
    publish_allowed: bool = field(default=False, init=False)
    status: str = field(default="SOURCE_MATCHED_DRAFT", init=False)


def _review_identifier(value: object) -> bool:
    return type(value) is str and 0 < len(value) <= 128 and bool(value.strip()) and value == value.strip()


def _review_pdf_reader(data: bytes):
    try:
        from pypdf import PdfReader
    except ImportError:
        raise PrintProofUnavailable("local PDF verifier unavailable") from None
    return PdfReader(BytesIO(data), strict=True)


def _expected_print_lines(items, document: ExamPrintDocument, lesson_id: str, source: str):
    """Independent exact-source oracle; do not call the draft or print renderer."""
    footer = "KiaroLabs | Offline UAT draft - review before use"
    if document is ExamPrintDocument.STUDENT_PAPER:
        pages = (len(items) + 4) // 5
        result = []
        for page in range(pages):
            lines = ["Maths - fractions", "DRAFT STUDENT PAPER", "Choose one answer for each question."]
            for i, item in enumerate(items[page * 5:(page + 1) * 5], page * 5 + 1):
                lines.append(f"{i}. {item.source_text}")
                lines.extend(f"{letter}. {option}" for letter, option in zip("ABCD", item.options, strict=True))
            lines.extend((footer, f"Page {page + 1} of {pages}"))
            result.append(lines)
        return result
    lines = ["Maths - fractions", "DRAFT TEACHER ANSWER KEY",
             "Teacher review only. Keep separate from the student paper.",
             f"Lesson {lesson_id} | {source}",
             "Coverage: addition of fractions with the same denominator",
             "Difficulty not independently assessed.", "Question", "Correct option", "Source question"]
    for i, item in enumerate(items, 1):
        if not re.fullmatch(_STEM, item.source_text) or len(item.options) != 4:
            raise FixtureError("unsupported print question coverage")
        left, right = item.source_text.removesuffix(" = ?").split(" + ")
        a, b = map(int, left.split("/")); c, d = map(int, right.split("/"))
        matches = []
        if b != d or b <= 0:
            raise FixtureError("unsupported print question coverage")
        for j, choice in enumerate(item.options):
            if not re.fullmatch(_FRACTION, choice):
                raise FixtureError("unsupported print choice")
            n, m = map(int, choice.split("/"))
            if m <= 0:
                raise FixtureError("unsupported print choice")
            if n * b == (a + c) * m:
                matches.append(j)
        if len(matches) != 1 or item.options[matches[0]] != item.answer:
            raise FixtureError("print source answer mismatch")
        j = matches[0]
        lines.extend((str(i), f"{'ABCD'[j]}. {item.options[j]}", item.question_id))
    lines.extend((footer, "Page 1 of 1"))
    return [lines]


def _verify_print_layout(page, document: ExamPrintDocument, lines: list[str]) -> None:
    """Check the narrow static A4 layout independently of text extraction.

    Extractable text is not proof it is visible or on the page. Bind drawing
    positions, fonts, colors and divider strokes to the known local format.
    This is deliberately not a general PDF sanitizer or visual sign-off.
    """
    width, height = float(page.mediabox.width), float(page.mediabox.height)
    ink, footer_ink = (0.10, 0.13, 0.18), (0.25, 0.28, 0.30)
    divider, row_divider = (0.65, 0.68, 0.72), (0.85, 0.87, 0.89)
    placements = [(44, height - 52, "/F2", 21, ink),
                  (44, height - 75, "/F2", 13, ink),
                  (44, height - 96, "/F1", 11, ink)]
    strokes = [(height - 109, divider)]
    if document is ExamPrintDocument.STUDENT_PAPER:
        for index in range((len(lines) - 5) // 5):
            y = height - 140 - 124 * index
            placements.append((44, y, "/F2", 12, ink))
            placements.extend((66, y - 22 - 19 * choice, "/F1", 12, ink)
                              for choice in range(4))
    else:
        placements.extend((44, height - offset, "/F1", 11, ink)
                          for offset in (134, 153, 172))
        columns = (44, 126, 285)
        placements.extend((x, height - 209, "/F2", 11, ink) for x in columns)
        strokes.append((height - 216, divider))
        for index in range((len(lines) - 11) // 3):
            y = height - 237 - 29 * index
            placements.extend((x, y, "/F1", 12, ink) for x in columns)
            strokes.append((y - 9, row_divider))
    # Page labels are single-digit in this bounded ten-item A4 format.
    placements.extend(((44, 29, "/F1", 10, footer_ink),
                       (width - 95.15, 29, "/F1", 10, footer_ink)))
    strokes.append((44, divider))

    def matches(actual, expected):
        return len(actual) == len(expected) and all(
            abs(float(a) - b) < 0.02 for a, b in zip(actual, expected, strict=True)
        )

    def require(condition):
        if not condition:
            raise FixtureError("print visual layout mismatch")

    fonts = page["/Resources"]["/Font"]
    require(set(fonts) == {"/F1", "/F2"})
    for name, font in (("/F1", "/Helvetica"), ("/F2", "/Helvetica-Bold")):
        require(dict(fonts[name]) == {"/BaseFont": font, "/Encoding": "/WinAnsiEncoding",
                                     "/Name": name, "/Subtype": "/Type1", "/Type": "/Font"})
    operations = page.get_contents().operations
    require(bool(operations) and len(operations) <= 500)
    text_index = stroke_index = 0
    font = color = stroke_color = position = path_start = path_end = None
    in_text = False
    for index, (args, operator) in enumerate(operations):
        if operator == b"cm":
            require(index == 0 and matches(args, (1, 0, 0, 1, 0, 0)))
        elif operator == b"BT":
            require(not in_text and not args and position is None)
            in_text = True
        elif operator == b"ET":
            require(in_text and not args and position is None)
            in_text = False
        elif operator == b"Tf":
            require(in_text and len(args) == 2 and args[0] in fonts)
            font = (str(args[0]), float(args[1]))
        elif operator == b"TL":
            require(in_text and len(args) == 1 and 0 < float(args[0]) < 40)
        elif operator == b"Tm":
            require(in_text and position is None and len(args) == 6 and
                    matches(args[:4], (1, 0, 0, 1)))
            position = args[4:]
        elif operator == b"T*":
            require(in_text and not args and position is None)
        elif operator == b"Tj":
            require(in_text and len(args) == 1 and position is not None and
                    text_index < len(placements) and font is not None and color is not None)
            x, y, expected_font, size, expected_ink = placements[text_index]
            require(matches(position, (x, y)) and font == (expected_font, size) and
                    matches(color, expected_ink))
            position = None
            text_index += 1
        elif operator == b"rg":
            require(not in_text and len(args) == 3)
            color = args
        elif operator == b"RG":
            require(not in_text and len(args) == 3)
            stroke_color = args
        elif operator == b"n":
            require(not in_text and not args and path_start is None and path_end is None)
        elif operator == b"m":
            require(not in_text and path_start is None and len(args) == 2)
            path_start = args
        elif operator == b"l":
            require(not in_text and path_start is not None and path_end is None and len(args) == 2)
            path_end = args
        elif operator == b"S":
            require(not in_text and not args and stroke_index < len(strokes) and
                    path_start is not None and path_end is not None and stroke_color is not None)
            y, expected_color = strokes[stroke_index]
            require(matches(path_start, (44, y)) and matches(path_end, (width - 44, y)) and
                    matches(stroke_color, expected_color))
            path_start = path_end = None
            stroke_index += 1
        else:
            # No additional transformations, hidden text, fills, clipping,
            # images, overlays or arbitrary drawing operations in this format.
            require(False)
    require(not in_text and position is None and path_start is None and path_end is None and
            text_index == len(lines) == len(placements) and stroke_index == len(strokes))


def _verify_internal_object_frames(data: bytes, offset: int, trailer_end: int, pages: int) -> None:
    """Reject unindexed gaps and objects in the current invariant PDF renderer.

    The inspected ReportLab format has a fixed header, six fixed objects plus
    two per page, sequential generation-zero offsets, and one classic xref
    and trailer. A PDF reader can ignore unindexed bytes while exposing the
    expected text and layout. Bind the raw envelope as well as parsed content.
    This narrow check is not a general PDF sanitizer or an external upload
    contract; a renderer-format change must be independently reviewed.
    """
    header = b"%PDF-1.3\n%\x93\x8c\x8b\x9e ReportLab Generated PDF document (opensource)\n"
    count = 6 + 2 * pages
    # Match the exact observed table/trailer shape, not PDF parser repair.
    # The invariant writer repeats the same 32-hex document identifier.
    table = re.fullmatch(
        rb"xref\n0 " + str(count + 1).encode("ascii") + rb"\n0000000000 65535 f \n"
        rb"((?:[0-9]{10} 00000 n \n)+)trailer\n<<\n/ID \n"
        rb"\[<([0-9a-f]{32})><\2>\]\n"
        rb"% ReportLab generated PDF document -- digest \(opensource\)\n\n"
        rb"/Info [0-9]{1,2} 0 R\n/Root [0-9]{1,2} 0 R\n/Size "
        + str(count + 1).encode("ascii") + rb"\n>>",
        data[offset:trailer_end],
    )
    if not data.startswith(header) or table is None:
        raise FixtureError("unexpected print object framing")
    offsets = tuple(int(line[:10]) for line in table.group(1).splitlines())
    if (len(offsets) != count or offsets[0] != len(header)
            or any(not 0 < start < end <= offset
                   for start, end in zip(offsets, (*offsets[1:], offset), strict=True))):
        raise FixtureError("unexpected print object framing")
    for number, (start, end) in enumerate(zip(offsets, (*offsets[1:], offset), strict=True), 1):
        block = data[start:end]
        if (not block.startswith(f"{number} 0 obj\n".encode("ascii"))
                or not block.endswith(b"\nendobj\n")
                or block.count(b"\nendobj\n") != 1):
            raise FixtureError("unexpected print object framing")


def review_admin_fraction_pdf(
    subject: Subject, course_id: str, lesson_id: str, question_ids: tuple[str, ...],
    document: ExamPrintDocument, data: bytes, *, enabled: bool = False,
    authorize_admin: Callable[[Subject, str, str, tuple[str, ...], ExamPrintDocument], bool] | None = None,
) -> AdminPrintReview:
    """Offline admin review of one internally generated Maths print draft.

    This is not a login, provider, upload endpoint or PDF sanitization sandbox.
    Only a trusted server may supply its own generated bytes and a separate
    admin-only authorization decision bound to the exact course, lesson,
    ordered question selection and document type. Do not feed external uploads
    to this bounded local proof. Recheck current exact scope before source
    read, after source read before parsing, and immediately before delivery.
    No output PDF, answer, publishing capability, storage or network.
    """
    if (enabled is not True or subject is not Subject.MATHS
            or not _review_identifier(course_id) or not _review_identifier(lesson_id)
            or type(question_ids) is not tuple or not 1 <= len(question_ids) <= 10
            or not all(_review_identifier(q) for q in question_ids)
            or len(set(question_ids)) != len(question_ids)
            or type(document) is not ExamPrintDocument or not callable(authorize_admin)):
        raise AdminPrintReviewDenied("verified admin print review scope required")
    def require_current_admin() -> None:
        try:
            allowed = authorize_admin(subject, course_id, lesson_id, question_ids, document)
        except Exception:
            raise AdminPrintReviewDenied("admin print review authorization unavailable") from None
        if allowed is not True:
            raise AdminPrintReviewDenied("admin print review scope denied")

    require_current_admin()
    if type(data) is not bytes or not 0 < len(data) <= 65536 or not data.startswith(b"%PDF-"):
        raise FixtureError("invalid internal print artifact")
    # The current invariant renderer emits one classic xref and exactly one
    # terminal EOF, with a final LF. PDF readers can silently ignore trailing
    # bytes after EOF (including hidden text or an answer payload). Reject
    # noncanonical framing before any fixture read or PDF parser. This is a
    # narrow internal-renderer check, not a general PDF sanitizer.
    framing = re.search(rb"\nstartxref\n([0-9]{1,5})\n%%EOF\n\Z", data)
    if (framing is None or data.count(b"%%EOF") != 1
            or data.count(b"\nstartxref\n") != 1):
        raise FixtureError("unexpected print file framing")
    offset = int(framing.group(1))
    if offset >= framing.start() or data[offset:offset + 5] != b"xref\n":
        raise FixtureError("unexpected print file framing")
    pages = ((len(question_ids) + 4) // 5
             if document is ExamPrintDocument.STUDENT_PAPER else 1)
    _verify_internal_object_frames(data, offset, framing.start(), pages)
    lesson = load_recovered_lesson(subject, lesson_id)
    require_current_admin()
    items = tuple(lesson.question(q) for q in question_ids)
    expected = _expected_print_lines(items, document, lesson_id, lesson.source)
    try:
        pdf = _review_pdf_reader(data)
        # Narrow checks for this exact existing static local renderer, not a
        # general PDF security guarantee or substitute for visual review.
        if pdf.is_encrypted or set(pdf.trailer) != {"/ID", "/Info", "/Root", "/Size"}:
            raise FixtureError("unexpected print structure")
        root = pdf.trailer["/Root"]
        if set(root) != {"/PageMode", "/Pages", "/Type"} or set(root["/Pages"]) != {"/Count", "/Kids", "/Type"}:
            raise FixtureError("unexpected print structure")
        if len(pdf.pages) != len(expected):
            raise FixtureError("print page count mismatch")
        title = ("KiaroLabs Maths - draft student paper" if document is ExamPrintDocument.STUDENT_PAPER
                 else "KiaroLabs Maths - draft teacher answer key")
        # The existing invariant renderer generates fixed metadata; do not
        # allow hidden source/answer fields, extra metadata or document swap.
        if dict(pdf.metadata or {}) != {
            "/Author": "anonymous", "/CreationDate": "D:20000101000000+00'00'",
            "/Creator": "anonymous", "/Keywords": "", "/ModDate": "D:20000101000000+00'00'",
            "/Producer": "ReportLab PDF Library - (opensource)", "/Subject": "unspecified",
            "/Title": title, "/Trapped": "/False",
        }:
            raise FixtureError("unexpected print metadata")
        for page, lines in zip(pdf.pages, expected, strict=True):
            if (set(page) != {"/Contents", "/MediaBox", "/Parent", "/Resources", "/Rotate", "/Trans", "/Type"}
                    or set(page["/Resources"]) != {"/Font", "/ProcSet"}
                    or page["/Trans"] or page.rotation != 0
                    or abs(float(page.mediabox.width) - 595.28) >= 0.1
                    or abs(float(page.mediabox.height) - 841.89) >= 0.1
                    or float(page.mediabox.left) != 0 or float(page.mediabox.bottom) != 0):
                raise FixtureError("unexpected print page structure")
            actual = [" ".join(line.split()) for line in page.extract_text().splitlines() if line.strip()]
            if actual != lines:
                raise FixtureError("print source content mismatch")
            _verify_print_layout(page, document, lines)
    except (FixtureError, PrintProofUnavailable):
        raise
    except Exception:
        raise FixtureError("internal print artifact could not be verified") from None
    result = AdminPrintReview(subject, lesson_id, document, len(items), len(expected))
    require_current_admin()
    return result
