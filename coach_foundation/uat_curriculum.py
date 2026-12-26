"""Read-only, offline access to the four approved UAT curriculum snapshots.

This is not an ingestion adapter, authorization source, public UI payload, or
database repository. Results contain answer keys: keep them server-side, behind
independently verified persona/lesson grants. No runtime entrypoint imports this
module. Never use a caller-supplied filename or fall back to another subject.
"""
import json
from dataclasses import dataclass, field
from pathlib import Path

from coach_foundation.contracts import Subject


class FixtureError(ValueError):
    """Missing, mismatched, unsupported or malformed UAT fixture."""


# Explicit mapping from the recovered source labels to the existing Subject enum.
# No source record for NVR or comprehension was recovered.
_SNAPSHOTS = {
    Subject.SPELLING: ("spelling", 869),
    Subject.SYNONYMS: ("words", 1),
    Subject.MATHS: ("math", 4),
    Subject.GRAMMAR: ("grammar", 10),
}
_SOURCE = "Founder-authorized read-only recovery 2026-12-26; offline only"
_ROOT = Path(__file__).resolve().parents[1] / "fixtures" / "uat" / "recovered"
_KEYS = {
    Subject.SPELLING: frozenset({"word_id", "word", "hint", "example_sentence", "level", "pattern"}),
    Subject.SYNONYMS: frozenset({"word_id", "word", "correct_answer", "hint", "example"}),
    Subject.MATHS: frozenset({"question_id", "stem", "options", "correct_option", "hint",
                             "explanation", "asset_ref", "asset_type", "geometry_schema", "solution"}),
    Subject.GRAMMAR: frozenset({"question_id", "question_text", "options", "correct_option",
                              "explanation", "difficulty", "question_type", "skill_tag"}),
}


@dataclass(frozen=True)
class CurriculumItem:
    question_id: str
    source_text: str = field(repr=False)
    options: tuple[str, ...] = field(repr=False)
    answer: str = field(repr=False)
    hint: str | None = field(repr=False)
    explanation: str | None = field(repr=False)
    example: str | None = field(repr=False)


@dataclass(frozen=True)
class CurriculumLesson:
    subject: Subject
    lesson_id: str
    source: str
    items: tuple[CurriculumItem, ...] = field(repr=False)

    def question(self, question_id: str) -> CurriculumItem:
        """Resolve an exact question ID inside this lesson, without fallback."""
        if not isinstance(question_id, str) or not question_id:
            raise FixtureError("exact question identifier required")
        for item in self.items:
            if item.question_id == question_id:
                return item
        raise FixtureError("question not found in selected lesson")


def _text(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 4000:
        raise FixtureError("nonempty bounded fixture text required")
    return value


def _numeric_id(value: object) -> str:
    if type(value) is not int or value <= 0:
        raise FixtureError("positive integer fixture identifier required")
    return str(value)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise FixtureError("duplicate JSON field")
        result[key] = value
    return result


def _decode(text: str):
    try:
        return json.loads(text, object_pairs_hook=_unique_object)
    except (TypeError, json.JSONDecodeError) as exc:
        raise FixtureError("invalid fixture JSON") from exc


def _snapshot(subject: Subject, lesson_id: str) -> tuple[str, int]:
    if not isinstance(subject, Subject) or subject not in _SNAPSHOTS:
        raise FixtureError("subject has no approved recovered snapshot")
    module, expected_id = _SNAPSHOTS[subject]
    if not isinstance(lesson_id, str) or lesson_id != str(expected_id):
        raise FixtureError("lesson not authorized by recovered fixture inventory")
    return module, expected_id


def _item(subject: Subject, row: object) -> CurriculumItem:
    if not isinstance(row, dict) or row.keys() != _KEYS[subject]:
        raise FixtureError("unexpected source row shape")
    if subject is Subject.SPELLING or subject is Subject.SYNONYMS:
        word = _text(row["word"])
        return CurriculumItem(
            _numeric_id(row["word_id"]), word, (),
            word if subject is Subject.SPELLING else _text(row["correct_answer"]),
            _text(row["hint"]), None,
            _text(row["example_sentence"] if subject is Subject.SPELLING else row["example"]),
        )
    options = row["options"]
    if not isinstance(options, list):
        raise FixtureError("expected option list")
    if subject is Subject.MATHS:
        # The approved fraction sample has four choices plus explicit empty padding.
        # Reject any asset-backed item; there is no verified visual evidence here.
        if len(options) != 5 or options[-1] != "" or any(
            row[key] is not None for key in ("asset_ref", "asset_type", "geometry_schema", "solution")
        ):
            raise FixtureError("unsupported maths option or asset shape")
        options = options[:4]
        question_id = _text(row["question_id"])
        stem, hint = _text(row["stem"]), _text(row["hint"])
    else:
        if row["question_type"] != "mcq" or row["skill_tag"] != "grammar":
            raise FixtureError("unsupported grammar item type")
        question_id = _numeric_id(row["question_id"])
        stem, hint = _text(row["question_text"]), None
    if len(options) != 4:
        raise FixtureError("exactly four choices required")
    choices = tuple(_text(choice) for choice in options)
    if len(set(choices)) != len(choices):
        raise FixtureError("duplicate answer choices")
    key = row["correct_option"]
    if not isinstance(key, str) or key not in ("A", "B", "C", "D"):
        raise FixtureError("invalid option answer key")
    return CurriculumItem(question_id, stem, choices, choices["ABCD".index(key)],
                          hint, _text(row["explanation"]), None)


def parse_recovered_lesson(subject: Subject, lesson_id: str, text: str) -> CurriculumLesson:
    """Validate the exact recovered wrapper and normalize only its selected lesson."""
    module, expected_id = _snapshot(subject, lesson_id)
    outer = _decode(text)
    if (not isinstance(outer, dict) or outer.keys() != {"module", "lesson_id", "source", "raw"}
            or outer["module"] != module or type(outer["lesson_id"]) is not int
            or outer["lesson_id"] != expected_id or outer["source"] != _SOURCE
            or not isinstance(outer["raw"], dict) or outer["raw"].keys() != {"text"}):
        raise FixtureError("fixture provenance or lesson scope mismatch")
    inner = _decode(outer["raw"]["text"])
    if (not isinstance(inner, list) or len(inner) != 1 or not isinstance(inner[0], dict)
            or inner[0].keys() != {"lesson_content"}
            or not isinstance(inner[0]["lesson_content"], list)
            or not inner[0]["lesson_content"]):
        raise FixtureError("invalid recovered lesson content")
    items = tuple(_item(subject, row) for row in inner[0]["lesson_content"])
    ids = {item.question_id for item in items}
    if len(ids) != len(items):
        raise FixtureError("duplicate question identifier in lesson")
    return CurriculumLesson(subject, lesson_id, _SOURCE, items)


def load_recovered_lesson(subject: Subject, lesson_id: str) -> CurriculumLesson:
    """Load one allowlisted fixture; no directory traversal or cross-subject reads."""
    module, _ = _snapshot(subject, lesson_id)
    try:
        contents = (_ROOT / (module + ".json")).read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise FixtureError("approved fixture unavailable") from exc
    return parse_recovered_lesson(subject, lesson_id, contents)
