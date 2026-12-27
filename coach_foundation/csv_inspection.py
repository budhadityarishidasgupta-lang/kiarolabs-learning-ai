"""Read-only, offline CSV inspection. Never ingests or connects to a database."""
import csv
from dataclasses import dataclass
from pathlib import Path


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
