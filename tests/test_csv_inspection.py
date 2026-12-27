"""Offline CSV syntax probes, not a curriculum sample or importer contract."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from coach_foundation.csv_inspection import inspect_lesson_csv


class CsvInspectionTests(unittest.TestCase):
    def inspect(self, data: bytes):
        # Generic synthetic columns deliberately avoid any assumed app schema.
        with TemporaryDirectory() as directory:
            path = Path(directory) / "probe.csv"
            path.write_bytes(data)
            try:
                return inspect_lesson_csv(path)
            finally:
                self.assertEqual(path.read_bytes(), data)

    def test_malformed_header_or_data_quoting_is_rejected(self):
        for data in (
            b'"col_a"x,col_b\nvalue,cell\n',
            b'col_a,col_b\n"value"x,cell\n',
            b'col_a,col_b\nvalue,"unterminated',
            b'col_a,col_b\nfirst,second\nthird,"unterminated',
            b'col_a,col_b\n"unterminated,cell',
        ):
            with self.subTest(data=data), self.assertRaisesRegex(
                ValueError, "^malformed CSV quoting or record structure$"
            ):
                self.inspect(data)

    def test_valid_bom_quoted_comma_newline_and_escaped_quote(self):
        data = (b'\xef\xbb\xbfcol_a,col_b\r\n'
                b'"a,b","line one\r\nline two"\r\n'
                b'"a""b","  "\r\n')
        result = self.inspect(data)
        self.assertEqual(result.columns, ("col_a", "col_b"))
        self.assertEqual(result.rows, 2)
        self.assertEqual(result.empty_cells, {"col_a": 0, "col_b": 1})
        self.assertEqual(result.duplicate_headers, ())

    def test_existing_header_and_width_checks(self):
        for data in (
            b'', b'col_a,\nvalue,cell\n', b'col_a,col_a\nvalue,cell\n',
            b'col_a,col_b\nvalue\n', b'col_a,col_b\nvalue,cell,extra\n',
        ):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.inspect(data)


if __name__ == "__main__":
    unittest.main()
