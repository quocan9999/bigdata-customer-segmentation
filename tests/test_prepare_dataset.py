import csv
from datetime import datetime
import importlib
from pathlib import Path
import sys
import tempfile
import unittest

from openpyxl import Workbook

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
COLUMNS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
           "UnitPrice", "CustomerID", "Country"]


class ConversionTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue((ROOT / "scripts/prepare_dataset.py").is_file(),
                        "prepare_dataset implementation is missing")
        self.module = importlib.import_module("prepare_dataset")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def workbook(self, rows, header=COLUMNS):
        book = Workbook()
        book.active.title = "transactions"
        book.active.append(header)
        for row in rows:
            book.active.append(row)
        path = self.folder / "input.xlsx"
        book.save(path)
        book.close()
        return path

    def convert(self, source):
        return self.module.convert_workbook(
            source, self.folder / "output.csv", self.folder / "conversion.json"
        )

    def test_preserves_duplicates_blanks_ids_money_quotes_and_newlines(self):
        row = [123, "001A", 'a,"b"\nline', 2, datetime(2020, 1, 2, 3, 4, 5),
               1.23456789, "00042", "UK"]
        source = self.workbook([row, row, [None] * 8,
                                ["C9", 42, None, -1, "not-a-date", -2.5, 77.0, None]])
        result = self.convert(source)
        with (self.folder / "output.csv").open(encoding="utf-8", newline="") as f:
            rows = list(csv.reader(f))
        self.assertEqual(rows[0], COLUMNS)
        self.assertEqual(len(rows) - 1, 4)
        self.assertEqual(rows[1], rows[2])
        self.assertEqual(rows[3], [""] * 8)
        self.assertEqual(rows[1][0:3], ["123", "001A", 'a,"b"\nline'])
        self.assertEqual(rows[1][4:7], ["2020-01-02 03:04:05", "1.23456789", "00042"])
        self.assertEqual(rows[4][1], "42")
        self.assertEqual(rows[4][4], "not-a-date")
        self.assertEqual(rows[4][6], "77")
        self.assertEqual(result["excel_data_rows"], result["csv_data_rows"])
        self.assertEqual(result["csv_data_rows"], 4)
        self.assertFalse(result["cleaning_applied"])

    def test_wrong_header_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "header"):
            self.convert(self.workbook([], header=list(reversed(COLUMNS))))

    def test_extra_column_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "8|column|header"):
            self.convert(self.workbook([], header=COLUMNS + ["extra"]))

    def test_invalid_excel_is_rejected(self):
        source = self.folder / "bad.xlsx"
        source.write_bytes(b"not an Excel workbook")
        with self.assertRaises(ValueError):
            self.convert(source)

    def test_non_xlsx_format_is_rejected(self):
        source = self.folder / "bad.csv"
        source.write_text("wrong format", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "xlsx"):
            self.convert(source)

    def test_formula_is_rejected_instead_of_replaced_by_blank(self):
        source = self.workbook([["I1", "A", "x", 1, datetime(2020, 1, 1),
                                 "=1+2", "1", "UK"]])
        with self.assertRaisesRegex(ValueError, "formula"):
            self.convert(source)

    def test_existing_output_is_not_overwritten(self):
        source = self.workbook([["I1", "A", "x", 1, datetime(2020, 1, 1), 2, "1", "UK"]])
        target = self.folder / "output.csv"
        target.write_bytes(b"keep this")
        with self.assertRaises(FileExistsError):
            self.convert(source)
        self.assertEqual(target.read_bytes(), b"keep this")

    def test_subsecond_date_is_not_silently_truncated(self):
        source = self.workbook([["I1", "A", "x", 1,
                                 datetime(2020, 1, 1, microsecond=123000), 2, "1", "UK"]])
        with self.assertRaisesRegex(ValueError, "subsecond"):
            self.convert(source)


if __name__ == "__main__":
    unittest.main()
