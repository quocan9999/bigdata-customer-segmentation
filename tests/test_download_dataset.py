import hashlib
import importlib
from pathlib import Path
import sys
import tempfile
import unittest
from zipfile import ZipFile

from openpyxl import Workbook

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))


class DownloadExtractionTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue((ROOT / "scripts/download_dataset.py").is_file(),
                        "download_dataset implementation is missing")
        self.module = importlib.import_module("download_dataset")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def test_extracts_only_expected_workbook_and_preserves_bytes(self):
        book = Workbook()
        source = self.folder / "source.xlsx"
        book.save(source)
        book.close()
        archive = self.folder / "official.zip"
        with ZipFile(archive, "w") as z:
            z.write(source, "Online Retail.xlsx")
            z.writestr("../../unwanted.txt", "must not be extracted")
        target = self.folder / "Online Retail.xlsx"
        info = self.module.extract_workbook(archive, target)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertEqual(info["sha256"], hashlib.sha256(source.read_bytes()).hexdigest())
        self.assertFalse((self.folder / "unwanted.txt").exists())

    def test_missing_workbook_is_rejected(self):
        archive = self.folder / "wrong.zip"
        with ZipFile(archive, "w") as z:
            z.writestr("wrong.csv", "not the dataset")
        with self.assertRaisesRegex(ValueError, "Online Retail.xlsx"):
            self.module.extract_workbook(archive, self.folder / "output.xlsx")

    def test_invalid_archive_is_rejected(self):
        archive = self.folder / "wrong.zip"
        archive.write_bytes(b"HTML error page")
        with self.assertRaises(ValueError):
            self.module.extract_workbook(archive, self.folder / "output.xlsx")


if __name__ == "__main__":
    unittest.main()
