import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class UploadProvenanceTests(unittest.TestCase):
    def check_case(self, change, expected_exit):
        script = ROOT / "scripts/verify_p2_inputs.ps1"
        self.assertTrue(script.exists(), "Pre-submit provenance guard is missing")
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            conversion = {"csv_sha256": "a" * 64, "csv_bytes": 42, "csv_data_rows": 2}
            upload = {"status": "verified", "source_sha256": "a" * 64,
                      "hdfs_readback_sha256": "a" * 64, "source_bytes": 42,
                      "hdfs_bytes": 42, "run_id": "test",
                      "hdfs_uri": "hdfs://namenode:8020/bigdata/raw/online_retail/test/online_retail.csv"}
            upload.update(change)
            (folder / "conversion.json").write_text(json.dumps(conversion), encoding="utf-8")
            (folder / "upload.json").write_text(json.dumps(upload), encoding="utf-8")
            result = subprocess.run(["powershell.exe", "-NoProfile", "-File", str(script),
                                     "-ConversionMetadata", str(folder / "conversion.json"),
                                     "-UploadManifest", str(folder / "upload.json")],
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            self.assertEqual(result.returncode, expected_exit, result.stderr.decode(errors="replace"))

    def test_matching_conversion_and_hdfs_are_accepted(self):
        self.check_case({}, 0)

    def test_replaced_csv_with_same_row_count_is_rejected(self):
        self.check_case({"source_sha256": "b" * 64, "hdfs_readback_sha256": "b" * 64}, 1)

    def test_different_hdfs_readback_is_rejected(self):
        self.check_case({"hdfs_readback_sha256": "b" * 64}, 1)

    def test_changed_byte_size_is_rejected(self):
        self.check_case({"hdfs_bytes": 43}, 1)
