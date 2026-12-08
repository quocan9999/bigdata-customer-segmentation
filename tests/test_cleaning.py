"""Hand-checked P3 fixtures; Spark cases run inside the existing Spark image."""
import csv
from decimal import Decimal
import hashlib
import importlib.util
import io
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
JOBS = ROOT / 'jobs' if (ROOT / 'jobs').exists() else Path('/opt/project/jobs')
sys.path.insert(0, str(JOBS))


def implementation(test):
    test.assertTrue((JOBS / 'cleaning.py').exists(), 'P3 cleaning implementation is missing')
    import cleaning
    return cleaning


class ExactInputTests(unittest.TestCase):
    def test_money_preserves_exact_values_and_rejects_rounding(self):
        module = implementation(self)
        for text, value, error in [
            (' 1.234567 ', Decimal('1.234567'), None),
            ('1.230000000', Decimal('1.230000'), None),
            ('1e2', Decimal('100.000000'), None),
            ('1e-7', None, 'precision'), ('1.0000001', None, 'precision'),
            ('99999999999999.999999', Decimal('99999999999999.999999'), None),
            ('100000000000000', None, 'overflow'), ('1e999999', None, 'overflow'),
            ('-2', Decimal('-2.000000'), None), ('0', Decimal('0.000000'), None),
            ('NaN', None, 'invalid'), ('Infinity', None, 'invalid'),
            ('oops', None, 'invalid'), (None, None, 'missing'), (' ', None, 'missing')]:
            with self.subTest(text=text):
                observed = module.parse_price(text)
                self.assertEqual(observed, (value, error))

    def test_csv_structure_and_checksum_guard_prevents_silent_token_loss(self):
        module = implementation(self)
        stream = io.StringIO(newline='')
        writer = csv.writer(stream, lineterminator='\n')
        writer.writerow(module.COLUMNS)
        writer.writerow(['I1', 'A', 'quote,"x"\nline', '1', '2020-01-01 00:00:00', '2', '001', 'UK'])
        content = stream.getvalue().encode('utf-8')
        result = module.inspect_csv(('fixture.csv', content))
        self.assertEqual(result['rows'], 1)
        self.assertEqual(result['sha256'], hashlib.sha256(content).hexdigest())
        self.assertEqual(result['bytes'], len(content))
        header = ','.join(module.COLUMNS) + '\n'
        for body in ['I1,A,x,1,date,2,001,UK,EXTRA\n', 'I1,A\n', '\n', '"unterminated\n']:
            with self.subTest(body=body), self.assertRaises(ValueError):
                module.inspect_csv(('bad.csv', (header + body).encode()))
        with self.assertRaises(ValueError):
            module.inspect_csv(('bad.csv', b'wrong,header\n1,2\n'))


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark tests require the existing Spark container')
class SparkCleaningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('P3CleaningUnitTests')
                     .config('spark.driver.memory', '768m').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        if (JOBS / 'cleaning.py').exists():
            cls.spark.sparkContext.addPyFile(str(JOBS / 'cleaning.py'))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.module = implementation(self)
        self.module.configure(self.spark)

    def frame(self, updates):
        from pyspark.sql import types as T
        base = dict(zip(self.module.COLUMNS, ['I1','001A',' item ','2','2020-01-01 00:00:00','1.25','00123',' UK ']))
        rows = [dict(base, **change) for change in updates]
        schema = T.StructType([T.StructField(c, T.StringType(), True) for c in self.module.COLUMNS])
        return self.spark.createDataFrame(rows, schema)

    def test_valid_duplicate_missing_description_and_positive_outlier_are_kept(self):
        raw = self.frame([{}, {}, dict(InvoiceNo=' I2 ', Description=None, Quantity='100000', UnitPrice='0.000001')])
        annotated, clean, quality = self.module.clean_frames(raw)
        try:
            self.assertEqual(quality['raw_count'], 3)
            self.assertEqual(quality['clean_count'], 3)
            self.assertEqual(quality['rejected_count'], 0)
            self.assertEqual(quality['duplicate_extra_rows'], 1)
            self.assertEqual(quality['distinct_customers'], 1)
            self.assertEqual(quality['distinct_invoices'], 2)
            self.assertEqual(quality['distinct_customer_invoice_pairs'], 2)
            self.assertEqual(quality['clean_total_amount'], '5.100000')
            self.assertEqual(clean.filter("CustomerID = '00123'").count(), 3)
            self.assertEqual(clean.filter('Description IS NULL').count(), 1)
            self.assertEqual(clean.schema['UnitPrice'].dataType.simpleString(), 'decimal(20,6)')
            self.assertEqual(clean.schema['LineAmount'].dataType.simpleString(), 'decimal(38,6)')
        finally:
            annotated.unpersist()

    def test_first_reason_is_exclusive_and_independent_diagnostics_overlap(self):
        cases = [({}, None),
                 (dict(CustomerID=None), 'customer_id_invalid'),
                 (dict(CustomerID='bad'), 'customer_id_invalid'),
                 (dict(InvoiceNo=' '), 'invoice_or_date_invalid'),
                 (dict(InvoiceDate=None), 'invoice_or_date_invalid'),
                 (dict(InvoiceDate='2020-02-30 00:00:00'), 'invoice_or_date_invalid'),
                 (dict(InvoiceDate='2020-1-01 00:00:00'), 'invoice_or_date_invalid'),
                 (dict(InvoiceNo=' c2 '), 'cancelled_invoice'),
                 (dict(Quantity='-1'), 'quantity_invalid'), (dict(Quantity='0'), 'quantity_invalid'),
                 (dict(Quantity='1.5'), 'quantity_invalid'), (dict(Quantity='oops'), 'quantity_invalid'),
                 (dict(Quantity='9223372036854775808'), 'quantity_invalid'),
                 (dict(UnitPrice='-1'), 'unit_price_invalid'), (dict(UnitPrice='0'), 'unit_price_invalid'),
                 (dict(UnitPrice='oops'), 'unit_price_invalid'),
                 (dict(CustomerID='', InvoiceNo='C3', Quantity='-1', UnitPrice='-2'), 'customer_id_invalid')]
        annotated, clean, q = self.module.clean_frames(self.frame([c for c,r in cases]))
        try:
            self.assertEqual(q['raw_count'], 17)
            self.assertEqual(q['clean_count'], 1)
            self.assertEqual(q['rejected_count'], 16)
            self.assertEqual(q['rejected_count_by_reason'], dict(csv_structure_invalid=0, customer_id_invalid=3,
                             invoice_or_date_invalid=4, cancelled_invoice=1, quantity_invalid=5,
                             unit_price_invalid=3, line_amount_invalid=0))
            self.assertEqual(q['diagnostic_counts']['cancelled_invoice'], 2)
            self.assertEqual(q['diagnostic_counts']['quantity_invalid'], 6)
            self.assertEqual(q['diagnostic_counts']['unit_price_invalid'], 4)
            self.assertEqual(q['diagnostic_counts']['line_amount_invalid'], 4,
                             'Independent null amounts must include invalid input operands')
        finally:
            annotated.unpersist()

    def test_source_precision_or_price_overflow_fails_instead_of_rounding(self):
        for price in ['1.0000001', '100000000000000']:
            with self.subTest(price=price), self.assertRaisesRegex(ValueError, 'precision|overflow'):
                self.module.clean_frames(self.frame([{}, dict(UnitPrice=price)]))

    def test_control_whitespace_cannot_bypass_invoice_or_customer_validation(self):
        annotated, clean, q = self.module.clean_frames(self.frame([
            {}, dict(InvoiceNo='\t'), dict(InvoiceNo='\tC1\n'),
            dict(CustomerID='\t00123\n', Description=' \tline one\nline two\t '),
            dict(CustomerID='001\n23')]))
        try:
            self.assertEqual(q['clean_count'], 2)
            self.assertEqual(q['rejected_count_by_reason']['invoice_or_date_invalid'], 1)
            self.assertEqual(q['rejected_count_by_reason']['cancelled_invoice'], 1)
            self.assertEqual(q['rejected_count_by_reason']['customer_id_invalid'], 1)
            self.assertEqual(q['distinct_customers'], 1)
            self.assertEqual(clean.where(clean.Description == 'line one\nline two').count(), 1)
            self.assertEqual(clean.where("CustomerID = '00123'").count(), 2)
        finally:
            annotated.unpersist()

    def test_line_amount_overflow_is_rejected_and_total_overflow_fails(self):
        annotated, clean, q = self.module.clean_frames(self.frame([{}, dict(Quantity='9223372036854775807', UnitPrice='99999999999999')]))
        try:
            self.assertEqual(q['rejected_count_by_reason']['line_amount_invalid'], 1)
            self.assertEqual(q['clean_total_amount'], '2.500000')
        finally:
            annotated.unpersist()
        with self.assertRaisesRegex(ValueError, 'total|overflow'):
            self.module.clean_frames(self.frame([dict(Quantity='9000000000000000000', UnitPrice='10000000000000')]*2))

    def test_empty_clean_and_empty_raw_fail(self):
        for updates in [[], [dict(CustomerID=None)]]:
            with self.subTest(updates=updates), self.assertRaisesRegex(ValueError, 'empty|no valid'):
                self.module.clean_frames(self.frame(updates))

    def test_parquet_readback_and_no_overwrite(self):
        annotated, clean, q = self.module.clean_frames(self.frame([{}, {}]))
        try:
            with tempfile.TemporaryDirectory() as folder:
                path = (Path(folder)/'clean').as_uri()
                self.module.assert_new_outputs(self.spark, [path])
                self.module.write_and_verify(clean, path, q)
                self.assertTrue(q['readback']['passed'])
                self.assertEqual(q['readback']['clean_total_amount'], '5.000000')
                with self.assertRaises(FileExistsError):
                    self.module.assert_new_outputs(self.spark, [path])
                with self.assertRaises(Exception):
                    self.module.write_and_verify(clean, path, q)
                self.assertEqual(self.spark.read.parquet(path).count(), 2)
        finally:
            annotated.unpersist()


if __name__ == '__main__':
    unittest.main(verbosity=2)
