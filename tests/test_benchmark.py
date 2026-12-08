"""P8 benchmark arithmetic, isolation and distributed replication checks."""
from copy import deepcopy
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
JOBS = ROOT / 'jobs' if (ROOT / 'jobs').exists() else Path('/opt/project/jobs')
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(ROOT / 'scripts'))


def implementation(test):
    test.assertTrue((JOBS / 'benchmark.py').exists(), 'P8 benchmark helper missing')
    import benchmark
    return benchmark


class BenchmarkContractTests(unittest.TestCase):
    def test_scale_requires_positive_integer_and_caps_unplanned_large_runs(self):
        b = implementation(self)
        for value in (1, 2, 5, 10):
            self.assertEqual(b.validate_scale(value), value)
        for value in (True, 0, -1, 1.5, '2', 11):
            with self.subTest(value=value), self.assertRaises(ValueError):
                b.validate_scale(value)

    def test_namespace_and_source_must_be_explicit_and_cannot_escape(self):
        b = implementation(self)
        self.assertEqual(b.benchmark_uri('p8-test'), 'hdfs://namenode:8020/bigdata/benchmark/p8-test')
        b.validate_source('hdfs://namenode:8020/bigdata/raw/online_retail/p2/online_retail.csv', 'a' * 64)
        for run in ('../p6', '.', 'a/b', ' a', 'a\\b'):
            with self.subTest(run=run), self.assertRaises(ValueError):
                b.benchmark_uri(run)
        for uri, checksum in [('hdfs://namenode:8020/bigdata/raw/*.csv', 'a' * 64),
                              ('hdfs://namenode:8020/bigdata/raw/../p6.csv', 'a' * 64),
                              ('file:///tmp/input.csv', 'a' * 64),
                              ('hdfs://namenode:8020/a.csv', 'bad')]:
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                b.validate_source(uri, checksum)

    def test_reconciliation_uses_measured_counts_and_exact_money(self):
        b = implementation(self)
        base = dict(raw_count=3, clean_count=2, rejected_count=1, clean_total_amount='1.250001')
        scaled = dict(raw_count=15, clean_count=10, rejected_count=5, clean_total_amount='6.250005')
        self.assertTrue(b.validate_reconciliation(base, scaled, 5))
        for field, bad in [('raw_count', 14), ('clean_count', 9), ('rejected_count', 4),
                           ('clean_total_amount', '6.250004')]:
            altered = dict(scaled, **{field: bad})
            with self.subTest(field=field), self.assertRaises(ValueError):
                b.validate_reconciliation(base, altered, 5)

    def test_throughput_divides_actual_rows_by_completed_etl_seconds(self):
        b = implementation(self)
        self.assertEqual(b.throughput(120, 2.5), 48.0)
        for rows, seconds in [(0, 1), (-1, 1), (1, 0), (1, float('nan')), (1, float('inf'))]:
            with self.subTest(rows=rows, seconds=seconds), self.assertRaises(ValueError):
                b.throughput(rows, seconds)

    def test_summary_excludes_warmup_and_failed_measurements_but_reports_them(self):
        b = implementation(self)
        rows = [dict(scale_factor=s, trial=i, warmup=False, status='ok', elapsed_seconds=t,
                     throughput_rows_per_second=100 * s / t)
                for s, times in [(1, [2, 4, 3]), (2, [6, 8, 7])] for i, t in enumerate(times, 1)]
        rows += [dict(rows[0], warmup=True, elapsed_seconds=100),
                 dict(rows[0], status='failed', elapsed_seconds=500)]
        summary = b.summarize(rows)
        self.assertEqual(summary[0]['elapsed_median_seconds'], 3)
        self.assertEqual(summary[0]['elapsed_min_seconds'], 2)
        self.assertEqual(summary[0]['elapsed_max_seconds'], 4)
        self.assertEqual(summary[0]['successful_trials'], 3)
        self.assertEqual(summary[0]['failed_trials'], 1)
        self.assertAlmostEqual(summary[1]['time_ratio_vs_1x'], 7 / 3)

    def test_resource_observations_are_project_scoped_sampled_and_time_matched(self):
        implementation(self)
        import run_benchmark as runner
        rows = [dict(etl_started_unix=10, etl_ended_unix=20)]
        samples = [dict(observed_unix=t, containers=[dict(CPUPerc=cpu, MemUsage=ram)])
                   for t, cpu, ram in [(5, '99%', '9GiB / 10GiB'), (15, '50%', '100MiB / 1GiB'),
                                        (18, '20%', '200MiB / 1GiB')]]
        runner.attach_observations(rows, samples)
        self.assertEqual(rows[0]['observed_cpu_percent_max_sum'], 50)
        self.assertEqual(rows[0]['observed_ram_bytes_max_sum'], 200 * 1024 ** 2)
        self.assertEqual(rows[0]['resource_sample_count'], 2)
        self.assertEqual(rows[0]['resource_sample_interval_seconds'], 5)
        self.assertIn('sample', rows[0]['resource_observation_note'])


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark tests require the Spark container')
class SparkBenchmarkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master('local[2]').appName('P8BenchmarkTests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.spark.sparkContext.addPyFile(str(JOBS / 'cleaning.py'))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_replication_preserves_raw_fields_and_normalized_duplicate_policy(self):
        b = implementation(self)
        from cleaning import COLUMNS, clean_frames, configure, read_raw
        configure(self.spark)
        row = [' I1 ', 'A', 'quote,"x"\nline', '2', '2020-01-01 00:00:00', '1.250001', '001', ' UK ']
        raw = self.spark.createDataFrame([row, row[:-2] + [None, 'UK']], list(COLUMNS))
        with tempfile.TemporaryDirectory() as tmp:
            uri = (Path(tmp) / 'input').as_uri()
            b.generate_input(self.spark, raw, 2, uri, 2)
            reread = read_raw(self.spark, uri)
            self.assertEqual(reread.count(), 4)
            self.assertEqual(reread.where(reread.InvoiceNo == ' I1 ').count(), 4)
            self.assertEqual(reread.where(reread.Description == row[2]).count(), 4)
            annotated, _, quality = clean_frames(reread)
            try:
                self.assertEqual(quality['clean_count'], 2)
                self.assertEqual(quality['rejected_count'], 2)
                self.assertEqual(quality['duplicate_clean']['extra_rows'], 1)
            finally:
                annotated.unpersist(blocking=True)
            with self.assertRaises(Exception):
                b.generate_input(self.spark, raw, 2, uri, 2)

    def test_trial_waits_for_parquet_and_releases_cleaning_cache(self):
        b = implementation(self)
        from cleaning import COLUMNS, configure
        configure(self.spark)
        raw = self.spark.createDataFrame([['I1','A','x','2','2020-01-01 00:00:00','1.25','001','UK']], list(COLUMNS))
        baseline = dict(raw_count=1, clean_count=1, rejected_count=0, clean_total_amount='2.500000')
        with tempfile.TemporaryDirectory() as tmp:
            uri = (Path(tmp) / 'input').as_uri()
            b.generate_input(self.spark, raw, 2, uri, 2)
            output = (Path(tmp) / 'output').as_uri()
            result = b.run_trial(self.spark, uri, output, baseline, 2, 1, False)
            self.assertEqual(result['status'], 'ok')
            self.assertEqual(self.spark.read.parquet(output).count(), 2)
            self.assertEqual(result['throughput_rows_per_second'], 2 / result['elapsed_seconds'])
            self.assertGreaterEqual(result['elapsed_seconds'], result['output_write_seconds'])
            self.assertEqual(self.spark._jsc.sc().getPersistentRDDs().size(), 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
