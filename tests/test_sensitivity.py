"""P8 sensitivity isolation, exact deltas, identity and label-agreement guards."""
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
JOBS = ROOT / 'jobs' if (ROOT / 'jobs').exists() else Path('/opt/project/jobs')
sys.path.insert(0, str(JOBS))
sys.path.insert(0, str(Path(__file__).resolve().parent))


def implementation(test):
    test.assertTrue((JOBS / 'sensitivity.py').exists(), 'P8 sensitivity helper missing')
    import sensitivity
    return sensitivity


class SensitivityContractTests(unittest.TestCase):
    def test_maxiter_changes_only_iteration_limit_and_never_mutates_history(self):
        s = implementation(self)
        params = dict(k=4, seed=42, maxIter=30, featuresCol='features', predictionCol='Cluster',
                      initMode='k-means||', initSteps=2, tol=.0001, distanceMeasure='euclidean',
                      maxBlockSizeInMB=0., solver='auto')
        before = deepcopy(params)
        changed = s.experiment_parameters(params, 100)
        self.assertEqual(params, before)
        self.assertEqual(changed, dict(before, maxIter=100))
        for bad in (True, 0, -1, 1.5, '60', 101):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                s.experiment_parameters(params, bad)
        for field, value in [('k', 3), ('seed', 123), ('featuresCol', 'wrong'), ('predictionCol', 'prediction')]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                s.experiment_parameters(dict(params, **{field: value}), 60)

    def test_decimal_delta_preserves_small_changes_at_large_magnitudes(self):
        s = implementation(self)
        self.assertEqual(s.exact_money_delta('99999999999999999999999999999999.000002',
                                            '99999999999999999999999999999999.000001'), '-0.000001')
        self.assertEqual(s.exact_money_delta('10.123456', '9.123455'), '-1.000001')
        for value in ('NaN', 'Infinity', 'oops'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                s.exact_money_delta(value, '1')

    def test_namespace_cannot_target_historical_or_escape(self):
        s = implementation(self)
        self.assertEqual(s.sensitivity_uri('p8-unit'), 'hdfs://namenode:8020/bigdata/sensitivity/p8-unit')
        for value in ('../p5', 'a/b', ' a', '.', 'a\\b'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                s.sensitivity_uri(value)
        for uri in ('hdfs://namenode:8020/a/../b', 'file:///tmp/a', 'hdfs://namenode:8020/a/*'):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                s.validate_input_uri(uri)

    def test_portable_tree_identity_detects_content_rename_and_preserves_hidden_exclusion(self):
        s = implementation(self)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first, second = root / 'first', root / 'second'
            for directory in (first, second):
                (directory / 'metadata').mkdir(parents=True)
                (directory / 'metadata' / 'part-00000').write_bytes(b'params')
                (directory / '_SUCCESS').write_bytes(b'')
            digest = s.local_tree_sha256(first)
            self.assertEqual(digest, s.local_tree_sha256(second))
            (second / '.crc').write_bytes(b'ignored filesystem metadata')
            self.assertEqual(digest, s.local_tree_sha256(second))
            (second / 'metadata' / 'part-00000').write_bytes(b'different params')
            self.assertNotEqual(digest, s.local_tree_sha256(second))
            with self.assertRaises(ValueError):
                s.tree_sha256([dict(path='../outside', bytes=1, sha256='a' * 64)])

    def test_coverage_reports_both_denominators_and_rejects_impossible_common_count(self):
        s = implementation(self)
        got = s.coverage_summary(4, 3, 3)
        self.assertEqual(got['common_customer_count'], 3)
        self.assertEqual(got['reference_coverage_fraction'], .75)
        self.assertEqual(got['scenario_coverage_fraction'], 1.)
        self.assertEqual(got['reference_only_customers'], 1)
        for counts in ((4, 3, 4), (0, 3, 0), (3, 3, -1)):
            with self.subTest(counts=counts), self.assertRaises(ValueError):
                s.coverage_summary(*counts)

    def test_ari_remains_label_invariant_with_exact_contingency_arithmetic(self):
        s = implementation(self)
        self.assertEqual(s.C.ari_from_counts([(0, 7, 3), (1, 5, 2)]), 1.)
        self.assertEqual(s.C.ari_from_counts([(0, 0, 1), (0, 1, 1), (1, 0, 1), (1, 1, 1)]), -.5)


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark sensitivity tests require the container')
class SparkSensitivityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master('local[2]').appName('P8SensitivityTests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
        import rfm
        rfm.configure(cls.spark)
        for name in ('cleaning.py', 'rfm.py', 'clustering.py'):
            cls.spark.sparkContext.addPyFile(str(JOBS / name))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def clean_fixture(self):
        rows = [('I1', '001', '2'), ('I1', '001', '2'), ('I2', '001', '1'), ('I3', '002', '4')]
        return self.spark.createDataFrame([
            (invoice, 'A', None, 1, datetime(2020, 1, 1), Decimal(amount), customer, 'UK', Decimal(amount))
            for invoice, customer, amount in rows],
            'InvoiceNo string, StockCode string, Description string, Quantity long, InvoiceDate timestamp, UnitPrice decimal(20,6), CustomerID string, Country string, LineAmount decimal(38,6)')

    def test_exact_dedup_rebuilds_rfm_and_reports_customer_delta_without_changing_source(self):
        s = implementation(self)
        import rfm
        clean = self.clean_fixture()
        original = rfm.build_rfm(clean)
        dedup, features, delta, report = s.duplicate_scenario(clean, original)
        try:
            self.assertEqual(clean.count(), 4)
            self.assertEqual(report['clean_rows_before'], 4)
            self.assertEqual(report['clean_rows_after'], 3)
            self.assertEqual(report['duplicate_rows_removed'], 1)
            self.assertEqual(report['monetary_changed_customers'], 1)
            self.assertEqual(report['total_monetary_delta'], '-2.000000')
            self.assertEqual(report['total_frequency_delta'], 0)
            self.assertEqual(str(delta.where("CustomerID = '001'").first().MonetaryDelta), '-2.000000')
        finally:
            dedup.unpersist(blocking=True)
            features.unpersist(blocking=True)
            delta.unpersist(blocking=True)

    def test_common_ari_intersects_ids_before_strict_existing_ari(self):
        s = implementation(self)
        reference = self.spark.createDataFrame([('1', 0), ('2', 0), ('3', 1), ('4', 1)], ['CustomerID', 'Cluster'])
        scenario = self.spark.createDataFrame([('3', 9), ('2', 8), ('1', 8)], ['CustomerID', 'Cluster'])
        got = s.common_ari(reference, scenario)
        self.assertEqual(got['ari_vs_historical'], 1.)
        self.assertEqual(got['common_customer_count'], 3)
        self.assertEqual(got['reference_coverage_fraction'], .75)
        with self.assertRaises(ValueError):
            s.common_ari(reference, scenario.union(scenario.limit(1)))

    def test_outlier_cap_preserves_recency_frequency_and_exact_source(self):
        s = implementation(self)
        import rfm
        from pyspark.sql import functions as F
        original = rfm.build_rfm(self.clean_fixture())
        capped, report = s.outlier_scenario(original, quantile=.5, relative_error=0.)
        self.assertEqual(report['affected_customers'], 1)
        self.assertEqual(report['threshold_monetary'], '4.000000')
        self.assertEqual(report['total_monetary_delta'], '-1.000000')
        self.assertEqual(original.select('CustomerID', 'Recency', 'Frequency').exceptAll(capped.select('CustomerID', 'Recency', 'Frequency')).count(), 0)
        self.assertEqual(str(original.agg(F.sum('Monetary')).first()[0]), '9.000000')


if __name__ == '__main__':
    unittest.main(verbosity=2)
