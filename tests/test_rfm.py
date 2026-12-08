"""Independent P4 formula, provenance, corruption and roundtrip checks."""
from copy import deepcopy
from datetime import datetime, date
from decimal import Decimal
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
JOBS = ROOT/'jobs' if (ROOT/'jobs').exists() else Path('/opt/project/jobs')
sys.path.insert(0, str(JOBS))


def implementation(test):
    test.assertTrue((JOBS/'rfm.py').exists(), 'P4 RFM implementation is missing')
    import rfm
    return rfm


class ProvenanceTests(unittest.TestCase):
    def check_bundle(self, change=None, tamper=False):
        module = implementation(self)
        schema = {'type':'struct','fields':[{'name':name,'type':kind,'nullable':True,'metadata':{}} for name,kind in [
            ('InvoiceNo','string'),('StockCode','string'),('Description','string'),('Quantity','long'),
            ('InvoiceDate','timestamp'),('UnitPrice','decimal(20,6)'),('CustomerID','string'),('Country','string'),('LineAmount','decimal(38,6)')]]}
        clean_uri='hdfs://namenode:8020/bigdata/clean/transactions/p3-fixture-source'
        summary=dict(clean_count=4,distinct_customers=2,distinct_invoices=3,distinct_customer_invoice_pairs=3,
                     clean_total_amount='42.000000',date_min='2020-01-01 00:00:00',date_max='2020-01-03 00:00:00')
        q=dict(summary,run_id='p3-fixture-source',status='complete',source_run_id='p2-fixture',
               source_sha256='1'*64,clean_uri=clean_uri,clean_schema=schema,row_reconciliation_passed=True,
               raw_count=6,rejected_count=2,currency='GBP',dataset_kind='research_candidate',
               source_uri='hdfs://namenode:8020/bigdata/raw/online_retail/p2-fixture/online_retail.csv',application_id='app-fixture-source',
               source_preflight=dict(sha256='1'*64,file='hdfs://namenode:8020/bigdata/raw/online_retail/p2-fixture/online_retail.csv',rows=6,bytes=1234),
               readback=dict(summary,passed=True,multiset_equal=True,violation_count=0,schema=schema))
        v=dict(status='passed',row_reconciliation=True,parquet_readback=deepcopy(q['readback']),
               hdfs_log_json_equal=True,source_hash_after_matches=True)
        m=dict(schema_version=1,phase='P3',status='complete',run_id=q['run_id'],source_run_id=q['source_run_id'],
               source_sha256=q['source_sha256'],clean_uri=clean_uri,clean_count=4,raw_count=6,rejected_count=2,
               clean_total_amount='42.000000',currency='GBP',application_id='app-fixture-source',
               source_uri=q['source_uri'])
        if change:
            change(m,q,v)
        with tempfile.TemporaryDirectory() as folder:
            folder=Path(folder)
            files={}
            for name,obj in [('data_quality.json',q),('validation.json',v)]:
                path=folder/name
                path.write_text(json.dumps(obj),encoding='utf-8')
                files[name]=dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest(),bytes=path.stat().st_size)
            m['files']=files
            fsck='''/bigdata/clean/transactions/p3-fixture-source/part-00000-test.snappy.parquet 100 bytes, replicated: replication=1, 1 block(s): OK
0. BP-test:blk_1_1 len=100 Live_repl=1
Status: HEALTHY
'''
            (folder/'logs').mkdir()
            (folder/'logs/31-hdfs-fsck.stdout.txt').write_text(fsck,encoding='utf-8')
            part=folder/'logs/31-hdfs-fsck.stdout.txt'
            m['files']['logs/31-hdfs-fsck.stdout.txt']=dict(sha256=hashlib.sha256(part.read_bytes()).hexdigest(),bytes=part.stat().st_size)
            (folder/'manifest.json').write_text(json.dumps(m),encoding='utf-8')
            if tamper:
                (folder/'data_quality.json').write_text('{}',encoding='utf-8')
            return module.load_p3_provenance(folder,'p3-fixture-source','1'*64)

    def test_matching_verified_p3_metadata_yields_expected_input(self):
        observed=self.check_bundle()
        self.assertEqual(observed['expected']['clean_count'],4)
        self.assertEqual(observed['expected']['clean_total_amount'],'42.000000')
        self.assertEqual(observed['source_run_id'],'p3-fixture-source')

    def test_tampered_quality_hash_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'hash|integrity'):
            self.check_bundle(tamper=True)

    def test_incomplete_failed_or_mismatched_provenance_is_rejected(self):
        changes=[lambda m,q,v:m.update(status='partial'),
                 lambda m,q,v:q.update(source_sha256='2'*64),
                 lambda m,q,v:v['parquet_readback'].update(multiset_equal=False),
                 lambda m,q,v:m.update(clean_count=5),
                 lambda m,q,v:q['readback'].update(clean_total_amount='41.000000'),
                 lambda m,q,v:q['clean_schema']['fields'][5].update(type='double')]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.check_bundle(change=change)

    def test_synthetic_source_wrong_preflight_and_text_failure_flags_are_rejected(self):
        changes=[lambda m,q,v:q.update(dataset_kind='synthetic_fixture'),
                 lambda m,q,v:(m.update(source_sha256='2'*64),q.update(source_sha256='2'*64)),
                 lambda m,q,v:v.update(source_hash_after_matches='false'),
                 lambda m,q,v:v['parquet_readback'].update(passed='false'),
                 lambda m,q,v:q.update(application_id='other-app'),
                 lambda m,q,v:(m.update(source_sha256='2'*64),q.update(source_sha256='2'*64),q['source_preflight'].update(sha256='2'*64))]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.check_bundle(change=change)

    def test_changed_historical_file_identity_is_rejected(self):
        module=implementation(self)
        self.assertTrue(hasattr(module,'match_source_snapshot'),'Historical block identity guard is missing')
        expected=[dict(path='/clean/part-1.parquet',bytes=100,blocks=['BP-test:blk_1_1'])]
        replaced=dict(files=[dict(path='/clean/part-1.parquet',bytes=100,blocks=['BP-test:blk_2_2'],sha256='a'*64)])
        with self.assertRaises(ValueError):
            module.match_source_snapshot(replaced,expected)


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark RFM cases run in the existing container')
class SparkRFMTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark=SparkSession.builder.master('local[2]').appName('P4RFMUnitTests').config('spark.driver.memory','768m').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
        for name in ['cleaning.py','rfm.py']:
            if (JOBS/name).exists():
                cls.spark.sparkContext.addPyFile(str(JOBS/name))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.module=implementation(self)
        self.module.configure(self.spark)

    def frame(self, records=None):
        from pyspark.sql import types as T
        schema=T.StructType([
            T.StructField('InvoiceNo',T.StringType()),T.StructField('StockCode',T.StringType()),
            T.StructField('Description',T.StringType()),T.StructField('Quantity',T.LongType()),
            T.StructField('InvoiceDate',T.TimestampType()),T.StructField('UnitPrice',T.DecimalType(20,6)),
            T.StructField('CustomerID',T.StringType()),T.StructField('Country',T.StringType()),
            T.StructField('LineAmount',T.DecimalType(38,6))])
        # Customer A/B in ACCEPTANCE_CRITERIA are mapped to numeric string IDs 001/002, respecting P3.
        records=records if records is not None else [
            ('001','I1','2020-01-01 09:00:00','10'),('001','I1','2020-01-01 15:00:00','20'),
            ('001','I2','2020-01-03 23:59:00','5'),('002','I3','2020-01-02 12:00:00','7')]
        return self.spark.createDataFrame([(invoice,'A',None,1,datetime.strptime(stamp,'%Y-%m-%d %H:%M:%S'),Decimal(amount),customer,'UK',Decimal(amount)) for customer,invoice,stamp,amount in records],schema)

    def test_acceptance_example_dates_distinct_invoices_and_exact_money(self):
        frame=self.frame()
        features=self.module.build_rfm(frame)
        actual={row.CustomerID:row.asDict() for row in features.limit(3).collect()}
        self.assertEqual((actual['001']['Recency'],actual['001']['Frequency'],actual['001']['Monetary']),(1,2,Decimal('35.000000')))
        self.assertEqual((actual['002']['Recency'],actual['002']['Frequency'],actual['002']['Monetary']),(2,1,Decimal('7.000000')))
        self.assertEqual(actual['001']['AnalysisDate'],date(2020,1,4))
        self.assertEqual(actual['001']['LastPurchaseDate'],date(2020,1,3))
        self.assertEqual(features.schema['Monetary'].dataType.simpleString(),'decimal(38,6)')
        check=self.module.validate_rfm(frame,features)
        self.assertEqual(check['total_frequency'],3)
        self.assertEqual(check['total_monetary'],'42.000000')
        self.assertTrue(check['per_customer_equal'])
        summary={row['feature']:row for row in self.module.summarize(features)}
        self.assertEqual(summary['Recency']['count'],2)
        self.assertEqual(summary['Frequency']['mean'],1.5)
        self.assertEqual(summary['Monetary']['min'],Decimal('7.000000'))
        self.assertEqual(summary['Monetary']['max'],Decimal('35.000000'))
        self.assertEqual(summary['Monetary']['mean'],21.0)

    def test_duplicates_and_shared_invoice_keep_money_not_extra_frequency(self):
        frame=self.frame([('001','I1','2020-01-03 01:00:00','0.1'),('001','I1','2020-01-03 01:00:00','0.1'),
                          ('001','I1','2020-01-03 22:00:00','0.2'),('002','I1','2020-01-02 00:00:00','0.3')])
        features=self.module.build_rfm(frame)
        check=self.module.validate_rfm(frame,features)
        self.assertEqual(check['total_frequency'],2)
        self.assertEqual(check['total_monetary'],'0.700000')
        self.assertEqual(check['source_summary']['distinct_invoices'],1)
        self.assertEqual(check['source_summary']['distinct_customer_invoice_pairs'],2)
        row=features.where("CustomerID='001'").first()
        self.assertEqual(row.Frequency,1)
        self.assertEqual(row.Monetary,Decimal('0.400000'))

    def test_per_customer_corruption_is_caught_even_when_totals_match(self):
        from pyspark.sql import functions as F
        frame=self.frame()
        original=self.module.build_rfm(frame)
        changed=original.withColumn('Monetary',F.when(F.col('CustomerID')=='001',F.lit('7.000000')).otherwise(F.lit('35.000000')).cast('decimal(38,6)'))
        with self.assertRaisesRegex(ValueError,'customer|per-customer'):
            self.module.validate_rfm(frame,changed)
        with self.assertRaises(ValueError):
            self.module.validate_rfm(frame,original.unionByName(original.limit(1)))
        with self.assertRaises(ValueError):
            self.module.validate_rfm(frame,original.where("CustomerID='001'"))
        wrong_ids=original.withColumn('CustomerID',F.when(F.col('CustomerID')=='002',F.lit('003')).otherwise(F.col('CustomerID')))
        with self.assertRaisesRegex(ValueError,'ID sets'):
            self.module.validate_rfm(frame,wrong_ids)

    def test_empty_wrong_schema_or_invalid_clean_input_fails(self):
        from pyspark.sql import functions as F
        base=self.frame()
        cases=[base.limit(0),base.drop('LineAmount'),base.withColumn('LineAmount',F.col('LineAmount').cast('double')),
               base.withColumn('CustomerID',F.lit(None).cast('string')),base.withColumn('InvoiceDate',F.lit(None).cast('timestamp')),
               base.withColumn('InvoiceNo',F.lit('C1')),base.withColumn('Quantity',F.lit(0).cast('long')),
               base.withColumn('LineAmount',F.lit('-1').cast('decimal(38,6)'))]
        for frame in cases:
            with self.subTest(schema=frame.schema.simpleString()),self.assertRaises(ValueError):
                self.module.build_rfm(frame)

    def test_monetary_overflow_fails(self):
        from pyspark.sql import functions as F
        frame=(self.frame().limit(2).withColumn('Quantity',F.lit(9000000000000000000).cast('long'))
               .withColumn('UnitPrice',F.lit('10000000000000').cast('decimal(20,6)'))
               .withColumn('LineAmount',F.lit('90000000000000000000000000000000.000000').cast('decimal(38,6)')))
        with self.assertRaisesRegex(ValueError,'overflow|total'):
            self.module.build_rfm(frame)

    def test_expected_metadata_mismatch_and_wrong_analysis_date_fail(self):
        from pyspark.sql import functions as F
        frame=self.frame()
        with self.assertRaisesRegex(ValueError,'metadata|source|count'):
            self.module.build_rfm(frame,expected={'clean_count':5})
        features=self.module.build_rfm(frame).withColumn('AnalysisDate',F.lit('2020-01-05').cast('date'))
        with self.assertRaises(ValueError):
            self.module.validate_rfm(frame,features)

    def test_roundtrip_no_overwrite_and_missing_success_marker_fail(self):
        from cleaning import assert_new_outputs
        frame=self.frame()
        features=self.module.build_rfm(frame)
        with tempfile.TemporaryDirectory() as folder:
            path=(Path(folder)/'features').as_uri()
            assert_new_outputs(self.spark,[path])
            observed=self.module.write_and_verify(frame,features,path)
            self.assertTrue(observed['multiset_equal'])
            self.assertTrue(observed['per_customer_equal'])
            with self.assertRaises(FileExistsError):
                assert_new_outputs(self.spark,[path])
            with self.assertRaises(Exception):
                self.module.write_and_verify(frame,features,path)
            missing=(Path(folder)/'missing').as_uri()
            with self.assertRaisesRegex(ValueError,'SUCCESS|snapshot|missing'):
                self.module.snapshot_files(self.spark,missing)
            self.assertTrue(hasattr(self.module,'claim_run'),'Exclusive run claim is missing')
            claim=(Path(folder)/'claim').as_uri()
            self.module.claim_run(self.spark,claim,'test-run')
            with self.assertRaises(FileExistsError):
                self.module.claim_run(self.spark,claim,'other-run')


if __name__=='__main__':
    unittest.main(verbosity=2)
