"""Hand-counted synthetic P4 integration source and expected customer features."""
import argparse
from datetime import datetime
from decimal import Decimal
import csv
import hashlib
import json
from pathlib import Path
import sys

ROWS=[('001','I1','2020-01-01 09:00:00','10'),('001','I1','2020-01-01 15:00:00','20'),
      ('001','I2','2020-01-03 12:00:00','5'),('001','I2','2020-01-03 12:00:00','5'),
      ('002','I3','2020-01-02 00:00:00','7'),('002','I1','2020-01-02 20:00:00','0.1'),
      ('0003','I4','2020-01-03 22:00:00','0.2')]
EXPECTED={'001':(1,2,Decimal('40.000000'),'2020-01-03'),
          '002':(2,2,Decimal('7.100000'),'2020-01-02'),
          '0003':(1,1,Decimal('0.200000'),'2020-01-03')}
SOURCE_EXPECTED=dict(clean_count=7,distinct_customers=3,distinct_invoices=4,distinct_customer_invoice_pairs=5,
                     clean_total_amount='47.300000',date_min='2020-01-01 09:00:00',date_max='2020-01-03 22:00:00')


def prepare(uri,source_run):
    from pyspark.sql import SparkSession,types as T
    spark=SparkSession.builder.appName('P4SyntheticFixtureSource').getOrCreate()
    try:
        if not spark.sparkContext.master.startswith('spark://') or not uri.startswith('hdfs://namenode:8020/bigdata/smoke/'):
            raise ValueError('Fixture preparation must use standalone and the HDFS smoke namespace')
        spark.conf.set('spark.sql.session.timeZone','UTC')
        schema=T.StructType([T.StructField(n,t) for n,t in [
            ('InvoiceNo',T.StringType()),('StockCode',T.StringType()),('Description',T.StringType()),
            ('Quantity',T.LongType()),('InvoiceDate',T.TimestampType()),('UnitPrice',T.DecimalType(20,6)),
            ('CustomerID',T.StringType()),('Country',T.StringType()),('LineAmount',T.DecimalType(38,6))]])
        frame=spark.createDataFrame([(invoice,'A',None,1,datetime.strptime(stamp,'%Y-%m-%d %H:%M:%S'),
                                     Decimal(amount),customer,'UK',Decimal(amount)) for customer,invoice,stamp,amount in ROWS],schema)
        frame.write.mode('errorifexists').parquet(uri)
        provenance=dict(status='synthetic_expected',source_run_id=source_run,clean_uri=uri,
                        descriptor_sha256=hashlib.sha256(json.dumps(ROWS).encode()).hexdigest(),
                        expected=SOURCE_EXPECTED,currency='GBP',dataset_kind='synthetic_fixture')
        print('FIXTURE_PROVENANCE_JSON:',json.dumps(provenance,sort_keys=True),flush=True)
    finally:
        spark.stop()


def verify(report,csv_path):
    actual=json.loads(Path(report).read_text(encoding='utf-8'))
    for key,value in dict(rfm_count=3,distinct_customers=3,total_frequency=5,total_monetary='47.300000',
                          analysis_date='2020-01-04',analysis_date_count=1,per_customer_equal=True,
                          customer_id_sets_equal=True,violation_count=0).items():
        if actual[key]!=value:
            raise AssertionError((key,actual[key],value))
    assert actual['readback']['multiset_equal'] and actual['source_snapshot']['unchanged']
    assert actual['dataset_kind']=='synthetic_fixture'
    with Path(csv_path).open(encoding='utf-8',newline='') as stream:
        rows=list(csv.DictReader(stream))
    assert len(rows)==3 and {row['CustomerID'] for row in rows}==set(EXPECTED)
    for row in rows:
        expected=EXPECTED[row['CustomerID']]
        assert (int(row['Recency']),int(row['Frequency']),Decimal(row['Monetary']),row['LastPurchaseDate'])==expected
        assert row['AnalysisDate']=='2020-01-04'
    print('P4_FIXTURE_CUSTOMER_VALIDATION: PASS')


def audit(uri,claim_uri,replacement_uri):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from pyspark.sql import SparkSession,functions as F
    from rfm import claim_run,configure,match_source_snapshot,snapshot_files,validate_clean
    if not all(path.startswith('hdfs://namenode:8020/bigdata/smoke/') for path in (uri,claim_uri,replacement_uri)):
        raise ValueError('Audit fixture must remain in the smoke namespace')
    spark=SparkSession.builder.appName('P4SyntheticSourceAndClaimAudit').getOrCreate()
    configure(spark)
    try:
        original=spark.read.parquet(uri)
        before=snapshot_files(spark,uri)
        changed=original.withColumn('CustomerID',F.when(F.col('CustomerID')=='001','002').when(F.col('CustomerID')=='002','001').otherwise(F.col('CustomerID')))
        assert validate_clean(original)==validate_clean(changed)
        changed.write.mode('errorifexists').parquet(replacement_uri)
        replaced=snapshot_files(spark,replacement_uri)
        expected=[{key:item[key] for key in ('path','bytes','blocks')} for item in before['files']]
        rejected=False
        try:
            match_source_snapshot(replaced,expected)
        except ValueError:
            rejected=True
        assert rejected
        barrier=Barrier(2)
        def attempt(index):
            barrier.wait()
            try:
                claim_run(spark,claim_uri,'claimant-'+str(index))
                return 'claimed'
            except FileExistsError:
                return 'rejected'
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes=list(pool.map(attempt,[0,1]))
        assert outcomes.count('claimed')==1 and outcomes.count('rejected')==1
        print('P4_AUDIT_JSON:',json.dumps(dict(status='passed',replacement_preserves_source_summary=True,
              replacement_rejected=True,concurrent_claimed=outcomes.count('claimed'),concurrent_rejected=outcomes.count('rejected'),
              source_snapshot=before,replacement_snapshot=replaced,claim_uri=claim_uri),sort_keys=True),flush=True)
    finally:
        spark.stop()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prepare-uri')
    parser.add_argument('--source-run-id')
    parser.add_argument('--verify-report',type=Path)
    parser.add_argument('--verify-csv',type=Path)
    parser.add_argument('--audit-source-uri')
    parser.add_argument('--claim-uri')
    parser.add_argument('--replacement-uri')
    args=parser.parse_args()
    if args.prepare_uri and args.source_run_id:
        prepare(args.prepare_uri,args.source_run_id)
    elif args.verify_report and args.verify_csv:
        verify(args.verify_report,args.verify_csv)
    elif args.audit_source_uri and args.claim_uri and args.replacement_uri:
        audit(args.audit_source_uri,args.claim_uri,args.replacement_uri)
    else:
        parser.error('Select prepare or verify arguments')
