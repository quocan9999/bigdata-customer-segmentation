"""P3 standalone Spark ETL: verified HDFS CSV -> exact-money clean Parquet."""
import argparse
from datetime import datetime, timezone
import json
import re
import sys
from urllib.parse import urlsplit

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from cleaning import (assert_new_outputs, clean_frames, configure, inspect_csv,
                      read_raw, write_and_verify)


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('input-uri', 'run-id', 'source-run-id', 'source-sha256'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--expected-rows', required=True, type=int)
    parser.add_argument('--expected-bytes', required=True, type=int)
    parser.add_argument('--dataset-kind', choices=('research_candidate', 'synthetic_fixture'), default='research_candidate')
    args = parser.parse_args()
    for value in (args.run_id, args.source_run_id):
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,95}', value):
            parser.error('unsafe run identifier')
    uri = urlsplit(args.input_uri)
    if (uri.scheme != 'hdfs' or uri.netloc != 'namenode:8020' or uri.query or uri.fragment or
            not re.fullmatch(r'/[A-Za-z0-9/._-]+\.csv', uri.path)):
        parser.error('input must be one explicit HDFS CSV file, without glob/query')
    if args.dataset_kind == 'research_candidate' and uri.path != '/bigdata/raw/online_retail/{}/online_retail.csv'.format(args.source_run_id):
        parser.error('research source URI must match the P2 source-run-id')
    if args.dataset_kind == 'synthetic_fixture' and not uri.path.startswith('/bigdata/smoke/'):
        parser.error('synthetic fixture must use the smoke namespace')
    if not re.fullmatch(r'[0-9a-fA-F]{64}', args.source_sha256) or min(args.expected_rows, args.expected_bytes) <= 0:
        parser.error('positive expected count/bytes and SHA-256 are required')
    return args


def main():
    args = arguments()
    spark = SparkSession.builder.appName('P3CleanOnlineRetail').getOrCreate()
    configure(spark)
    raw = annotated = None
    try:
        spark.sparkContext.setLogLevel('WARN')
        if not spark.sparkContext.master.startswith('spark://'):
            raise ValueError('P3 integration requires the standalone Spark master')
        prefix = 'hdfs://namenode:8020'
        if args.dataset_kind == 'research_candidate':
            clean_uri = prefix + '/bigdata/clean/transactions/' + args.run_id
            metrics_uri = prefix + '/bigdata/results/metrics/' + args.run_id
        else:
            clean_uri = prefix + '/bigdata/smoke/' + args.run_id + '/clean'
            metrics_uri = prefix + '/bigdata/smoke/' + args.run_id + '/metrics'
        quality_uri = metrics_uri + '/data_quality'
        reasons_uri = metrics_uri + '/rejected_by_reason'
        assert_new_outputs(spark, [clean_uri, quality_uri, reasons_uri])
        # Spark workers read HDFS bytes; only a bounded structural/hash summary reaches the driver.
        checks = spark.sparkContext.binaryFiles(args.input_uri).map(inspect_csv).take(2)
        if len(checks) != 1:
            raise ValueError('Expected exactly one input CSV file')
        check = checks[0]
        if (check['sha256'] != args.source_sha256.lower() or check['bytes'] != args.expected_bytes or
                check['rows'] != args.expected_rows):
            raise ValueError('Live HDFS source SHA-256/byte/count differs from P2 provenance: {}'.format(check))
        raw = read_raw(spark, args.input_uri).persist(StorageLevel.MEMORY_AND_DISK)
        annotated, clean, quality = clean_frames(raw)
        if quality['raw_count'] != check['rows']:
            raise ValueError('Spark CSV record count differs from strict CSV preflight')
        write_and_verify(clean, clean_uri, quality)
        quality.update(schema_version=1, phase='P3', run_id=args.run_id, source_run_id=args.source_run_id,
                       source_uri=args.input_uri, source_sha256=check['sha256'], source_preflight=check,
                       dataset_kind=args.dataset_kind, instructor_approval='pending',
                       application_id=spark.sparkContext.applicationId, master=spark.sparkContext.master,
                       spark_version=spark.version, clean_uri=clean_uri, data_quality_uri=quality_uri,
                       rejected_by_reason_uri=reasons_uri, session_timezone='UTC',
                       csv_policy='strict 8-field worker preflight; Spark FAILFAST, header validation, multiline, doubled quotes',
                       status='complete', observed_at=datetime.now(timezone.utc).isoformat(),
                       resource_config={key:spark.sparkContext.getConf().get(key, 'unset') for key in (
                           'spark.driver.memory','spark.executor.memory','spark.executor.cores','spark.cores.max')},
                       sql_config={key:spark.conf.get(key) for key in (
                           'spark.sql.ansi.enabled','spark.sql.decimalOperations.allowPrecisionLoss',
                           'spark.sql.shuffle.partitions','spark.sql.session.timeZone')})
        # Only the small seven-reason table is coalesced; clean Parquet keeps its distributed partitions.
        rows = [(name, count) for name, count in quality['rejected_count_by_reason'].items()]
        (spark.createDataFrame(rows, 'reason string, rejected_count long').coalesce(1).write
         .mode('errorifexists').option('header', True).csv(reasons_uri))
        payload = json.dumps(quality, ensure_ascii=False, sort_keys=True)
        spark.createDataFrame([(payload,)], ['value']).coalesce(1).write.mode('errorifexists').text(quality_uri)
        print('CLEANING_RESULT_JSON:', payload, flush=True)
        print('CLEANING_STATUS: PASS', flush=True)
    finally:
        if annotated is not None:
            annotated.unpersist()
        if raw is not None:
            raw.unpersist()
        spark.stop()


if __name__ == '__main__':
    try:
        main()
    except Exception:
        print('CLEANING_STATUS: FAIL', file=sys.stderr, flush=True)
        raise
