"""P4 standalone/HDFS RFM from the accepted clean snapshot, no model fitting."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from cleaning import assert_new_outputs
from rfm import build_rfm, claim_run, configure, load_p3_provenance, match_source_snapshot, snapshot_files, summarize, validate_rfm, write_and_verify


def arguments():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('run-id','source-run-id','input-uri'):
        parser.add_argument('--'+name,required=True)
    parser.add_argument('--source-metadata-dir',type=Path)
    parser.add_argument('--raw-source-sha256',help='Accepted upstream raw SHA-256, independently obtained from P2 evidence')
    parser.add_argument('--fixture-provenance',type=Path)
    parser.add_argument('--dataset-kind',choices=('research_candidate','synthetic_fixture'),default='research_candidate')
    parser.add_argument('--max-export-rows',type=int,default=10000)
    args=parser.parse_args()
    for value in (args.run_id,args.source_run_id):
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,95}',value):
            parser.error('Unsafe run identifier')
    if args.max_export_rows<1 or args.max_export_rows>10000:
        parser.error('CSV export limit must be between 1 and 10000')
    if args.dataset_kind=='research_candidate':
        if args.source_metadata_dir is None or args.fixture_provenance is not None:
            parser.error('Research requires P3 source-metadata-dir, not fixture provenance')
        if not args.raw_source_sha256 or not re.fullmatch(r'[0-9a-f]{64}',args.raw_source_sha256):
            parser.error('Research requires the accepted upstream raw SHA-256')
        source=load_p3_provenance(args.source_metadata_dir,args.source_run_id,args.raw_source_sha256)
    else:
        if args.fixture_provenance is None or args.source_metadata_dir is not None:
            parser.error('Synthetic fixture requires its separate expected provenance')
        source=json.loads(args.fixture_provenance.read_text(encoding='utf-8'))
        if source.get('status')!='synthetic_expected' or not source.get('clean_uri','').startswith('hdfs://namenode:8020/bigdata/smoke/'):
            parser.error('Fixture must be explicitly synthetic in the smoke namespace')
    if args.input_uri.rstrip('/')!=source['clean_uri'].rstrip('/') or args.source_run_id!=source['source_run_id']:
        parser.error('Requested input/source-run differs from verified provenance')
    return args,source


def write_json(spark,uri,value):
    payload=json.dumps(value,ensure_ascii=False,default=str,sort_keys=True)
    spark.createDataFrame([(payload,)],['value']).coalesce(1).write.mode('errorifexists').text(uri)


def main():
    args,source=arguments()
    spark=SparkSession.builder.appName('P4BuildRFM').getOrCreate()
    configure(spark)
    clean=features=None
    try:
        spark.sparkContext.setLogLevel('WARN')
        if not spark.sparkContext.master.startswith('spark://'):
            raise ValueError('P4 integration requires standalone Spark master')
        prefix='hdfs://namenode:8020'
        if args.dataset_kind=='research_candidate':
            feature_uri=prefix+'/bigdata/features/rfm/'+args.run_id
            metrics_uri=prefix+'/bigdata/results/metrics/'+args.run_id
            export_uri=prefix+'/bigdata/results/exports/'+args.run_id+'/rfm'
        else:
            prefix+='/bigdata/smoke/'+args.run_id
            feature_uri=prefix+'/features'
            metrics_uri=prefix+'/metrics'
            export_uri=prefix+'/exports/rfm'
        destinations=[feature_uri,metrics_uri+'/validation',metrics_uri+'/rfm_summary',metrics_uri+'/source_snapshot',export_uri]
        assert_new_outputs(spark,destinations)
        claim_uri=claim_run(spark,metrics_uri+'/_P4_RUN_CLAIM',args.run_id)
        before=snapshot_files(spark,args.input_uri)
        if args.dataset_kind=='research_candidate':
            match_source_snapshot(before,source['accepted_parts'])
        clean=spark.read.parquet(args.input_uri).persist(StorageLevel.MEMORY_AND_DISK)
        features=build_rfm(clean,source['expected']).persist(StorageLevel.MEMORY_AND_DISK)
        prewrite=validate_rfm(clean,features,source['expected'])
        readback=write_and_verify(clean,features,feature_uri,source['expected'])
        summary=summarize(features)
        summary_columns=['feature','count','min','p25','median','p75','max','mean','p95','p99','stddev','skewness','unit','iqr_lower','iqr_upper','iqr_outlier_customers']
        rows=[]
        for item in summary:
            rows.append(tuple(item[key] if key in ('count','iqr_outlier_customers') or item[key] is None else str(item[key]) for key in summary_columns))
        schema=', '.join(key+(' long' if key in ('count','iqr_outlier_customers') else ' string') for key in summary_columns)
        spark.createDataFrame(rows,schema).coalesce(1).write.mode('errorifexists').option('header',True).csv(metrics_uri+'/rfm_summary')
        exported=prewrite['rfm_count']<=args.max_export_rows
        if exported:
            features.orderBy('CustomerID').coalesce(1).write.mode('errorifexists').option('header',True).csv(export_uri)
        after=snapshot_files(spark,args.input_uri)
        if before!=after:
            raise ValueError('P3 clean snapshot changed while P4 ran; no complete result published')
        snapshot=dict(before=before,after=after,unchanged=True)
        write_json(spark,metrics_uri+'/source_snapshot',snapshot)
        result=dict(prewrite,run_id=args.run_id,status='complete',phase='P4',schema_version=1,
                    dataset_kind=args.dataset_kind,instructor_approval='pending',currency='GBP',
                    application_id=spark.sparkContext.applicationId,spark_version=spark.version,master=spark.sparkContext.master,
                    source=source,source_snapshot=snapshot,features_uri=feature_uri,metrics_uri=metrics_uri,
                    readback=readback,rfm_summary=summary,sample_rows_limit_5=[row.asDict() for row in features.orderBy('CustomerID').limit(5).collect()],
                    quantile_method='Spark approxQuantile; relative rank error <= 0.001; double statistics only',
                    units={'Recency':'days','Frequency':'distinct invoices per customer','Monetary':'GBP valid purchases, not net revenue'},
                    rfm_csv_exported=exported,rfm_csv_uri=export_uri if exported else None,export_row_limit=args.max_export_rows,
                    run_claim_uri=claim_uri,historical_source_identity_matched=args.dataset_kind=='research_candidate',
                    resource_config={key:spark.sparkContext.getConf().get(key,'unset') for key in ('spark.driver.memory','spark.executor.memory','spark.executor.cores','spark.cores.max')},
                    sql_config={key:spark.conf.get(key) for key in ('spark.sql.ansi.enabled','spark.sql.decimalOperations.allowPrecisionLoss','spark.sql.session.timeZone','spark.sql.shuffle.partitions')},
                    observed_at=datetime.now(timezone.utc).isoformat())
        # Complete validation is the last published record, after all outputs/readback/source checks.
        write_json(spark,metrics_uri+'/validation',result)
        print('RFM_RESULT_JSON:',json.dumps(result,ensure_ascii=False,default=str,sort_keys=True),flush=True)
        print('RFM_STATUS: PASS',flush=True)
    finally:
        if features is not None:
            features.unpersist()
        if clean is not None:
            clean.unpersist()
        spark.stop()


if __name__=='__main__':
    try:
        main()
    except Exception:
        print('RFM_STATUS: FAIL',file=sys.stderr,flush=True)
        raise
