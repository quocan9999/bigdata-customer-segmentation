"""Post-review standalone audit: read accepted source/models, never fit a model."""
import argparse
import math
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from rfm import configure,snapshot_files,match_source_snapshot
from clustering import (ACCEPTED_P4_RUN,ACCEPTED_P4_MANIFEST_SHA,load_p4_provenance,csv_rfm,
                        validate_input,require_same_rfm,read_json,read_optional_advanced,
                        advanced_or_unavailable,optional_seed_result,validate_predictions,
                        RFM_COLUMNS,silhouette,json_text)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--source-metadata-dir',required=True);p.add_argument('--run-id',required=True);p.add_argument('--raw-sha',required=True)
    a=p.parse_args()
    spark=SparkSession.builder.appName('P5PostReviewReadOnlyAudit').getOrCreate();configure(spark);spark.sparkContext.setLogLevel('WARN')
    source=None;existing=None;replay=None
    try:
        provenance=load_p4_provenance(a.source_metadata_dir,ACCEPTED_P4_RUN,a.raw_sha,ACCEPTED_P4_MANIFEST_SHA)
        core=read_json(spark,'hdfs://namenode:8020/bigdata/results/metrics/'+a.run_id+'/core/report')
        report=read_json(spark,'hdfs://namenode:8020/bigdata/results/metrics/'+a.run_id+'/final/report')
        before=snapshot_files(spark,provenance['input_uri']);match_source_snapshot(before,provenance['accepted_parts'])
        if before!=core['source_snapshot_before']:raise ValueError('Source hash changed since measured run')
        source=spark.read.parquet(provenance['input_uri']).cache();validate_input(source,provenance)
        require_same_rfm(source,csv_rfm(spark,provenance['rfm_csv']))
        model=PipelineModel.load(report['selected_pipeline_uri'])
        all_columns=model.transform(source)
        replay=all_columns.select(*RFM_COLUMNS,'Cluster').cache();replay.count()
        existing=spark.read.parquet(report['prediction_uri']).cache();existing.count()
        allowed=[int(k) for k in report['selected_metrics']['cluster_sizes']]
        validation=validate_predictions(source,replay,allowed)
        if replay.exceptAll(existing).limit(1).count() or existing.exceptAll(replay).limit(1).count():raise ValueError('Saved prediction differs')
        score,reason=silhouette(all_columns)
        if reason or not math.isclose(score,report['selected_metrics']['silhouette_native'],abs_tol=1e-10):raise ValueError('Measured silhouette differs after reload')
        # Deliberately interrupted synthetic output: empty directory, no _SUCCESS.
        partial='hdfs://namenode:8020/bigdata/smoke/'+a.run_id+'-review-interrupted/report'
        path=spark._jvm.org.apache.hadoop.fs.Path(partial);fs=path.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(path):raise ValueError('Fresh interrupted-write fixture required')
        fs.mkdirs(path)
        unavailable,error=read_optional_advanced(spark,partial)
        unavailable=advanced_or_unavailable(core,unavailable,error)
        if unavailable['source_unchanged'] is not None or unavailable['source_snapshot_after'] is not None:raise ValueError('Unobserved source claim')
        def failed_seed_read():raise OSError('synthetic injected optional seed read failure')
        optional=optional_seed_result(dict(status='ok',seed=123,model_id='synthetic_failure_test'),replay,failed_seed_read)
        if optional['ari_vs_default'] is not None or not optional['failure_reason']:raise ValueError('Optional failure lost')
        after=snapshot_files(spark,provenance['input_uri'])
        if before!=after:raise ValueError('Source changed during audit')
        print('P5_GUARD_AUDIT_JSON='+json_text(dict(status='passed',application_id=spark.sparkContext.applicationId,
              model_fits=0,source_unchanged=True,full_csv_equal=True,predictions_multiset_equal=True,
              recomputed_silhouette=score,prediction_validation=validation,
              interrupted_advanced=unavailable,optional_seed_failure=optional)))
    finally:
        for frame in (source,existing,replay):
            if frame is not None:frame.unpersist()
        spark.stop()

if __name__=='__main__':main()
