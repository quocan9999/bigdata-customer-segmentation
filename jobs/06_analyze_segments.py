"""Analyze the approved prediction on HDFS without fitting any model."""
from datetime import datetime,timezone
import json
from pathlib import Path
from pyspark.sql import SparkSession
import segments as S

def main():
    a=S.args('analyze');p=S.load_sources(a.source_root)
    config=json.loads(Path(a.mapping).read_text(encoding='utf-8'))
    S.validate_mapping(config,[int(k) for k in p['expected']['cluster_sizes']],S.ACCEPTED_RUN,S.ACCEPTED_MODEL)
    spark=SparkSession.builder.appName('P6AnalyzeSegments').getOrCreate();S.configure(spark)
    df=None
    try:
        S.require(spark.sparkContext.master=='spark://spark-master:7077','Research integration requires standalone master')
        S.claim_run(spark,a.metrics+'/_ANALYZE_CLAIM',a.run_id)
        before=S.snapshot_files(spark,p['input_uri']);S.match_source_snapshot(before,p['accepted_parts'])
        df=spark.read.parquet(p['input_uri']).cache()
        reference=S.csv_predictions(spark,Path(p['folders']['P5'])/'customer_segments.csv')
        S.same_frame(df,reference)
        validation=S.validate_predictions(reference.select(*S.RFM_COLUMNS),df,[int(k) for k in p['expected']['cluster_sizes']])
        profiles=S.build_profiles(df)
        quality=S.validate_profiles(df,profiles,p['expected'],p['p5_profiles'])
        strategy=S.strategies(spark,profiles,config)
        profiles.write.mode('errorifexists').parquet(a.profiles)
        strategy.write.mode('errorifexists').parquet(a.strategies)
        profile_readback=S.same_frame(profiles,spark.read.parquet(a.profiles))
        strategy_readback=S.same_frame(strategy,spark.read.parquet(a.strategies))
        after=S.snapshot_files(spark,p['input_uri']);S.require(before==after,'P5 source changed')
        report=dict(schema_version='p6-analysis-v1',phase='P6',status='complete',run_id=a.run_id,
            application_id=spark.sparkContext.applicationId,observed_at=datetime.now(timezone.utc).isoformat(),
            master=spark.sparkContext.master,spark_version=spark.version,model_fits=0,
            source=p,source_snapshot_before=before,source_snapshot_after=after,source_unchanged=True,
            prediction_csv_multiset_equal=True,prediction_validation=validation,profile_validation=quality,
            profile_uri=a.profiles,strategy_uri=a.strategies,profile_readback=profile_readback,strategy_readback=strategy_readback,
            profile_schema=profiles.schema.jsonValue(),strategy_schema=strategy.schema.jsonValue(),
            profiles=[r.asDict() for r in profiles.collect()],strategies=[r.asDict() for r in strategy.collect()],
            median_method='Spark percentile_approx accuracy=10000; empirical median rank tolerance max(1,ceil(n/10000)); means double; MonetaryTotal exact decimal(38,6)',
            mapping_sha256=S.sha(Path(a.mapping).read_bytes()),resource_config=p['resource_config'])
        S.write_bytes(spark,a.metrics+'/analysis.json',S.json_text(report).encode('utf-8'))
        S.write_bytes(spark,a.metrics+'/_ANALYZE_SUCCESS',b'')
        print('P6_ANALYSIS_JSON='+S.json_text(report))
    finally:
        if df is not None:df.unpersist()
        spark.stop()

if __name__=='__main__':main()
