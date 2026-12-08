"""Read-only post-review audit of a P8 run. No model fitting or output replacement."""
import argparse
import hashlib
import json
from pathlib import Path
import re
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
import cleaning as C
import clustering as M
import rfm as R
import segments as S
from reproduction import authenticate_report, tree_snapshot


def main():
    p=argparse.ArgumentParser();p.add_argument('--config',type=Path,required=True);a=p.parse_args()
    config=json.loads(a.config.read_text(encoding='utf-8'));run=config['run_id']
    if re.fullmatch(r'p8-[A-Za-z0-9][A-Za-z0-9._-]{0,78}',run) is None:raise ValueError('Unsafe audit run')
    base='hdfs://namenode:8020/bigdata/reproduction/'+run
    spark=SparkSession.builder.appName('P8ReadOnlyPostReviewAudit').getOrCreate();R.configure(spark)
    spark.sparkContext.setLogLevel('WARN')
    frames=[]
    try:
        if not spark.sparkContext.master.startswith('spark://'):raise ValueError('Standalone required')
        reports={};snapshots={};trees={}
        for stage in ['explore','clean','rfm','train','select','profile']:
            payload=S.read_bytes(spark,base+'/reports/'+stage+'.json')
            report=authenticate_report(payload,config['expected_reports'][stage],run,stage,config['raw_source_sha256'])
            reports[stage]=report
            for name,s in report.get('snapshots',{}).items():
                if s['uri'] in snapshots and snapshots[s['uri']]!=s:raise ValueError('Stage snapshot disagreement')
                snapshots[s['uri']]=s
            for name,s in report.get('artifact_trees',{}).items():
                if s['uri'] in trees and trees[s['uri']]!=s:raise ValueError('Stage model tree disagreement')
                trees[s['uri']]=s
        for uri,snapshot in snapshots.items():
            if R.snapshot_files(spark,uri)!=snapshot:raise ValueError('Live snapshot changed: '+uri)
        for uri,snapshot in trees.items():
            if tree_snapshot(spark,uri)!=snapshot:raise ValueError('Live model artifacts changed: '+uri)
        raw=spark.sparkContext.binaryFiles(base+'/raw/online_retail.csv').map(C.inspect_csv).take(2)
        if len(raw)!=1 or raw[0]['sha256']!=config['raw_source_sha256'] or raw[0]['rows']!=config['raw_rows']:raise ValueError('Raw source changed')
        rfm=spark.read.parquet(base+'/rfm').cache();frames.append(rfm)
        pred=spark.read.parquet(base+'/prediction').cache();frames.append(pred)
        choice=reports['select']['result']['selected_metrics']
        check=M.validate_predictions(rfm,pred,[int(k) for k in choice['cluster_sizes']])
        replay=PipelineModel.load(base+'/selected/pipeline').transform(rfm).select(*M.RFM_COLUMNS,'Cluster')
        exported=(spark.read.schema(S.PREDICTION_DDL).option('header',True).option('enforceSchema',False)
                  .option('mode','FAILFAST').csv(base+'/exports/customer_segments.csv'))
        for other in [replay,exported]:
            if pred.exceptAll(other).limit(1).count() or other.exceptAll(pred).limit(1).count():raise ValueError('Reload/CSV prediction differs')
        result=dict(status='passed',run_id=run,application_id=spark.sparkContext.applicationId,model_fits=0,
            stage_reports_authenticated=list(reports),snapshots_checked=len(snapshots),model_trees_checked=len(trees),
            source_unchanged=True,prediction_csv_equal=True,pipeline_reload_equal=True,prediction_validation=check,violation_count=0)
        print('P8_AUDIT_JSON='+json.dumps(result,ensure_ascii=False,sort_keys=True),flush=True)
    finally:
        for frame in frames:frame.unpersist()
        spark.stop()


if __name__=='__main__':main()
