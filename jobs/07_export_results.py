"""HDFS-first dashboard bundle; complete is published only after offline gate."""
import csv
from datetime import datetime,timezone
import io
import json
from pathlib import Path
import tempfile
from pyspark.sql import SparkSession
import segments as S
from verify_dashboard_bundle import verify_bundle

def main():
    a=S.args('export');p=S.load_sources(a.source_root)
    spark=SparkSession.builder.appName('P6ExportDashboardBundle').getOrCreate();S.configure(spark)
    try:
        S.require(spark.sparkContext.master=='spark://spark-master:7077','Research integration requires standalone')
        S.claim_run(spark,a.metrics+'/_EXPORT_CLAIM',a.run_id)
        report=json.loads(S.read_bytes(spark,a.metrics+'/analysis.json'))
        S.require(report['run_id']==a.run_id and report['status']=='complete' and report['source']['sources']==p['sources'],'Wrong/incomplete analysis stage')
        S.require(report['mapping_sha256']==S.sha(Path(a.mapping).read_bytes()),'Mapping changed after analysis')
        before=S.snapshot_files(spark,p['input_uri']);S.require(before==report['source_snapshot_after'],'Input changed between stages')
        predictions=spark.read.parquet(p['input_uri']);S.same_frame(predictions,S.csv_predictions(spark,Path(p['folders']['P5'])/'customer_segments.csv'))
        profiles=spark.read.parquet(a.profiles);strategies=spark.read.parquet(a.strategies)
        # Readback is revalidated before export, independently of stage status.
        S.validate_profiles(predictions,profiles,p['expected'])
        S.same_frame(strategies,S.strategies(spark,profiles,json.loads(Path(a.mapping).read_text(encoding='utf-8'))))
        files={}
        def generated():return dict(source_run_id=a.run_id,upstream_manifest_sha256=S.ACCEPTED_SHA,operation='Spark HDFS readback/export; no model fitting')
        def register(name,provenance):
            data=S.read_bytes(spark,a.bundle+'/'+name);entry=dict(bytes=len(data),sha256=S.sha(data),provenance=provenance)
            if name.endswith('.csv'):entry['rows']=sum(1 for _ in csv.DictReader(io.StringIO(data.decode('utf-8'),newline='')))
            files[name]=entry
        # All new data tables are produced by Spark and stored in HDFS first.
        for name,df in [('customer_segments.csv',predictions.orderBy('CustomerID')),('segment_profiles.csv',profiles.orderBy('Cluster')),('segment_strategies.csv',strategies.orderBy('Cluster'))]:
            S.write_csv(spark,df,a.bundle+'/'+name);register(name,generated())
        inherited={'data_quality.json':('P3','data_quality.json'),'rfm_summary.csv':('P4','rfm_summary.csv'),'model_metrics.csv':('P5','model_metrics.csv'),'model_selection.json':('P5','model_selection.json'),'stability.json':('P5','stability.json'),'exploration.json':('P2','exploration.json')}
        for name,(phase,source) in inherited.items():
            data=(Path(p['folders'][phase])/source).read_bytes();S.write_bytes(spark,a.bundle+'/'+name,data)
            register(name,dict(source_run_id=p['sources'][phase]['run_id'],source_manifest_sha256=p['sources'][phase]['manifest_sha256'],source_file_sha256=S.sha(data),operation='byte-preserved'))
        for name,data in [('validation.json',S.json_text(report).encode('utf-8')),('mapping.json',Path(a.mapping).read_bytes())]:
            S.write_bytes(spark,a.bundle+'/'+name,data);register(name,generated())
        # Preserve authenticated historical manifests and only their required,
        # bounded metadata. P7 can check provenance with no original outputs tree.
        for phase,record in p['sources'].items():
            for source in [record['manifest_file']]+S.SOURCE_FILES[phase]:
                name='provenance/'+record['run_id']+'/'+source
                data=(Path(p['folders'][phase])/source).read_bytes()
                S.write_bytes(spark,a.bundle+'/'+name,data)
                register(name,dict(source_run_id=record['run_id'],source_manifest_sha256=record['manifest_sha256'],source_file_sha256=S.sha(data),operation='historical bytes preserved'))
        after=S.snapshot_files(spark,p['input_uri']);S.require(before==after,'P5 input changed during export')
        manifest=dict(schema_version='dashboard-bundle-v1',phase='P6',run_id=a.run_id,status='validating',
            recorded_at=datetime.now(timezone.utc).isoformat(),application_id=spark.sparkContext.applicationId,
            analysis_application_id=report['application_id'],sources=dict(p['sources'],P6=dict(run_id=a.run_id,analysis_sha256=files['validation.json']['sha256'])),
            source_sha256=p['raw_source_sha256'],files=files,bundle_uri=a.bundle,model_fits=0,
            p5_commit=S.ACCEPTED_P5_COMMIT,
            execution_checkout=Path(a.source_root,'execution_checkout.txt').read_text().strip())
        for key in ['raw_source_sha256','analysis_date','source_period','currency','selected_model_id','requested_k','actual_k','seed','feature_variant','versions','resource_config','dataset_kind','instructor_approval']:manifest[key]=p[key]
        S.write_bytes(spark,a.metrics+'/bundle_candidate.json',S.json_text(manifest).encode('utf-8'))
        with tempfile.TemporaryDirectory(prefix='p6-bundle-gate-') as temp:
            root=Path(temp)
            for name in files:
                dest=root/name;dest.parent.mkdir(parents=True,exist_ok=True);dest.write_bytes(S.read_bytes(spark,a.bundle+'/'+name))
            (root/'manifest.json').write_text(S.json_text(manifest),encoding='utf-8')
            gate=verify_bundle(root,allow_candidate=True)
        # No 'complete' marker or final manifest exists until the gate above passes.
        manifest['status']='complete';manifest['independent_gate']=gate
        S.write_bytes(spark,a.bundle+'/manifest.json',S.json_text(manifest).encode('utf-8'))
        S.write_bytes(spark,a.bundle+'/_SUCCESS',b'')
        result=dict(status='complete',run_id=a.run_id,application_id=spark.sparkContext.applicationId,
                    bundle_uri=a.bundle,manifest_sha256=S.sha(S.json_text(manifest).encode('utf-8')),
                    files=list(files)+['manifest.json'],validation=gate,source_unchanged=True,source_snapshot_after=after,model_fits=0)
        S.write_bytes(spark,a.metrics+'/export.json',S.json_text(result).encode('utf-8'))
        print('P6_EXPORT_JSON='+S.json_text(result))
    finally:spark.stop()

if __name__=='__main__':main()
