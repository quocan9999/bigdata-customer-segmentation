"""P6 provenance, distributed profiles and immutable HDFS export primitives.

No estimator, fitting, relabelling or raw/clean collect occurs here.
"""
import csv
from datetime import date
from decimal import Decimal, localcontext
import hashlib
import json
import math
from pathlib import Path
import re
from urllib.parse import urlsplit

from rfm import claim_run, configure, snapshot_files, match_source_snapshot, parse_fsck_parts
from clustering import RFM_COLUMNS, validate_input, validate_predictions, json_text

ACCEPTED_RUN='p5-20261208T073837'
ACCEPTED_MODEL='kmeans-log_standard-k4-s42'
ACCEPTED_P5_COMMIT='6b8a91b2a6f28ec27708ace780d82dc460824cfd'
ACCEPTED_SHA='8611a047d7a36330d2b2222fef03fb64057c74968193067695ac07bd38c92ef0'
ACCEPTED_CSV_SHA='c7161294f63c57b107215fbe5dac27e573a9db4863436fae5a68b463bbcf90b2'
P2_MANIFEST_SHA='a0d9ec260670a8dc7fa896ee50c3779d849caff573517ba358f27568f6f79fad'
PREDICTION_COLUMNS=RFM_COLUMNS+['Cluster']
PREDICTION_DDL='CustomerID string, Recency int, Frequency long, Monetary decimal(38,6), LastPurchaseDate date, AnalysisDate date, Cluster int'
PROFILE_COLUMNS=['Cluster','CustomerCount','CustomerShare','MonetaryTotal','MonetaryShare','RecencyMean','RecencyMedian','FrequencyMean','FrequencyMedian','MonetaryMean','MonetaryMedian']
STRATEGY_COLUMNS=['Cluster','SegmentName','Evidence','Strategy','SuggestedKPI','Limitation']
SOURCE_FILES={
    'P5':['validation.json','bundle_validation.json','post_review_audit.json','model_selection.json','model_metrics.csv','cluster_profiles.json','stability.json','customer_segments.csv','logs/27-predictions-fsck.stdout.txt','source_p4_metadata/manifest.json'],
    'P4':['validation.json','rfm_summary.csv','rfm.csv','source_p3_metadata/manifest.json'],
    'P3':['data_quality.json','validation.json','source_provenance.json'],
    'P2':['p2_manifest.json','exploration.json','conversion_metadata.json','verified-upload/upload/upload_manifest.json']}

def sha(data):return hashlib.sha256(data).hexdigest()

def require(condition,message):
    if not condition:raise ValueError(message)

def checked_file(folder,name,entries):
    p=Path(folder)/name
    require(p.is_file() and name in entries,'Missing source file: '+name)
    b=p.read_bytes();e=entries[name]
    require(len(b)==e['bytes'] and sha(b)==e['sha256'],'Source checksum mismatch: '+name)
    return b

def load_sources(root):
    """Trust starts at user-approved P5 digest, never at a self-declared run ID."""
    root=Path(root);records={};documents={};folders={}
    run=ACCEPTED_RUN;pin=ACCEPTED_SHA
    for phase in ['P5','P4','P3','P2']:
        folder=root/run;name='bundle-manifest.json' if phase=='P2' else 'manifest.json'
        p=folder/name
        require(p.is_file(),'Missing source manifest '+phase)
        b=p.read_bytes();require(sha(b)==pin,'Unapproved source manifest '+phase)
        m=json.loads(b);require(m['phase']==phase and m['run_id']==run,'Source run/phase identity mismatch')
        require(phase=='P2' or m['status']=='complete','Source is not complete')
        entries={e['path']:e for e in m['files']} if phase=='P2' else m['files']
        docs={n:checked_file(folder,n,entries) for n in SOURCE_FILES[phase]}
        records[phase]=dict(run_id=run,manifest_sha256=pin,manifest_file=name,files={n:dict(bytes=len(v),sha256=sha(v)) for n,v in docs.items()})
        documents[phase]={n:json.loads(v) for n,v in docs.items() if n.endswith('.json')}
        folders[phase]=str(folder)
        if phase=='P5':
            run=m['source_run_id'];pin=entries['source_p4_metadata/manifest.json']['sha256']
        elif phase=='P4':
            run=m['source_run_id'];pin=entries['source_p3_metadata/manifest.json']['sha256']
        elif phase=='P3':run=m['source_run_id'];pin=P2_MANIFEST_SHA
    p5=documents['P5'];q=p5['validation.json'];v=q['prediction_validation'];p4=documents['P4']['validation.json'];p3=documents['P3']['data_quality.json'];p2=documents['P2'];a=p5['post_review_audit.json'];b=p5['bundle_validation.json']
    require(q['run_id']==ACCEPTED_RUN and q['status']=='complete' and q['selected_model_id']==ACCEPTED_MODEL,'Wrong model/run')
    require(q['selected_metrics']['requested_k']==q['selected_metrics']['actual_k']==4 and q['selected_metrics']['seed']==42,'Wrong K/seed')
    require(p5['model_selection.json']['selected_model_id']==ACCEPTED_MODEL,'Wrong selection')
    require(all(q[k] is True for k in ['combined_pipeline_reload_passed','model_reload_passed','preprocessing_reload_passed','prediction_readback_multiset_equal','source_unchanged','stability_passed']),'P5 gate failed')
    require(v['passed'] is True and v['violation_count']==0 and b['status']==a['status']=='passed' and a['model_fits']==0 and a['full_csv_equal'] is True and a['predictions_multiset_equal'] is True,'P5 validation/audit failed')
    require(records['P5']['files']['customer_segments.csv']['sha256']==ACCEPTED_CSV_SHA==b['prediction_csv_sha256'],'Wrong approved prediction CSV')
    raw=q['source']['raw_source_sha256'];quality=documents['P3']['validation.json'];prov=documents['P3']['source_provenance.json'];up=p2['verified-upload/upload/upload_manifest.json'];pm=p2['p2_manifest.json'];ex=p2['exploration.json']
    require(q['source']['source_run_id']==records['P4']['run_id'] and p4['source']['source_run_id']==records['P3']['run_id'] and p3['source_run_id']==prov['run_id']==records['P2']['run_id'],'Broken run lineage')
    require(raw==p4['source']['raw_source_sha256']==p3['source_sha256']==prov['source_sha256']==pm['csv_sha256']==ex['source_csv_sha256']==up['source_sha256']==up['hdfs_readback_sha256'],'Broken raw hash lineage')
    require(quality['status']=='passed' and p3['row_reconciliation_passed'] is True and p4['passed'] is True and p4['violation_count']==0 and pm['status']=='complete' and up['status']=='verified' and ex['status']=='complete','Upstream gate failed')
    require(all(d.get('dataset_kind')=='research_candidate' and d.get('instructor_approval')=='pending' for d in [q['source'],p4,p3,ex]),'Fixture or unexpected dataset approval')
    require(v['rfm_count']==p4['rfm_count']==p3['distinct_customers'] and Decimal(v['total_monetary'])==Decimal(p4['total_monetary'])==Decimal(p3['clean_total_amount']) and v['total_frequency']==p4['total_frequency']==p3['distinct_customer_invoice_pairs'],'Broken count/money lineage')
    require(p3['raw_count']==ex['raw_count']==pm['row_count']==prov['expected_rows'],'Broken raw count lineage')
    uri='hdfs://namenode:8020/bigdata/results/customer_segments/'+ACCEPTED_RUN
    require(q['prediction_uri'].rstrip('/')==uri,'Wrong HDFS prediction source')
    parts=parse_fsck_parts((Path(folders['P5'])/'logs/27-predictions-fsck.stdout.txt').read_text(encoding='utf-8'),urlsplit(uri).path)
    return dict(sources=records,folders=folders,input_uri=uri,accepted_parts=parts,expected=v,
                raw_source_sha256=raw,analysis_date=p4['analysis_date'],source_period=q['source']['source_period'],
                currency='GBP',dataset_kind='research_candidate',instructor_approval='pending',
                selected_model_id=ACCEPTED_MODEL,requested_k=4,actual_k=4,seed=42,feature_variant='log_standard',
                versions=json.loads((Path(folders['P5'])/'manifest.json').read_text())['versions'],
                resource_config=q['resource_config'],p5_profiles=q['profiles'])

def validate_mapping(config,clusters,run,model):
    require(config['source_run_id']==run==ACCEPTED_RUN and config['selected_model_id']==model==ACCEPTED_MODEL and config['source_manifest_sha256']==ACCEPTED_SHA,'Strategy mapping belongs to another run/model')
    rows=config['segments'];ids=[r['Cluster'] for r in rows]
    require(len(ids)==len(set(ids)) and set(ids)==set(clusters),'Mapping missing/duplicate/unexpected cluster')
    require(all(all(isinstance(r[k],str) and r[k].strip() for k in ['SegmentName','Strategy','SuggestedKPI','Limitation']) for r in rows),'Empty strategy')
    require(len({r['SegmentName'] for r in rows})==len(rows),'Repeated segment name')
    return rows

def csv_predictions(spark,path):
    rows=[]
    with Path(path).open(encoding='utf-8',newline='') as f:
        r=csv.DictReader(f);require(r.fieldnames==PREDICTION_COLUMNS,'Prediction CSV schema mismatch')
        for v in r:
            require(len(rows)<10000 and None not in v,'Unbounded or malformed prediction CSV')
            m=Decimal(v['Monetary']);require(m.is_finite() and m==m.quantize(Decimal('.000001')),'Invalid money')
            rows.append((v['CustomerID'],int(v['Recency']),int(v['Frequency']),m,date.fromisoformat(v['LastPurchaseDate']),date.fromisoformat(v['AnalysisDate']),int(v['Cluster'])))
    return spark.createDataFrame(rows,PREDICTION_DDL)

def same_frame(a,b):
    require([(f.name,f.dataType.simpleString()) for f in a.schema]==[(f.name,f.dataType.simpleString()) for f in b.schema],'Readback schema mismatch')
    if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():raise ValueError('Full multiset/readback mismatch')
    return True

def build_profiles(df):
    from pyspark.sql import functions as F
    total=df.agg(F.count('*').alias('n'),F.sum('Monetary').alias('m')).first()
    require(total.n>0 and total.m is not None and total.m>0,'Empty/invalid prediction total')
    agg=[F.count('*').alias('CustomerCount'),F.sum('Monetary').cast('decimal(38,6)').alias('MonetaryTotal')]
    for n in ['Recency','Frequency','Monetary']:
        agg += [F.avg(F.col(n).cast('double')).alias(n+'Mean'),F.percentile_approx(F.col(n).cast('double'),.5,10000).alias(n+'Median')]
    p=df.groupBy('Cluster').agg(*agg)
    return p.withColumn('CustomerShare',F.col('CustomerCount')/F.lit(total.n)).withColumn('MonetaryShare',F.col('MonetaryTotal').cast('double')/F.lit(float(total.m))).select(*PROFILE_COLUMNS).orderBy('Cluster')

def validate_profiles(df,profiles,expected=None,p5_profiles=None):
    require(profiles.columns==PROFILE_COLUMNS,'Profile schema mismatch')
    summary=validate_input(df.select(*RFM_COLUMNS),expected)
    require(df.schema['Cluster'].dataType.simpleString()=='int','Cluster must be int')
    from pyspark.sql import functions as F
    require(not df.where(F.col('Cluster').isNull()|(F.col('Cluster')<0)).limit(1).count(),'Invalid Cluster')
    rows=profiles.take(101);require(0<len(rows)<=100,'Too many profiles')
    sizes={str(r.Cluster):r.CustomerCount for r in rows}
    require(len(sizes)==len(rows) and sum(sizes.values())==summary['rfm_count'],'Profile counts mismatch')
    if expected:require(sizes==expected['cluster_sizes'],'Cluster sizes changed')
    with localcontext() as ctx:
        ctx.prec=50;money=sum((r.MonetaryTotal for r in rows),Decimal(0))
    require(money==Decimal(summary['total_monetary']),'Profile decimal reconciliation mismatch')
    cs=sum(r.CustomerShare for r in rows);ms=sum(r.MonetaryShare for r in rows)
    require(math.isclose(cs,1,abs_tol=1e-12) and math.isclose(ms,1,abs_tol=1e-12),'Profile shares mismatch')
    for r in rows:
        require(r.CustomerCount>0 and 0<r.CustomerShare<=1 and 0<r.MonetaryShare<=1,'Invalid cluster/share')
        require(math.isclose(r.CustomerShare,r.CustomerCount/summary['rfm_count'],rel_tol=1e-12) and math.isclose(r.MonetaryShare,float(r.MonetaryTotal)/float(money),rel_tol=1e-12),'Per-cluster share mismatch')
    same_frame(profiles,build_profiles(df))
    differences=[]
    if p5_profiles:
        prev={r['Cluster']:r for r in p5_profiles}
        require(set(prev)=={r.Cluster for r in rows},'P5 profile IDs mismatch')
        for r in rows:
            old=prev[r.Cluster]
            for n in ['CustomerCount','MonetaryTotal']:require(Decimal(str(r[n]))==Decimal(str(old[n])),'P5 exact profile mismatch '+n)
            for n in ['Recency','Frequency','Monetary']:
                require(math.isclose(r[n+'Mean'],old[n+'Mean'],rel_tol=1e-10,abs_tol=1e-8),'P5 mean mismatch')
                # Quantile is approximate: verify old and new medians against the
                # actual cluster's empirical rank interval, not an arbitrary GBP tolerance.
                group=df.where(F.col('Cluster')==r.Cluster)
                for value in [r[n+'Median'],old[n+'Median']]:
                    less=group.where(F.col(n).cast('double')<value).count();le=group.where(F.col(n).cast('double')<=value).count()
                    tolerance=max(1,math.ceil(r.CustomerCount/10000))
                    require(less<=r.CustomerCount*.5+tolerance and le>=r.CustomerCount*.5-tolerance,'Median outside documented rank tolerance')
                differences.append(dict(Cluster=r.Cluster,feature=n,old=old[n+'Median'],new=r[n+'Median']))
    return dict(summary,cluster_sizes=sizes,actual_k=len(rows),customer_share_sum=cs,monetary_share_sum=ms,p5_profile_comparison=True if p5_profiles else None,median_comparisons=differences)

def strategies(spark,profiles,config):
    rows=profiles.collect();mapping=validate_mapping(config,[r.Cluster for r in rows],ACCEPTED_RUN,ACCEPTED_MODEL)
    by={r['Cluster']:r for r in mapping};out=[]
    # Check interpretation against observed ordering before binding the names.
    d={r.Cluster:r for r in rows}
    require(d[1].RecencyMedian==min(r.RecencyMedian for r in rows) and d[1].FrequencyMedian==max(r.FrequencyMedian for r in rows) and d[1].MonetaryMedian==max(r.MonetaryMedian for r in rows),'VIP hypothesis contradicted')
    require(d[3].RecencyMedian==max(r.RecencyMedian for r in rows) and d[3].FrequencyMedian==min(r.FrequencyMedian for r in rows),'Inactive hypothesis contradicted')
    require(d[1].FrequencyMedian>d[0].FrequencyMedian>d[2].FrequencyMedian>=d[3].FrequencyMedian and d[1].RecencyMedian<d[2].RecencyMedian<d[0].RecencyMedian<d[3].RecencyMedian,'Relative profile hypothesis contradicted')
    for r in rows:
        c=by[r.Cluster];e='{} customers ({:.4%}); median R={} days, F={} distinct invoices, M={} GBP; valid purchase value={} GBP ({:.4%}); source={}, model={}'.format(r.CustomerCount,r.CustomerShare,r.RecencyMedian,r.FrequencyMedian,r.MonetaryMedian,r.MonetaryTotal,r.MonetaryShare,ACCEPTED_RUN,ACCEPTED_MODEL)
        out.append((r.Cluster,c['SegmentName'],e,c['Strategy'],c['SuggestedKPI'],c['Limitation']))
    return spark.createDataFrame(out,'Cluster int, SegmentName string, Evidence string, Strategy string, SuggestedKPI string, Limitation string').orderBy('Cluster')

def write_bytes(spark,uri,data):
    p=spark._jvm.org.apache.hadoop.fs.Path(uri);fs=p.getFileSystem(spark._jsc.hadoopConfiguration());s=fs.create(p,False)
    try:s.write(bytearray(data))
    finally:s.close()

def read_bytes(spark,uri,limit=10000000):
    p=spark._jvm.org.apache.hadoop.fs.Path(uri);fs=p.getFileSystem(spark._jsc.hadoopConfiguration());n=fs.getFileStatus(p).getLen()
    require(n<=limit,'Export exceeds bounded byte limit')
    # binaryFiles executes byte read on executors; at most one bounded file.
    result=spark.sparkContext.binaryFiles(uri).take(2)
    require(len(result)==1,'Expected one export file')
    b=result[0][1];return b.read() if hasattr(b,'read') else b

def write_csv(spark,df,uri):
    temp=uri+'.parts'
    df.coalesce(1).write.mode('errorifexists').option('header',True).option('quote','"').option('escape','"').csv(temp)
    p=spark._jvm.org.apache.hadoop.fs.Path(temp);fs=p.getFileSystem(spark._jsc.hadoopConfiguration())
    parts=[s.getPath().toString() for s in fs.listStatus(p) if s.getPath().getName().startswith('part-')]
    require(len(parts)==1,'Expected one bounded CSV part')
    write_bytes(spark,uri,read_bytes(spark,parts[0]))

def args(stage):
    import argparse
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True);p.add_argument('--source-root',required=True);p.add_argument('--mapping',required=True)
    a=p.parse_args();require(re.fullmatch(r'p6-[A-Za-z0-9-]+',a.run_id) is not None,'Invalid P6 run ID')
    a.metrics='hdfs://namenode:8020/bigdata/results/metrics/'+a.run_id
    a.profiles='hdfs://namenode:8020/bigdata/results/segment_profiles/'+a.run_id
    a.strategies='hdfs://namenode:8020/bigdata/results/segment_strategies/'+a.run_id
    a.bundle='hdfs://namenode:8020/bigdata/results/exports/'+a.run_id+'/bundle'
    return a
