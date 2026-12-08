"""P5 Spark ML helpers. Exact RFM stays separate from double ML features."""
import csv
from datetime import date
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
import re
import time
from urllib.parse import urlsplit
from rfm import RFM_TYPES, schema_pairs, parse_fsck_parts

RFM_COLUMNS=[n for n,t in RFM_TYPES]
FEATURES=['Recency','Frequency','Monetary']
VARIANTS=('raw','standard','log_standard')
P4_FILES=('manifest.json','validation.json','rfm.csv','logs/32-rfm-fsck.stdout.txt')
# Accepted by the user after reviewing this exact immutable P4 archive.
# Pin identity independently of the candidate directory. No result counts here.
ACCEPTED_P4_RUN='p4-20261208T064604'
ACCEPTED_P4_MANIFEST_SHA='83b87fe4163bb80e0190355c6d64381981e51d222c9bc5b15e9b437796cfef62'
ACCEPTED_P4_ARCHIVE_SHA='0704983509dd31f5f51f2da7e7e4efe8a41d79ca31b76a229bbe9808f46939ab'

def json_text(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,default=str,allow_nan=False)

def load_p4_provenance(folder,expected_run,raw_sha,manifest_sha=None):
    """P4 FSCK anchors RFM parts; P4 source_snapshot is deliberately NOT read."""
    folder=Path(folder)
    try:
        b=(folder/'manifest.json').read_bytes()
        if expected_run!=ACCEPTED_P4_RUN or hashlib.sha256(b).hexdigest()!=ACCEPTED_P4_MANIFEST_SHA:
            raise ValueError('Source differs from independently pinned accepted P4 identity')
        if manifest_sha is not None and hashlib.sha256(b).hexdigest()!=manifest_sha:
            raise ValueError('Accepted P4 manifest SHA mismatch')
        m=json.loads(b.decode('utf-8'))
        for name in P4_FILES[1:]:
            b=(folder/name).read_bytes();f=m['files'][name]
            if len(b)!=f['bytes'] or hashlib.sha256(b).hexdigest()!=f['sha256']:
                raise ValueError('P4 metadata integrity mismatch: '+name)
        v=json.loads((folder/'validation.json').read_text(encoding='utf-8'))
        if m['phase']!='P4' or v['phase']!='P4' or m['status']!='complete' or v['status']!='complete':
            raise ValueError('P4 not complete')
        if m['run_id']!=expected_run or v['run_id']!=expected_run or m['raw_source_sha256']!=raw_sha or v['source']['raw_source_sha256']!=raw_sha:
            raise ValueError('P4 accepted run/raw identity mismatch')
        if not re.fullmatch('[0-9a-f]{64}',raw_sha):raise ValueError('Invalid raw SHA')
        for key in ('run_id','application_id','analysis_date','currency','rfm_count','total_frequency','total_monetary','features_uri','instructor_approval'):
            if m[key]!=v[key]:raise ValueError('P4 manifest/validation mismatch: '+key)
        if v['dataset_kind']!='research_candidate' or v['currency']!='GBP':raise ValueError('Invalid P4 dataset identity')
        if v['features_uri'].rstrip('/')!='hdfs://namenode:8020/bigdata/features/rfm/'+expected_run:
            raise ValueError('P4 URI/run mismatch')
        for report in (v,v['readback']):
            for key in ('passed','per_customer_equal','customer_id_sets_equal','unique_customer_ids'):
                if report[key] is not True:raise ValueError('P4 validation flag failed: '+key)
            if report['violation_count']!=0 or report['per_customer_mismatch_count']!=0:raise ValueError('P4 violations')
            if schema_pairs(report['schema'])!=RFM_TYPES:raise ValueError('P4 schema mismatch')
            for key in ('rfm_count','total_frequency','total_monetary','analysis_date'):
                if report[key]!=v[key]:raise ValueError('P4 readback differs: '+key)
        if v['readback']['multiset_equal'] is not True or v['source_snapshot']['unchanged'] is not True or v['historical_source_identity_matched'] is not True:
            raise ValueError('P4 source/readback validation failed')
        if v['rfm_count']<=1 or v['rfm_count']>10000:raise ValueError('P4 bounded customer export required')
        parts=parse_fsck_parts((folder/P4_FILES[-1]).read_text(encoding='utf-8'),urlsplit(v['features_uri']).path)
        return dict(source_run_id=expected_run,input_uri=v['features_uri'],application_id=v['application_id'],
                    raw_source_sha256=raw_sha,analysis_date=v['analysis_date'],currency=v['currency'],
                    rfm_count=v['rfm_count'],total_frequency=v['total_frequency'],total_monetary=v['total_monetary'],
                    accepted_parts=parts,rfm_csv=str(folder/'rfm.csv'),source_period=v['source_summary'],
                    metadata_sha256={name:hashlib.sha256((folder/name).read_bytes()).hexdigest() for name in P4_FILES},
                    dataset_kind=v['dataset_kind'],instructor_approval=v['instructor_approval'])
    except (KeyError,TypeError,OSError,json.JSONDecodeError) as exc:
        raise ValueError('Invalid/incomplete P4 provenance') from exc

def csv_rfm(spark,path,limit=10000):
    rows=[]
    with Path(path).open(encoding='utf-8',newline='') as stream:
        reader=csv.DictReader(stream)
        if reader.fieldnames!=RFM_COLUMNS:raise ValueError('P4 RFM CSV header mismatch')
        for row in reader:
            if len(rows)>=limit:raise ValueError('P4 CSV exceeds bounded customer export')
            amount=Decimal(row['Monetary'])
            if not amount.is_finite() or amount!=amount.quantize(Decimal('.000001')):raise ValueError('Invalid exact CSV money')
            rows.append((row['CustomerID'],int(row['Recency']),int(row['Frequency']),amount,
                         date.fromisoformat(row['LastPurchaseDate']),date.fromisoformat(row['AnalysisDate'])))
    return spark.createDataFrame(rows,'CustomerID string, Recency int, Frequency long, Monetary decimal(38,6), LastPurchaseDate date, AnalysisDate date')

def require_same_rfm(left,right):
    if left.select(*RFM_COLUMNS).exceptAll(right.select(*RFM_COLUMNS)).limit(1).count() or right.select(*RFM_COLUMNS).exceptAll(left.select(*RFM_COLUMNS)).limit(1).count():
        raise ValueError('RFM per-customer content/multiset mismatch')
    return True

def validate_input(df,expected=None):
    from pyspark.sql import functions as F
    if [(f.name,f.dataType.simpleString()) for f in df.schema]!=RFM_TYPES:raise ValueError('RFM input schema mismatch')
    invalid=(F.col('CustomerID').isNull()|~F.col('CustomerID').rlike(r'\A[0-9]+\z')|
             F.col('Recency').isNull()|(F.col('Recency')<1)|F.col('Frequency').isNull()|(F.col('Frequency')<1)|
             F.col('Monetary').isNull()|(F.col('Monetary')<=0)|F.col('AnalysisDate').isNull()|F.col('LastPurchaseDate').isNull()|
             ~F.col('Recency').eqNullSafe(F.datediff('AnalysisDate','LastPurchaseDate')))
    if df.where(invalid).limit(1).count():raise ValueError('RFM input invariant violation')
    s=df.agg(F.count('*').alias('rfm_count'),F.countDistinct('CustomerID').alias('distinct_customers'),
             F.sum(F.col('Frequency').cast('decimal(38,0)')).alias('total_frequency'),F.sum('Monetary').alias('total_monetary'),
             F.countDistinct('AnalysisDate').alias('analysis_date_count'),F.min('AnalysisDate').alias('analysis_date')).first().asDict()
    if s['rfm_count']<2 or s['rfm_count']!=s['distinct_customers'] or s['analysis_date_count']!=1 or s['total_monetary'] is None or s['total_frequency'] is None:
        raise ValueError('Empty/nonunique/overflow RFM input')
    s.update(total_frequency=int(s['total_frequency']),total_monetary=str(s['total_monetary']),analysis_date=str(s['analysis_date']))
    for key in ('rfm_count','total_frequency','total_monetary','analysis_date'):
        if expected and s[key]!=expected[key]:raise ValueError('P4 live summary mismatch: '+key)
    return dict(s,passed=True,violation_count=0)

def fit_preprocessor(df,variant):
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import SQLTransformer,VectorAssembler,StandardScaler
    if variant not in VARIANTS:raise ValueError('Unknown feature variant')
    expressions=[]
    for i,name in enumerate(FEATURES):
        expr='CAST(`'+name+'` AS DOUBLE)'
        if variant=='log_standard':expr='LOG1P('+expr+')'
        expressions.append(expr+' AS _ml_'+str(i))
    stages=[SQLTransformer(statement='SELECT *, '+', '.join(expressions)+' FROM __THIS__'),
            VectorAssembler(inputCols=['_ml_0','_ml_1','_ml_2'],outputCol='features' if variant=='raw' else '_assembled',handleInvalid='error')]
    if variant!='raw':stages.append(StandardScaler(inputCol='_assembled',outputCol='features',withMean=False,withStd=True))
    return Pipeline(stages=stages).fit(df)

def feature_array():
    # pyspark.ml.functions imports pandas/Arrow eagerly in 3.5.7. This tiny
    # scalar UDF keeps validation on Spark workers without those dependencies.
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType,DoubleType
    return F.udf(lambda v:None if v is None else [float(x) for x in v],ArrayType(DoubleType()))(F.col('features'))

def validate_vectors(df):
    from pyspark.sql import functions as F
    v=feature_array()
    invalid=F.exists(v,lambda x:x.isNull()|F.isnan(x)|(F.abs(x)==float('inf')))
    if df.where(v.isNull()|(F.size(v)!=3)|invalid).limit(1).count():raise ValueError('ML features NaN/Infinity or wrong dimension')
    return True

def vector_counts(df):
    validate_vectors(df)
    return df.count(),df.select(feature_array().alias('v')).distinct().count()

def validate_k(k,n,distinct):
    if isinstance(k,bool) or not isinstance(k,int) or k<2 or k>=n or k>distinct:raise ValueError('Invalid K for point/distinct-vector counts')

def estimator(algorithm,k,seed,max_iter=30):
    from pyspark.ml.clustering import KMeans,BisectingKMeans
    params=dict(k=k,seed=seed,maxIter=max_iter,featuresCol='features',predictionCol='Cluster',distanceMeasure='euclidean')
    if algorithm=='kmeans':return KMeans(**params,initMode='k-means||',initSteps=2,tol=1e-4)
    if algorithm=='bisecting':return BisectingKMeans(**params,minDivisibleClusterSize=1.0)
    raise ValueError('Unknown algorithm')

def labels_valid(df):
    from pyspark.sql import functions as F
    s=df.agg(F.count('*').alias('n'),F.countDistinct('CustomerID').alias('ids')).first()
    if s.n==0 or s.n!=s.ids or df.where(F.col('CustomerID').isNull()|F.col('Cluster').isNull()).limit(1).count():
        raise ValueError('Missing/duplicate prediction IDs or labels')
    return s.n

def reference_join(reference,labels):
    from pyspark.sql import functions as F
    n=labels_valid(labels)
    if n!=reference.count() or n!=reference.select('CustomerID').distinct().count():raise ValueError('Reference customer counts differ')
    a=reference.select('CustomerID');b=labels.select('CustomerID')
    if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():raise ValueError('Reference customer sets differ')
    return reference.select('CustomerID','features').join(labels.select('CustomerID','Cluster'),'CustomerID','inner')

def silhouette(predictions):
    from pyspark.ml.evaluation import ClusteringEvaluator
    n=predictions.count();k=predictions.select('Cluster').distinct().count()
    if k<2 or k>=n:return None,'degenerate actual clusters/points: {}/{}'.format(k,n)
    score=float(ClusteringEvaluator(featuresCol='features',predictionCol='Cluster',metricName='silhouette',distanceMeasure='squaredEuclidean').evaluate(predictions))
    if not math.isfinite(score):return None,'nonfinite silhouette'
    return score,None

def validate_predictions(source,predictions,allowed):
    from pyspark.sql import functions as F
    if predictions.columns!=RFM_COLUMNS+['Cluster'] or predictions.schema['Cluster'].dataType.simpleString()!='int':
        raise ValueError('Prediction schema mismatch')
    n=labels_valid(predictions)
    if predictions.where(~F.col('Cluster').isin(list(allowed))).limit(1).count():raise ValueError('Invalid cluster assignment')
    require_same_rfm(source,predictions)
    s=validate_input(predictions.select(*RFM_COLUMNS))
    sizes={str(r.Cluster):r['count'] for r in predictions.groupBy('Cluster').count().collect()}
    if sum(sizes.values())!=n:raise ValueError('Cluster sizes do not reconcile')
    return dict(s,cluster_sizes=sizes,customer_id_sets_equal=True,rfm_unchanged=True,unique_customer_ids=True)

def cluster_profiles(predictions):
    from pyspark.sql import functions as F
    cols=[F.count('*').alias('CustomerCount'),F.sum('Monetary').alias('MonetaryTotal')]
    for name in FEATURES:
        cols += [F.avg(F.col(name).cast('double')).alias(name+'Mean'),
                 F.percentile_approx(F.col(name).cast('double'),.5,10000).alias(name+'Median')]
    return [r.asDict() for r in predictions.groupBy('Cluster').agg(*cols).orderBy('Cluster').collect()]

def ari_from_counts(counts):
    """Adjusted Rand from bounded contingency counts, exact rational pair arithmetic."""
    from collections import Counter
    a,b=Counter(),Counter();cells=0;n=0
    choose=lambda x:x*(x-1)//2
    for x,y,c in counts:
        if c<0:raise ValueError('Negative contingency count')
        a[x]+=c;b[y]+=c;cells+=choose(c);n+=c
    if n<2:return 1.
    aa=sum(choose(v) for v in a.values());bb=sum(choose(v) for v in b.values())
    expected=Fraction(aa*bb,choose(n));maximum=Fraction(aa+bb,2)
    return 1. if maximum==expected else float((cells-expected)/(maximum-expected))

def adjusted_rand(a,b):
    reference_join(a.select('CustomerID','Cluster').withColumnRenamed('Cluster','features'),b)  # IDs only; no row-order assumption
    counts=a.selectExpr('CustomerID','Cluster AS a').join(b.selectExpr('CustomerID','Cluster AS b'),'CustomerID').groupBy('a','b').count().take(10001)
    if len(counts)>10000:raise ValueError('Unbounded ARI contingency')
    return ari_from_counts([(r.a,r.b,r['count']) for r in counts])

def write_json(spark,uri,payload):
    spark.createDataFrame([(json_text(payload),)],['value']).coalesce(1).write.mode('errorifexists').text(uri)

def read_json(spark,uri):
    rows=spark.read.text(uri).take(2)
    if len(rows)!=1:raise ValueError('Expected one JSON record: '+uri)
    return json.loads(rows[0].value)

def load_model(algorithm,uri):
    from pyspark.ml.clustering import KMeansModel,BisectingKMeansModel
    return (KMeansModel if algorithm=='kmeans' else BisectingKMeansModel).load(uri)

def candidate(df,reference,algorithm,variant,k,seed,model_uri,counts,max_iter=30):
    """One fit; failures recorded without inventing metric values. Core gate is caller's."""
    model_id='{}-{}-k{}-s{}'.format(algorithm,variant,k,seed)
    metric=dict(model_id=model_id,algorithm=algorithm,feature_variant=variant,requested_k=k,actual_k=None,seed=seed,
                status='failed',silhouette_native=None,silhouette_reference=None,fit_seconds=None,evaluation_seconds=None,
                min_cluster_size=None,cluster_sizes={},failure_reason=None,model_uri=model_uri,
                point_count=counts[0],distinct_feature_vectors=counts[1],max_iter=max_iter)
    pred=None;model=None;profiles=[]
    try:
        validate_k(k,*counts)
        e=estimator(algorithm,k,seed,max_iter)
        metric['parameters']={p.name:v for p,v in e.extractParamMap().items()}
        start=time.perf_counter()
        try:model=e.fit(df)
        finally:metric['fit_seconds']=time.perf_counter()-start
        model.write().save(model_uri)
        pred=model.transform(df).cache();pred.count()
        sizes={str(r.Cluster):r['count'] for r in pred.groupBy('Cluster').count().collect()}
        metric.update(actual_k=len(sizes),cluster_sizes=sizes,min_cluster_size=min(sizes.values()))
        if labels_valid(pred)!=counts[0]:raise ValueError('Prediction customer count differs')
        start=time.perf_counter()
        metric['silhouette_native'],native_error=silhouette(pred)
        joined=reference_join(reference,pred)
        metric['silhouette_reference'],reference_error=silhouette(joined)
        metric['evaluation_seconds']=time.perf_counter()-start
        profiles=cluster_profiles(pred)
        metric['status']='ok' if len(sizes)==k and not native_error and not reference_error else 'incomplete_clusters'
        metric['failure_reason']=native_error or reference_error or ('requested_k differs from actual_k' if len(sizes)!=k else None)
        if model.hasSummary:
            summary=model.summary
            metric['training_cost']=float(summary.trainingCost)
            if hasattr(summary,'numIter'):metric['num_iter']=summary.numIter
    except Exception as exc:
        metric.update(status='failed',failure_reason=type(exc).__name__+': '+str(exc)[:2000])
    finally:
        if pred is not None:pred.unpersist()
    print('P5_CANDIDATE_JSON='+json_text(metric),flush=True)
    return metric,profiles

def core_specs():
    return [('raw',4)]+[(v,k) for v in ('standard','log_standard') for k in range(2,9)]

def validate_selection(selection,metrics):
    by_id={m['model_id']:m for m in metrics}
    chosen=by_id.get(selection.get('selected_model_id'))
    if not chosen or chosen['status']!='ok' or chosen['actual_k']!=chosen['requested_k']:
        raise ValueError('Selection must name a successful measured candidate')
    if not selection.get('reason','').strip() or not selection.get('contenders') or any(c not in by_id for c in selection['contenders']):
        raise ValueError('Selection needs measured contenders and an explicit tradeoff reason')
    return chosen

def advanced_or_unavailable(core,advanced,reason):
    if advanced is None:
        if not reason:raise ValueError('Missing advanced report needs an explicit recorded failure reason')
        return dict(run_id=core['run_id'],status='advanced_unavailable',model_metrics=[],profiles=[],
                    failure_reason=reason,source_snapshot_before=None,
                    source_snapshot_after=None,source_unchanged=None,observation_status='not_observed')
    if advanced['run_id']!=core['run_id'] or advanced['source_snapshot_after']!=core['source_snapshot_after']:
        raise ValueError('Advanced/source identity mismatch')
    return advanced

def optional_report(reader,committed,reason):
    if not committed:return None,reason or 'Advanced report missing _SUCCESS; measurements not observed'
    try:return reader(),None
    except Exception as exc:return None,'Advanced report read failed: '+type(exc).__name__+': '+str(exc)[:2000]

def read_optional_advanced(spark,uri,reason=None):
    path=spark._jvm.org.apache.hadoop.fs.Path(uri.rstrip('/')+'/_SUCCESS')
    fs=path.getFileSystem(spark._jsc.hadoopConfiguration())
    return optional_report(lambda:read_json(spark,uri),fs.exists(path),reason)

def optional_seed_result(metric,base_labels,predict_labels):
    result=dict(seed=metric['seed'],reused=False,model_id=metric['model_id'],metric=metric,ari_vs_default=None,
                status='evaluation_failed',failure_reason=metric.get('failure_reason'))
    if metric['status']!='ok':return result
    try:
        result.update(ari_vs_default=adjusted_rand(base_labels,predict_labels()),status='ok',failure_reason=None)
    except Exception as exc:
        result['failure_reason']='Optional seed evaluation failed: '+type(exc).__name__+': '+str(exc)[:2000]
    return result

def stage_arguments(stage=None):
    import argparse
    p=argparse.ArgumentParser(description='P5 verified RFM clustering; immutable stage outputs, no overwrite')
    for name in ('run-id','source-run-id','source-metadata-dir','raw-source-sha256','source-manifest-sha256'):
        p.add_argument('--'+name,required=True)
    if stage is None:p.add_argument('--stage',choices=('core','advanced'),required=True)
    p.add_argument('--decision-file',type=Path)
    p.add_argument('--max-iter',type=int,default=30)
    p.add_argument('--seed',type=int,default=42)
    a=p.parse_args()
    if stage:a.stage=stage
    if not re.fullmatch(r'p5-[A-Za-z0-9._-]{1,80}',a.run_id):p.error('Safe new P5 run ID required')
    if a.max_iter<1:p.error('max-iter must be positive')
    if a.stage!='core' and not a.decision_file:p.error('Measured decision file required after core')
    return a

def stage_open(spark,args):
    from rfm import snapshot_files,match_source_snapshot,claim_run
    from cleaning import assert_new_outputs
    from pyspark import StorageLevel
    provenance=load_p4_provenance(args.source_metadata_dir,args.source_run_id,args.raw_source_sha256,args.source_manifest_sha256)
    base='hdfs://namenode:8020'
    metrics=base+'/bigdata/results/metrics/'+args.run_id
    models=base+'/bigdata/models/'+args.run_id
    exports=base+'/bigdata/results/exports/'+args.run_id
    # Atomic retained stage claims serialize same-stage writers; distinct stages have disjoint outputs.
    claim_run(spark,metrics+'/_P5_'+args.stage.upper()+'_CLAIM',args.run_id)
    assert_new_outputs(spark,[metrics+'/'+args.stage])
    if args.stage=='core':assert_new_outputs(spark,[models])
    snapshot=snapshot_files(spark,provenance['input_uri'])
    match_source_snapshot(snapshot,provenance['accepted_parts'])
    source=spark.read.parquet(provenance['input_uri']).persist(StorageLevel.MEMORY_AND_DISK)
    summary=validate_input(source,provenance)
    require_same_rfm(source,csv_rfm(spark,provenance['rfm_csv']))
    core=None
    if args.stage!='core':
        core=read_json(spark,metrics+'/core/report')
        if core['run_id']!=args.run_id or core['status']!='core_experiments_complete' or core['source_snapshot_after']!=snapshot or core['source']['metadata_sha256']!=provenance['metadata_sha256']:
            raise ValueError('Core/source identity mismatch or incomplete')
    return dict(source=source,provenance=provenance,summary=summary,snapshot=snapshot,metrics=metrics,models=models,exports=exports,core=core)

def stage_report(spark,args,context,**payload):
    from datetime import datetime,timezone
    from rfm import snapshot_files
    after=snapshot_files(spark,context['provenance']['input_uri'])
    if after!=context['snapshot']:raise ValueError('Source RFM snapshot changed during P5 stage')
    result=dict(schema_version=1,phase='P5',stage=args.stage,run_id=args.run_id,
                application_id=spark.sparkContext.applicationId,master=spark.sparkContext.master,
                observed_at=datetime.now(timezone.utc).isoformat(),spark_version=spark.version,
                source=context['provenance'],input_validation=context['summary'],
                source_snapshot_before=context['snapshot'],source_snapshot_after=after,source_unchanged=True,
                resource_config={k:spark.sparkContext.getConf().get(k,'unset') for k in ('spark.driver.memory','spark.executor.memory','spark.executor.cores','spark.cores.max','spark.executorEnv.PYTHONPATH')},
                feature_order=FEATURES,reference_variant='log_standard',withMean=False,withStd=True,
                zero_variance='StandardScaler emits 0.0; no customer removed',
                fit_seconds_scope='wall time around estimator.fit on materialized cached customer features only; not a scaling benchmark',
                median_method='Spark percentile_approx accuracy=10000, original-scale double descriptive statistics; MonetaryTotal exact decimal',**payload)
    write_json(spark,context['metrics']+'/'+args.stage+'/report',result)
    print('P5_STAGE_RESULT_JSON='+json_text(result),flush=True)
    return result
