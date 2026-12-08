"""Offline v2 verifier. Trust is an explicit external operator pin, never a bundle claim.

Only stdlib is imported. HDFS/model artifacts are authenticated by the operator's
stages digest; bounded exported rows/profiles are recomputed independently here.
Historical dashboard-bundle-v1 verification remains separate and unchanged.
"""
import argparse
import csv
from datetime import date,timedelta
from decimal import Decimal,InvalidOperation,localcontext
import hashlib
import io
import json
import math
from pathlib import Path,PurePosixPath
import re

RFM_COLUMNS=['CustomerID','Recency','Frequency','Monetary','LastPurchaseDate','AnalysisDate']
PREDICTION_COLUMNS=RFM_COLUMNS+['Cluster']
PROFILE_COLUMNS=['Cluster','CustomerCount','CustomerShare','MonetaryTotal','MonetaryShare','RecencyMean','RecencyMedian','FrequencyMean','FrequencyMedian','MonetaryMean','MonetaryMedian']
STRATEGY_COLUMNS=['Cluster','SegmentName','Evidence','Strategy','SuggestedKPI','Limitation']
STAGES=['prepare','upload','explore','clean','rfm','train','select','profile']
REQUIRED=['data_quality.json','exploration.json','rfm_summary.csv','model_metrics.csv','model_selection.json','stability.json',
          'customer_segments.csv','segment_profiles.csv','segment_strategies.csv','mapping.json','validation.json',
          'provenance/rfm.csv','provenance/predictions.csv','provenance/prepare.json','provenance/stages.json']

def require(condition,message):
    if not condition:raise ValueError(message)

def sha(data):return hashlib.sha256(data).hexdigest()

def json_bytes(value):
    return (json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2,default=str,allow_nan=False)+'\n').encode('utf-8')

def document(data):
    def pairs(items):
        result={}
        for key,value in items:
            require(key not in result,'Duplicate JSON key');result[key]=value
        return result
    def invalid(value):raise ValueError('Nonfinite JSON value: '+value)
    return json.loads(data.decode('utf-8'),object_pairs_hook=pairs,parse_constant=invalid)

def valid_sha(value):return isinstance(value,str) and re.fullmatch('[0-9a-f]{64}',value) is not None

def integer(value,minimum=0):
    require(type(value) is int and value>=minimum,'Invalid integer metadata')
    return value

def csv_integer(value,minimum=0):
    require(isinstance(value,str) and re.fullmatch('0|[1-9][0-9]*',value) is not None,'Invalid CSV integer')
    result=int(value);require(result>=minimum,'CSV integer outside range');return result

def exact_money(value):
    result=Decimal(str(value))
    require(result.is_finite() and result==result.quantize(Decimal('.000001')) and len(result.as_tuple().digits)<=38,'Invalid six-place Decimal money')
    return result

def relative(name):
    require(isinstance(name,str) and bool(name) and '\\' not in name and ':' not in name,'Unsafe manifest path')
    path=PurePosixPath(name)
    require(not path.is_absolute() and '..' not in path.parts and path.as_posix()==name and name not in ['.','manifest.json'],'Unsafe/circular manifest path')
    return path

def read_file(path,limit,root=None):
    path=Path(path)
    require(not path.is_symlink(),'Symlink file rejected')
    if root is not None:
        require(path.resolve().is_relative_to(root),'Artifact escaped bundle')
        for parent in path.parents:
            if parent==root:break
            require(not parent.is_symlink(),'Symlink directory rejected')
    require(path.is_file() and path.stat().st_size<=limit,'Missing or unbounded file: '+path.name)
    with path.open('rb') as handle:data=handle.read(limit+1)
    require(len(data)<=limit,'File grew beyond bound')
    return data

def table(data,columns=None,max_rows=10000):
    reader=csv.DictReader(io.StringIO(data.decode('utf-8'),newline=''))
    require(reader.fieldnames is not None and len(reader.fieldnames)==len(set(reader.fieldnames)),'Missing/duplicate CSV header')
    require(columns is None or reader.fieldnames==columns,'CSV schema mismatch')
    rows=[]
    for row in reader:
        require(len(rows)<max_rows and None not in row and all(value is not None for value in row.values()),'Malformed/unbounded CSV')
        rows.append(row)
    return rows

def descriptor(value):
    require(isinstance(value,dict) and valid_sha(value.get('sha256')),'Invalid file digest descriptor')
    integer(value.get('bytes'))

def same_metric(row,metric):
    require(isinstance(metric,dict) and set(metric).issubset(row),'Selected metric fields absent from measured CSV')
    for key,want in metric.items():
        actual=row[key]
        if isinstance(want,(dict,list)):equal=document(actual.encode())==want
        elif want is None:equal=actual==''
        elif isinstance(want,bool):equal=actual.lower()==str(want).lower()
        elif isinstance(want,(int,float)):
            number=Decimal(actual);equal=number.is_finite() and number==Decimal(str(want))
        else:equal=actual==str(want)
        require(equal,'Selected metric differs from measured CSV: '+key)

def stage_chain(payload,m,files):
    stages=document(payload['provenance/stages.json'])
    require(isinstance(stages,list) and len(stages)==len(STAGES),'Incomplete stage chain')
    config=None;prior=None
    for expected,stage in zip(STAGES,stages):
        require(stage['schema_version']=='pipeline-stage-v1' and stage['stage']==expected and stage['run_id']==m['run_id'],'Stage schema/order/run mismatch')
        require(stage['purpose']=='reproduction' and stage['status']=='complete','Stage purpose/status mismatch')
        require(valid_sha(stage['config_sha256']),'Invalid stage config digest')
        if config is None:config=stage['config_sha256']
        require(stage['config_sha256']==config,'Stage config changed')
        want=None if prior is None else dict(stage=prior['stage'],sha256=sha(json_bytes(prior)))
        require(stage['previous']==want,'Broken canonical stage hash chain')
        require(isinstance(stage['files'],dict) and isinstance(stage['result'],dict),'Invalid stage artifacts/result')
        for name,entry in stage['files'].items():
            relative(name);descriptor(entry)
            packaged=name.removeprefix('exports/')
            packaged={'prepare.json':'provenance/prepare.json','rfm.csv':'provenance/rfm.csv'}.get(packaged,packaged)
            if packaged in files:
                require(entry['sha256']==files[packaged]['sha256'] and entry['bytes']==files[packaged]['bytes'],'Stage packaged artifact differs')
        result=stage['result']
        for key in ['source_sha256','raw_source_sha256']:
            if key in result:require(result[key]==m['source_sha256'],'Stage raw source changed')
        if 'workbook_sha256' in result:require(result['workbook_sha256']==m['workbook_sha256'],'Stage workbook changed')
        if 'selected_model_id' in result:require(result['selected_model_id']==m['selected_model_id'],'Stage model changed')
        if expected=='select':require(result.get('selected_model_id')==m['selected_model_id'],'Selection stage model missing/mismatched')
        prior=stage
    return config

def identity(doc,raw):
    require(isinstance(doc,dict),'Source identity must be a JSON object')
    require(doc.get('dataset_kind')=='research_candidate' and doc.get('instructor_approval')=='pending','Fixture or approval identity rejected')
    require(doc.get('source_sha256',doc.get('source_csv_sha256'))==raw,'Source checksum lineage mismatch')

def quantile_rank_check(values,value,probability,relative_error):
    # RFM uses approxQuantile(relativeError=.001), whereas per-cluster
    # percentile_approx accuracy=10000 has error .0001. Check ranks, not GBP.
    tolerance=max(1,math.ceil(len(values)*relative_error))
    require(math.isfinite(value) and min(values)<=value<=max(values),'Quantile outside observed range')
    require(sum(x<value for x in values)<=len(values)*probability+tolerance and sum(x<=value for x in values)>=len(values)*probability-tolerance,'Quantile rank mismatch')

def rank_check(values,median):
    quantile_rank_check(values,median,.5,.0001)

def _verify(folder,trust_file):
    require(trust_file is not None,'Explicit external operator trust required')
    original=Path(folder);require(not original.is_symlink(),'Symlink bundle rejected');folder=original.resolve()
    trust_path=Path(trust_file);require(not trust_path.is_symlink(),'Symlink trust rejected')
    require(not trust_path.resolve().is_relative_to(folder),'Operator trust must be outside bundle')
    t=document(read_file(trust_path,65536));manifest=read_file(folder/'manifest.json',1024*1024,folder);m=document(manifest)
    require(isinstance(t,dict) and isinstance(m,dict),'Trust/manifest must be JSON objects')
    require(t.get('schema_version')=='reproduction-trust-v1' and t.get('purpose')=='reproduction','Wrong operator trust schema/purpose')
    require(m.get('schema_version')=='dashboard-bundle-v2' and m.get('purpose')=='reproduction' and m.get('status')=='complete','Wrong bundle schema/purpose/status')
    require(isinstance(m.get('run_id'),str) and re.fullmatch(r'p8-[A-Za-z0-9][A-Za-z0-9._-]{0,78}',m['run_id']) is not None,'Unsafe reproduction run')
    require(t.get('run_id')==m['run_id'] and valid_sha(t.get('manifest_sha256')) and sha(manifest)==t['manifest_sha256'],'Untrusted manifest/run')
    identity(m,m.get('source_sha256'))
    for trust_key,key in [('raw_source_sha256','source_sha256'),('workbook_sha256','workbook_sha256')]:
        require(valid_sha(t.get(trust_key)) and t[trust_key]==m.get(key),'Operator source pin mismatch')
    require(t.get('selected_model_id')==m.get('selected_model_id') and bool(m.get('selected_model_id')),'Operator selected model mismatch')
    require(m.get('currency')=='GBP' and isinstance(m.get('versions'),dict) and bool(m['versions']) and isinstance(m.get('resource_config'),dict) and bool(m['resource_config']),'Missing reproducibility metadata')
    k=integer(m.get('actual_k'),2);require(k<=4 and integer(m.get('requested_k'),2)==k,'Dashboard cluster count outside supported contract')
    integer(m.get('seed'))
    require(m.get('feature_variant') in ['raw','standard','log_standard'],'Unsupported features')
    analysis=date.fromisoformat(m['analysis_date']);period=m['source_period']
    first=date.fromisoformat(period['date_min'][:10]);last=date.fromisoformat(period['date_max'][:10])
    require(first<=last and analysis==last+timedelta(days=1),'Analysis date/source period mismatch')
    files=m.get('files');require(isinstance(files,dict) and set(REQUIRED).issubset(files),'Missing required bundle descriptor')
    payload={};size=0
    for name,entry in files.items():
        relative(name);descriptor(entry)
        data=read_file(folder/name,min(entry['bytes'],64*1024*1024),folder);size+=len(data)
        require(size<=128*1024*1024 and len(data)==entry['bytes'] and sha(data)==entry['sha256'],'Bundle checksum/size mismatch: '+name)
        if name.endswith('.csv'):
            require(type(entry.get('rows')) is int and len(table(data))==entry['rows'],'CSV row descriptor mismatch')
        payload[name]=data
    for trust_key,name in [('mapping_sha256','mapping.json'),('stages_sha256','provenance/stages.json')]:
        require(valid_sha(t.get(trust_key)) and t[trust_key]==files[name]['sha256'],'Operator mapping/stage pin mismatch')
    config_sha=stage_chain(payload,m,files)
    quality=document(payload['data_quality.json']);exploration=document(payload['exploration.json']);prepare=document(payload['provenance/prepare.json'])
    for doc in [quality,exploration,prepare]:identity(doc,m['source_sha256'])
    require(prepare.get('workbook_sha256')==m['workbook_sha256'],'Prepared workbook checksum mismatch')
    for doc in [quality,exploration,prepare]:
        for key in ['run_id','purpose']:
            if key in doc:require(doc[key]==m[key],'Upstream run/purpose mismatch')
    require(exploration.get('status')=='complete' and exploration['raw_count']==quality['raw_count'],'Exploration source/count gate failed')
    require(quality.get('row_reconciliation_passed') is True and integer(quality['raw_count'],1)==integer(quality['clean_count'],1)+integer(quality['rejected_count']),'Raw/clean/rejected reconciliation failed')
    require(quality['date_min']==period['date_min'] and quality['date_max']==period['date_max'],'Clean source period mismatch')

    rows=table(payload['customer_segments.csv'],PREDICTION_COLUMNS)
    source=table(payload['provenance/predictions.csv'],PREDICTION_COLUMNS)
    rfm=table(payload['provenance/rfm.csv'],RFM_COLUMNS)
    require(rows and rows==sorted(source,key=lambda row:row['CustomerID']),'Full seven-column prediction mismatch/order')
    ids=[r['CustomerID'] for r in rows];rfm_ids=[r['CustomerID'] for r in rfm]
    require(len(ids)==len(set(ids)) and len(rfm_ids)==len(set(rfm_ids)) and set(ids)==set(rfm_ids),'Missing/duplicate customer IDs')
    require(all(re.fullmatch('[0-9]+',key) is not None for key in ids),'Invalid CustomerID')
    lookup={r['CustomerID']:r for r in rfm};groups={};total=Decimal(0);frequency=0
    for row in rows:
        require({key:row[key] for key in RFM_COLUMNS}==lookup[row['CustomerID']],'Full six-column RFM changed')
        amount=exact_money(row['Monetary']);recency=csv_integer(row['Recency'],1);freq=csv_integer(row['Frequency'],1);cluster=csv_integer(row['Cluster'])
        purchased=date.fromisoformat(row['LastPurchaseDate'])
        require(amount>0 and first<=purchased<=last and date.fromisoformat(row['AnalysisDate'])==analysis and (analysis-purchased).days==recency,'RFM date/Decimal invariant failed')
        total+=amount;frequency+=freq;groups.setdefault(cluster,[]).append(row)
    sizes={str(key):len(value) for key,value in sorted(groups.items())}
    require(set(groups)==set(range(k)),'Model labels do not cover supported clusters')
    require(len(rows)==integer(quality['distinct_customers'],1) and frequency==integer(quality['distinct_customer_invoice_pairs'],1) and total==exact_money(quality['clean_total_amount']),'Independent clean/RFM totals mismatch')
    require(integer(quality['distinct_invoices'],1)<=frequency<=quality['clean_count'],'Invoice/clean counts inconsistent')

    selection=document(payload['model_selection.json']);chosen=selection['selected_metrics'];metrics=table(payload['model_metrics.csv'])
    by_model={row['model_id']:row for row in metrics}
    require(len(by_model)==len(metrics) and selection['selected_model_id']==m['selected_model_id'] and m['selected_model_id'] in by_model,'Unmeasured/duplicate selected model')
    require(isinstance(selection.get('reason'),str) and selection['reason'].strip() and selection.get('contenders') and all(item in by_model for item in selection['contenders']),'Missing measured selection decision')
    same_metric(by_model[m['selected_model_id']],chosen)
    require(chosen['model_id']==m['selected_model_id'] and chosen['status']=='ok' and chosen['algorithm'] in ['kmeans','bisecting'],'Invalid selected measured model')
    for key in ['actual_k','requested_k','seed','feature_variant']:require(chosen[key]==m[key],'Model/manifest mismatch: '+key)
    require(chosen['model_id']=='{}-{}-k{}-s{}'.format(chosen['algorithm'],m['feature_variant'],k,m['seed']),'Model identifier/parameters mismatch')
    require(chosen['cluster_sizes']==sizes and chosen['point_count']==len(rows) and chosen['min_cluster_size']==min(sizes.values()),'Measured cluster counts differ')
    for key in ['silhouette_native','silhouette_reference']:
        require(isinstance(chosen[key],(int,float)) and math.isfinite(chosen[key]) and -1<=chosen[key]<=1,'Invalid measured silhouette')
    for key in ['fit_seconds','evaluation_seconds']:require(isinstance(chosen[key],(int,float)) and math.isfinite(chosen[key]) and chosen[key]>=0,'Invalid measured timing')
    if 'model_uri' in chosen:require(m['run_id'] in PurePosixPath(chosen['model_uri']).parts,'Measured model belongs to another run')
    stability=document(payload['stability.json']);require(isinstance(stability,list) and stability,'Missing measured stability record')
    seeds=[]
    for item in stability:
        seed=integer(item['seed']);seeds.append(seed);metric=item['metric']
        require(metric['seed']==seed and metric['model_id'] in by_model,'Unmeasured stability seed/model')
        same_metric(by_model[metric['model_id']],metric)
        if seed==m['seed']:require(metric==chosen and item.get('ari_vs_default')==1,'Base seed stability differs')
    require(len(seeds)==len(set(seeds)) and m['seed'] in seeds,'Missing/duplicate base stability seed')

    profiles=table(payload['segment_profiles.csv'],PROFILE_COLUMNS,4)
    require(len(profiles)==k and {csv_integer(row['Cluster']) for row in profiles}==set(groups),'Profile cluster coverage mismatch')
    profile_by={csv_integer(row['Cluster']):row for row in profiles}
    for cluster,p in profile_by.items():
        members=groups[cluster];amount=sum((exact_money(row['Monetary']) for row in members),Decimal(0))
        require(csv_integer(p['CustomerCount'],1)==len(members) and exact_money(p['MonetaryTotal'])==amount,'Profile exact count/money mismatch')
        require(math.isclose(float(p['CustomerShare']),len(members)/len(rows),rel_tol=1e-12,abs_tol=1e-12) and math.isclose(float(p['MonetaryShare']),float(amount/total),rel_tol=1e-12,abs_tol=1e-12),'Profile share mismatch')
        for feature in ['Recency','Frequency','Monetary']:
            values=[float(row[feature]) for row in members];mean=float(p[feature+'Mean']);median=float(p[feature+'Median'])
            require(math.isfinite(mean) and math.isclose(mean,sum(values)/len(values),rel_tol=1e-10,abs_tol=1e-8),'Profile mean mismatch')
            rank_check(values,median)
    for field in ['CustomerShare','MonetaryShare']:require(math.isclose(sum(float(p[field]) for p in profiles),1.,rel_tol=1e-12,abs_tol=1e-12),'Profile shares do not sum to one')
    summaries=table(payload['rfm_summary.csv']);require(len(summaries)==3 and {r['feature'] for r in summaries}=={'Recency','Frequency','Monetary'},'RFM summary feature coverage')
    for summary in summaries:
        values=[float(row[summary['feature']]) for row in rows]
        require(csv_integer(summary['count'],1)==len(rows) and float(summary['min'])==min(values) and float(summary['max'])==max(values),'RFM summary count/range mismatch')
        require(math.isclose(float(summary['mean']),sum(values)/len(values),rel_tol=1e-10,abs_tol=1e-8),'RFM summary mean mismatch')
        for key,probability in [('p25',.25),('median',.5),('p75',.75),('p95',.95),('p99',.99)]:
            if key in summary:quantile_rank_check(values,float(summary[key]),probability,.001)

    mapping=document(payload['mapping.json'])
    require(mapping.get('schema_version')=='segment-mapping-v2' and mapping.get('run_id')==m['run_id'] and mapping.get('selected_model_id')==m['selected_model_id'],'Mapping run/model mismatch')
    require(mapping.get('approved') is True and mapping.get('approved_by')=='operator' and isinstance(mapping.get('reason'),str) and mapping['reason'].strip(),'Mapping lacks explicit operator approval/reason')
    require(mapping.get('profile_sha256')==files['segment_profiles.csv']['sha256'],'Mapping belongs to another profile snapshot')
    entries=mapping['clusters'];require(isinstance(entries,list) and len(entries)==k and {integer(row['Cluster']) for row in entries}==set(groups),'Mapping cluster coverage mismatch')
    for entry in entries:
        require(all(isinstance(entry.get(key),str) and entry[key].strip() for key in ['SegmentName','Strategy','SuggestedKPI','Limitation']),'Empty mapped strategy')
    require(len({row['SegmentName'] for row in entries})==k and sum(row['SegmentName']=='Khách hàng VIP' for row in entries)==1,'Mapping needs unique names and a VIP group')
    mapped={row['Cluster']:row for row in entries};strategies=table(payload['segment_strategies.csv'],STRATEGY_COLUMNS,4)
    require(len(strategies)==k and {csv_integer(row['Cluster']) for row in strategies}==set(groups),'Strategy coverage mismatch')
    for row in strategies:
        cluster=csv_integer(row['Cluster']);p=profile_by[cluster]
        require(all(row[key]==mapped[cluster][key] for key in ['SegmentName','Strategy','SuggestedKPI','Limitation']),'Strategy text differs from approved mapping')
        evidence='{} customers ({:.4%}); median R={} days, F={} distinct invoices, M={} GBP; valid purchase value={} GBP ({:.4%}); source={}, model={}'.format(
            int(p['CustomerCount']),float(p['CustomerShare']),float(p['RecencyMedian']),float(p['FrequencyMedian']),float(p['MonetaryMedian']),exact_money(p['MonetaryTotal']),float(p['MonetaryShare']),m['run_id'],m['selected_model_id'])
        require(row['Evidence']==evidence,'Strategy evidence differs from independently verified profile')
    validation=document(payload['validation.json'])
    require(validation.get('run_id')==m['run_id'] and validation.get('status')=='complete' and validation.get('violation_count')==0,'Saved validation run/status/violations mismatch')
    for flag in ['passed','source_unchanged','prediction_readback','model_reload','pipeline_reload','profile_readback','strategy_readback','rfm_unchanged']:
        require(validation.get(flag) is True,'Saved validation gate failed: '+flag)
    expected=dict(rfm_count=len(rows),total_frequency=frequency,total_monetary=str(total),actual_k=k,cluster_sizes=sizes)
    for field in ['prediction_validation','profile_validation']:
        if field not in validation:continue
        saved=validation[field];require(saved.get('passed') is True and saved.get('violation_count')==0,'Saved '+field+' failed')
        for key,value in expected.items():
            if key in saved:require(saved[key]==value,'Saved summary differs: '+key)
    for key,value in [('mapping_sha256',files['mapping.json']['sha256']),('selected_model_id',m['selected_model_id'])]:
        if key in validation:require(validation[key]==value,'Saved validation identity mismatch')
    return dict(status='passed',run_id=m['run_id'],customer_rows=len(rows),total_frequency=frequency,total_monetary=str(total),actual_k=k,cluster_sizes=sizes,
                full_seven_column_equal=True,rfm_unchanged=True,all_hashes_verified=True,independent_profile_validation=True,
                config_sha256=config_sha,violation_count=0)

def verify_reproduction_bundle(folder,trust_file):
    """Verify one immutable bounded snapshot against explicit external trust pins."""
    try:
        with localcontext() as context:
            context.prec=50
            return _verify(folder,trust_file)
    except (OSError,KeyError,TypeError,UnicodeError,InvalidOperation,OverflowError) as exc:
        raise ValueError('Invalid reproduction bundle/trust: '+str(exc)) from exc

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--bundle',type=Path,required=True);parser.add_argument('--trust',type=Path,required=True)
    arguments=parser.parse_args()
    print(json.dumps(verify_reproduction_bundle(arguments.bundle,arguments.trust),ensure_ascii=False,indent=2))
