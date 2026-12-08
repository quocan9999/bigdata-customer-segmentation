"""Independent P6 verifier: stdlib CSV/Decimal only, usable without Spark.

Provenance is authenticated from the accepted P5 digest, including the small
historical metadata packaged alongside the dashboard files. No assert gates.
"""
import argparse
import csv
from decimal import Decimal, localcontext
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
import tempfile
from datetime import date

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'jobs'))
from segments import (load_sources,require,sha,ACCEPTED_RUN,ACCEPTED_MODEL,ACCEPTED_P5_COMMIT,SOURCE_FILES,
                      PREDICTION_COLUMNS,PROFILE_COLUMNS,STRATEGY_COLUMNS,validate_mapping)

REQUIRED=['data_quality.json','rfm_summary.csv','model_metrics.csv','customer_segments.csv','segment_profiles.csv','segment_strategies.csv','validation.json','mapping.json']

def write_export(path,content):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        require(path.read_bytes()==content,'Existing export differs; preserved: '+str(path));return
    # Same-filesystem hard-link publication is atomic and refuses overwrite.
    # A failed transfer/write leaves only our temporary file, never a partial
    # immutable destination that would block subsequent recovery.
    temporary=None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent,prefix='.p6-publish-',delete=False) as f:
            temporary=Path(f.name);f.write(content);f.flush();os.fsync(f.fileno())
        try:os.link(temporary,path)
        except FileExistsError:require(path.read_bytes()==content,'Concurrent export differs; preserved: '+str(path))
    finally:
        if temporary is not None:temporary.unlink(missing_ok=True)

def table(path,header=None,max_rows=10000):
    with Path(path).open(encoding='utf-8',newline='') as f:
        reader=csv.DictReader(f)
        require(reader.fieldnames is not None and (header is None or reader.fieldnames==header),'CSV schema mismatch: '+str(path))
        rows=[]
        for row in reader:
            require(len(rows)<max_rows and None not in row and all(v is not None for v in row.values()),'Malformed/unbounded CSV')
            rows.append(row)
        return rows

def decimal(value):
    d=Decimal(value);require(d.is_finite() and d==d.quantize(Decimal('.000001')),'Invalid exact decimal');return d

def verify_bundle(folder,allow_candidate=False):
    folder=Path(folder);manifest=folder/'manifest.json'
    require(manifest.is_file(),'Missing bundle manifest')
    m=json.loads(manifest.read_text(encoding='utf-8'))
    require(m.get('schema_version')=='dashboard-bundle-v1' and re.fullmatch(r'p6-[A-Za-z0-9-]+',m.get('run_id','')) is not None,'Wrong bundle schema/run')
    require(m.get('status') in (['validating','complete'] if allow_candidate else ['complete']),'Bundle not complete')
    require(m.get('dataset_kind')=='research_candidate' and m.get('instructor_approval')=='pending','Fixture/approval mismatch')
    require(m.get('p5_commit')==ACCEPTED_P5_COMMIT,'Wrong accepted P5 commit')
    files=m.get('files',{});require(all(n in files for n in REQUIRED),'Missing required file descriptor')
    for n,e in files.items():
        require(not Path(n).is_absolute() and '\\' not in n and ':' not in n and '..' not in Path(n).parts and n!='manifest.json','Unsafe/circular manifest path')
        p=folder/n;require(p.is_file() and p.stat().st_size==e['bytes'] and sha(p.read_bytes())==e['sha256'],'Bundle checksum mismatch: '+n)
        if n.endswith('.csv'):require('rows' in e and len(table(p))==e['rows'],'Missing/mismatched CSV row count')
    p=load_sources(folder/'provenance')
    for phase,record in p['sources'].items():
        for name in [record['manifest_file']]+SOURCE_FILES[phase]:
            require('provenance/'+record['run_id']+'/'+name in files,'Missing provenance file descriptor')
    require({k:v for k,v in m['sources'].items() if k!='P6'}==p['sources'],'Bundle lineage mismatch')
    require(m['sources']['P6']['run_id']==m['run_id'],'Wrong P6 source')
    for key in ['raw_source_sha256','analysis_date','source_period','currency','selected_model_id','requested_k','actual_k','seed','feature_variant','versions','resource_config']:
        require(m[key]==p[key],'Bundle metadata mismatch '+key)
    require(m['source_sha256']==p['raw_source_sha256'],'Raw SHA alias mismatch')
    inherited={'data_quality.json':('P3','data_quality.json'),'rfm_summary.csv':('P4','rfm_summary.csv'),'model_metrics.csv':('P5','model_metrics.csv'),'model_selection.json':('P5','model_selection.json'),'stability.json':('P5','stability.json'),'exploration.json':('P2','exploration.json')}
    for name,(phase,source) in inherited.items():
        require(name in files and (folder/name).read_bytes()==(Path(p['folders'][phase])/source).read_bytes(),'Inherited metadata changed '+name)
        provenance=files[name]['provenance']
        require(provenance==dict(source_run_id=p['sources'][phase]['run_id'],source_manifest_sha256=p['sources'][phase]['manifest_sha256'],source_file_sha256=p['sources'][phase]['files'][source]['sha256'],operation='byte-preserved'),'Inherited file provenance mismatch')
    for name in ['customer_segments.csv','segment_profiles.csv','segment_strategies.csv','validation.json','mapping.json']:
        require(files[name]['provenance']['source_run_id']==m['run_id'] and files[name]['provenance']['upstream_manifest_sha256']==p['sources']['P5']['manifest_sha256'],'Generated file provenance mismatch')
    rows=table(folder/'customer_segments.csv',PREDICTION_COLUMNS);source=table(Path(p['folders']['P5'])/'customer_segments.csv',PREDICTION_COLUMNS)
    require(rows==sorted(source,key=lambda r:r['CustomerID']),'Full seven-column prediction changed')
    require(len({r['CustomerID'] for r in rows})==len(rows) and all(re.fullmatch('[0-9]+',r['CustomerID']) for r in rows),'Missing/duplicate/invalid customer ID')
    rfm=table(Path(p['folders']['P4'])/'rfm.csv',PREDICTION_COLUMNS[:-1]);lookup={r['CustomerID']:r for r in rfm}
    require(len(lookup)==len(rows),'P4 ID set differs')
    groups={};total=Decimal(0);freq=0
    with localcontext() as ctx:
        ctx.prec=50
        for r in rows:
            require({k:r[k] for k in PREDICTION_COLUMNS[:-1]}==lookup.get(r['CustomerID']),'P4 full RFM mismatch')
            money=decimal(r['Monetary']);rr=int(r['Recency']);ff=int(r['Frequency']);cc=int(r['Cluster'])
            require(rr>=1 and ff>=1 and money>0 and date.fromisoformat(r['AnalysisDate'])==date.fromisoformat(p['analysis_date']) and (date.fromisoformat(r['AnalysisDate'])-date.fromisoformat(r['LastPurchaseDate'])).days==rr,'RFM invariant failed')
            total+=money;freq+=ff;groups.setdefault(cc,[]).append(r)
    ex=p['expected'];require(len(rows)==ex['rfm_count'] and freq==ex['total_frequency'] and total==decimal(ex['total_monetary']),'Customer count/frequency/decimal mismatch')
    require({str(k):len(v) for k,v in groups.items()}==ex['cluster_sizes'] and len(groups)==p['actual_k'],'Model/cluster sizes mismatch')
    profiles=table(folder/'segment_profiles.csv',PROFILE_COLUMNS,100)
    require(len(profiles)==len(groups) and {int(r['Cluster']) for r in profiles}==set(groups),'Profile cluster coverage mismatch')
    for r in profiles:
        g=groups[int(r['Cluster'])];amount=sum((decimal(x['Monetary']) for x in g),Decimal(0))
        require(int(r['CustomerCount'])==len(g) and decimal(r['MonetaryTotal'])==amount,'Profile exact count/money mismatch')
        require(math.isclose(float(r['CustomerShare']),len(g)/len(rows),abs_tol=1e-12) and math.isclose(float(r['MonetaryShare']),float(amount/total),abs_tol=1e-12),'Profile share mismatch')
        for n in ['Recency','Frequency','Monetary']:
            values=sorted(float(x[n]) for x in g);mean=sum(values)/len(values);median=float(r[n+'Median']);tol=max(1,math.ceil(len(values)/10000))
            require(math.isfinite(median) and math.isclose(float(r[n+'Mean']),mean,rel_tol=1e-10,abs_tol=1e-8),'Profile mean/median invalid')
            require(sum(x<median for x in values)<=len(values)*.5+tol and sum(x<=median for x in values)>=len(values)*.5-tol,'Profile median rank mismatch')
    require(math.isclose(sum(float(r['CustomerShare']) for r in profiles),1,abs_tol=1e-12) and math.isclose(sum(float(r['MonetaryShare']) for r in profiles),1,abs_tol=1e-12),'Share totals mismatch')
    config=json.loads((folder/'mapping.json').read_text(encoding='utf-8'));mapping=validate_mapping(config,list(groups),ACCEPTED_RUN,ACCEPTED_MODEL);by={r['Cluster']:r for r in mapping}
    strategies=table(folder/'segment_strategies.csv',STRATEGY_COLUMNS,100)
    require(len(strategies)==len(groups) and {int(r['Cluster']) for r in strategies}==set(groups),'Strategy coverage mismatch')
    profile_by={int(r['Cluster']):r for r in profiles}
    for r in strategies:
        require(all(r.values()),'Empty strategy')
        for name in ['SegmentName','Strategy','SuggestedKPI','Limitation']:require(r[name]==by[int(r['Cluster'])][name],'Strategy mapping mismatch')
        observed=profile_by[int(r['Cluster'])]
        expected_evidence='{} customers ({:.4%}); median R={} days, F={} distinct invoices, M={} GBP; valid purchase value={} GBP ({:.4%}); source={}, model={}'.format(
            int(observed['CustomerCount']),float(observed['CustomerShare']),float(observed['RecencyMedian']),float(observed['FrequencyMedian']),float(observed['MonetaryMedian']),decimal(observed['MonetaryTotal']),float(observed['MonetaryShare']),ACCEPTED_RUN,ACCEPTED_MODEL)
        require(r['Evidence']==expected_evidence,'Strategy evidence differs from verified profile')
    v=json.loads((folder/'validation.json').read_text(encoding='utf-8'))
    require(v['run_id']==m['run_id'] and v['status']=='complete' and v['source_unchanged'] is True and v['prediction_csv_multiset_equal'] is True and v['profile_readback'] is True and v['strategy_readback'] is True and v['profile_validation']['violation_count']==0,'P6 validation failed')
    require(m['sources']['P6']['analysis_sha256']==files['validation.json']['sha256'],'Analysis SHA link mismatch')
    require(v['source']['sources']==p['sources'] and v['source']['selected_model_id']==p['selected_model_id'] and v['model_fits']==m['model_fits']==0,'Analysis provenance/model mismatch')
    require(v['mapping_sha256']==files['mapping.json']['sha256'],'Analysis mapping hash mismatch')
    require(v['prediction_validation']['passed'] is True and v['profile_validation']['passed'] is True and v['prediction_validation']['violation_count']==0,'Saved prediction/profile gate failed')
    for name in ['customer_id_sets_equal','rfm_unchanged','unique_customer_ids']:
        require(v['prediction_validation'][name] is True,'Saved prediction invariant failed '+name)
    saved_profiles={r['Cluster']:r for r in v['profiles']}
    require(set(saved_profiles)==set(groups) and len(v['profiles'])==len(groups),'Saved profile IDs mismatch')
    for r in profiles:
        saved=saved_profiles[int(r['Cluster'])]
        for name in PROFILE_COLUMNS:
            if name in ['Cluster','CustomerCount']:equal=int(r[name])==saved[name]
            elif name=='MonetaryTotal':equal=decimal(r[name])==decimal(saved[name])
            else:equal=math.isclose(float(r[name]),float(saved[name]),rel_tol=1e-12,abs_tol=1e-12)
            require(equal,'Saved profile differs from CSV '+name)
    saved_strategies={r['Cluster']:r for r in v['strategies']}
    require(set(saved_strategies)==set(groups) and len(v['strategies'])==len(groups),'Saved strategy IDs mismatch')
    for r in strategies:
        require(saved_strategies[int(r['Cluster'])]==dict(r,Cluster=int(r['Cluster'])),'Saved strategy differs from CSV')
    for key,value in [('rfm_count',len(rows)),('total_frequency',freq),('total_monetary',str(total)),('actual_k',len(groups)),('cluster_sizes',{str(k):len(v) for k,v in groups.items()})]:
        require(v['profile_validation'][key]==value,'Saved analysis summary differs from computed '+key)
    for key in ['rfm_count','total_frequency','total_monetary','cluster_sizes']:
        require(v['prediction_validation'][key]==v['profile_validation'][key],'Prediction/profile summary mismatch '+key)
    return dict(status='passed',run_id=m['run_id'],customer_rows=len(rows),total_frequency=freq,total_monetary=str(total),actual_k=len(groups),cluster_sizes={str(k):len(v) for k,v in groups.items()},full_seven_column_equal=True,p4_rfm_unchanged=True,all_hashes_verified=True,independent_profile_validation=True,violation_count=0)

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--bundle',type=Path,required=True);a=parser.parse_args()
    print(json.dumps(verify_bundle(a.bundle),ensure_ascii=False,indent=2))
