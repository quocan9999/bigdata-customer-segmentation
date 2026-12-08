"""Offline v2 trust/semantic regressions; tiny invented rows are test fixtures only."""
import csv
from decimal import Decimal
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
RFM=['CustomerID','Recency','Frequency','Monetary','LastPurchaseDate','AnalysisDate']
PRED=RFM+['Cluster']
PROFILE=['Cluster','CustomerCount','CustomerShare','MonetaryTotal','MonetaryShare','RecencyMean','RecencyMedian','FrequencyMean','FrequencyMedian','MonetaryMean','MonetaryMedian']
STRATEGY=['Cluster','SegmentName','Evidence','Strategy','SuggestedKPI','Limitation']
STAGES=['prepare','upload','explore','clean','rfm','train','select','profile']

def blob(value):return (json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2)+'\n').encode()
def sha(value):return hashlib.sha256(value).hexdigest()
def csv_bytes(columns,rows):
    out=io.StringIO(newline='');w=csv.DictWriter(out,columns,lineterminator='\n');w.writeheader()
    for row in rows:w.writerow({k:json.dumps(v,sort_keys=True) if isinstance(v,(dict,list)) else v for k,v in row.items()})
    return out.getvalue().encode()

def fixture(root):
    """An operator-authorized in-memory contract example, never a research artifact."""
    folder=root/'bundle';folder.mkdir();run='p8-offline-contract-test';model='kmeans-log_standard-k2-s42'
    raw='a'*64;workbook='b'*64
    rows=[dict(zip(PRED,r)) for r in [
        ['0001',1,1,'1.100001','2020-01-09','2020-01-10',0],
        ['02',3,2,'2.200002','2020-01-07','2020-01-10',0],
        ['3',5,3,'3.300003','2020-01-05','2020-01-10',1],
        ['4',7,4,'4.400004','2020-01-03','2020-01-10',1],
    ]]
    profiles=[dict(zip(PROFILE,r)) for r in [
        [0,2,.5,'3.300003',.3,2.,1.,1.5,1.,1.6500015,1.100001],
        [1,2,.5,'7.700007',.7,6.,5.,3.5,3.,3.8500035,3.300003],
    ]]
    selected=dict(model_id=model,algorithm='kmeans',feature_variant='log_standard',requested_k=2,actual_k=2,seed=42,
                  status='ok',cluster_sizes={'0':2,'1':2},point_count=4,min_cluster_size=2,
                  silhouette_native=.5,silhouette_reference=.5,fit_seconds=1.,evaluation_seconds=.25,
                  training_cost=2.,max_iter=30,num_iter=3,parameters={'k':2,'seed':42},failure_reason=None)
    mapping=dict(schema_version='segment-mapping-v2',run_id=run,selected_model_id=model,
                 profile_sha256=sha(csv_bytes(PROFILE,profiles)),approved=True,approved_by='operator',
                 reason='Inspect independent profiles before naming groups.',clusters=[])
    strategies=[]
    for p in profiles:
        c=p['Cluster'];entry=dict(Cluster=c,SegmentName='Khách hàng VIP' if c==0 else 'Nhóm theo hồ sơ mới',
                                 Strategy='Thử nghiệm có đối chứng.',SuggestedKPI='Đề xuất: tỷ lệ mua lại; chưa đo.',Limitation='Dữ liệu lịch sử.')
        mapping['clusters'].append(entry)
        evidence='{} customers ({:.4%}); median R={} days, F={} distinct invoices, M={} GBP; valid purchase value={} GBP ({:.4%}); source={}, model={}'.format(
            p['CustomerCount'],p['CustomerShare'],p['RecencyMedian'],p['FrequencyMedian'],p['MonetaryMedian'],Decimal(p['MonetaryTotal']),p['MonetaryShare'],run,model)
        strategies.append(dict(entry,Evidence=evidence))
    common=dict(dataset_kind='research_candidate',instructor_approval='pending')
    quality=dict(common,source_sha256=raw,raw_count=14,clean_count=12,rejected_count=2,
                 distinct_customers=4,distinct_invoices=8,distinct_customer_invoice_pairs=10,
                 clean_total_amount='11.000010',date_min='2020-01-01 00:00:00',date_max='2020-01-09 12:00:00',row_reconciliation_passed=True)
    docs={
        'data_quality.json':blob(quality),
        'exploration.json':blob(dict(common,source_csv_sha256=raw,raw_count=14,status='complete')),
        'rfm_summary.csv':csv_bytes(['feature','count','min','median','max','mean'],[
            dict(feature='Recency',count=4,min=1,median=3,max=7,mean=4),
            dict(feature='Frequency',count=4,min=1,median=2,max=4,mean=2.5),
            dict(feature='Monetary',count=4,min='1.100001',median='2.200002',max='4.400004',mean='2.7500025')]),
        'model_metrics.csv':csv_bytes(list(selected),[selected]),
        'model_selection.json':blob(dict(selected_model_id=model,selected_metrics=selected,reason='Measured candidate and readable profiles.',contenders=[model])),
        'stability.json':blob([dict(seed=42,metric=selected,ari_vs_default=1.)]),
        'customer_segments.csv':csv_bytes(PRED,rows),
        'segment_profiles.csv':csv_bytes(PROFILE,profiles),
        'segment_strategies.csv':csv_bytes(STRATEGY,strategies),
        'mapping.json':blob(mapping),
        'validation.json':blob(dict(run_id=run,status='complete',passed=True,violation_count=0,
            source_unchanged=True,prediction_readback=True,model_reload=True,pipeline_reload=True,
            profile_readback=True,strategy_readback=True,rfm_unchanged=True)),
        'provenance/rfm.csv':csv_bytes(RFM,[{k:r[k] for k in RFM} for r in rows]),
        'provenance/predictions.csv':csv_bytes(PRED,rows),
        'provenance/prepare.json':blob(dict(common,source_sha256=raw,workbook_sha256=workbook)),
    }
    stages=[]
    stage_files={'prepare':'provenance/prepare.json','explore':'exploration.json','clean':'data_quality.json','rfm':'provenance/rfm.csv',
                 'train':'model_metrics.csv','select':'model_selection.json','profile':'segment_profiles.csv'}
    for name in STAGES:
        f=stage_files.get(name);files={} if f is None else {f:dict(sha256=sha(docs[f]),bytes=len(docs[f]))}
        stages.append(dict(schema_version='pipeline-stage-v1',run_id=run,stage=name,status='complete',purpose='reproduction',
            config_sha256='c'*64,previous=None if not stages else dict(stage=stages[-1]['stage'],sha256=sha(blob(stages[-1]))),
            files=files,result=dict(selected_model_id=model) if name=='select' else {}))
    docs['provenance/stages.json']=blob(stages)
    for name,data in docs.items():p=folder/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data)
    manifest=dict(schema_version='dashboard-bundle-v2',run_id=run,purpose='reproduction',status='complete',**common,
        source_sha256=raw,workbook_sha256=workbook,analysis_date='2020-01-10',source_period=dict(date_min=quality['date_min'],date_max=quality['date_max']),
        currency='GBP',selected_model_id=model,requested_k=2,actual_k=2,seed=42,feature_variant='log_standard',
        versions={'python':'3.11','spark':'3.5.7'},resource_config={'master':'spark://spark-master:7077'})
    trust=dict(schema_version='reproduction-trust-v1',purpose='reproduction',run_id=run,raw_source_sha256=raw,
               workbook_sha256=workbook,selected_model_id=model)
    (folder/'manifest.json').write_bytes(blob(manifest));trust_file=root/'operator-trust.json';trust_file.write_bytes(blob(trust))
    reseal(folder,trust_file)
    return folder,trust_file

def reseal(folder,trust_file,refresh_stages=True):
    """Rehash mutated files so negative cases must fail on meaning, not checksum."""
    if refresh_stages:
        stage_path=folder/'provenance/stages.json';stages=json.loads(stage_path.read_bytes());prior=None
        for stage in stages:
            for name in stage['files']:
                p=folder/name
                if p.is_file():data=p.read_bytes();stage['files'][name]=dict(bytes=len(data),sha256=sha(data))
            stage['previous']=None if prior is None else dict(stage=prior['stage'],sha256=sha(blob(prior)))
            prior=stage
        stage_path.write_bytes(blob(stages))
    manifest=json.loads((folder/'manifest.json').read_bytes());files={}
    for p in sorted(folder.rglob('*')):
        if not p.is_file() or p.name=='manifest.json':continue
        data=p.read_bytes();entry=dict(bytes=len(data),sha256=sha(data))
        if p.suffix=='.csv':entry['rows']=len(list(csv.DictReader(io.StringIO(data.decode()))))
        files[p.relative_to(folder).as_posix()]=entry
    manifest['files']=files;(folder/'manifest.json').write_bytes(blob(manifest))
    trust=json.loads(trust_file.read_bytes());trust.update(manifest_sha256=sha(blob(manifest)),
        mapping_sha256=files['mapping.json']['sha256'],stages_sha256=files['provenance/stages.json']['sha256'])
    trust_file.write_bytes(blob(trust))

class ReproductionVerifierTests(unittest.TestCase):
    def verifier(self):
        self.assertTrue((ROOT/'scripts/verify_reproduction_bundle.py').exists(),'P8 offline v2 verifier missing')
        from verify_reproduction_bundle import verify_reproduction_bundle
        return verify_reproduction_bundle

    def test_explicit_operator_trust_and_exact_summary_offline(self):
        verify=self.verifier()
        with tempfile.TemporaryDirectory() as td:
            folder,trust=fixture(Path(td))
            with patch('socket.create_connection',side_effect=AssertionError('No network')),patch('subprocess.run',side_effect=AssertionError('No process')):
                summary=verify(folder,trust)
            self.assertEqual({k:summary[k] for k in ['customer_rows','total_frequency','total_monetary','actual_k','cluster_sizes','violation_count']},
                dict(customer_rows=4,total_frequency=10,total_monetary='11.000010',actual_k=2,cluster_sizes={'0':2,'1':2},violation_count=0))
            self.assertEqual(summary['status'],'passed')
            self.assertNotIn('p4_rfm_unchanged',summary) # Only this run's RFM was compared.

    def test_missing_internal_or_mismatched_trust_rejected(self):
        verify=self.verifier()
        for case in ['missing','internal','manifest','raw','workbook','model','mapping','stages','purpose']:
            with self.subTest(case=case),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));t=json.loads(trust.read_bytes())
                if case=='missing':trust.unlink()
                elif case=='internal':inside=folder/'trust.json';inside.write_bytes(trust.read_bytes());trust=inside
                else:
                    field={'manifest':'manifest_sha256','raw':'raw_source_sha256','workbook':'workbook_sha256',
                           'model':'selected_model_id','mapping':'mapping_sha256','stages':'stages_sha256','purpose':'purpose'}[case]
                    t[field]='d'*64 if field.endswith('sha256') else 'benchmark';trust.write_bytes(blob(t))
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_missing_tampered_unlisted_path_and_symlink_rejected(self):
        verify=self.verifier()
        for case in ['missing','tamper','rows','traversal','absolute','backslash','symlink']:
            with self.subTest(case=case),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));p=folder/'customer_segments.csv'
                if case=='missing':p.unlink()
                elif case=='tamper':p.write_bytes(p.read_bytes().replace(b'1.100001',b'9.100001'))
                elif case=='symlink':
                    target=Path(td)/'outside.csv';target.write_bytes(p.read_bytes());p.unlink()
                    try:p.symlink_to(target)
                    except OSError:continue # Windows symlink privilege is not universally enabled.
                else:
                    m=json.loads((folder/'manifest.json').read_bytes())
                    if case=='rows':m['files']['customer_segments.csv']['rows']=100
                    else:m['files'][{'traversal':'../outside.csv','absolute':'/outside.csv','backslash':'a\\b.csv'}[case]]=m['files']['customer_segments.csv']
                    (folder/'manifest.json').write_bytes(blob(m));t=json.loads(trust.read_bytes());t['manifest_sha256']=sha(blob(m));trust.write_bytes(blob(t))
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_rehashed_manifest_purpose_fixture_incomplete_and_identity_rejected(self):
        verify=self.verifier()
        for field,value in [('purpose','benchmark'),('purpose','sensitivity'),('dataset_kind','fixture'),('status','validating'),
                            ('instructor_approval','approved'),('run_id','p6-historical'),('source_sha256','e'*64),
                            ('selected_model_id','old-model'),('actual_k',5),('analysis_date','2020-01-11')]:
            with self.subTest(field=field,value=value),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));m=json.loads((folder/'manifest.json').read_bytes());m[field]=value
                (folder/'manifest.json').write_bytes(blob(m));reseal(folder,trust)
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_rehashed_stage_chain_status_run_config_and_model_rejected(self):
        verify=self.verifier()
        for case in ['order','previous','status','run','purpose','config','model','artifact']:
            with self.subTest(case=case),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));p=folder/'provenance/stages.json';s=json.loads(p.read_bytes())
                if case=='order':s[2],s[3]=s[3],s[2]
                elif case=='previous':s[2]['previous']['sha256']='d'*64
                elif case=='status':s[-1]['status']='incomplete'
                elif case=='run':s[-1]['run_id']='p8-other'
                elif case=='purpose':s[-1]['purpose']='benchmark'
                elif case=='config':s[-1]['config_sha256']='d'*64
                elif case=='model':
                    s[-2]['result']['selected_model_id']='old-model'
                    s[-1]['previous']['sha256']=sha(blob(s[-2]))
                else:s[-1]['files']['segment_profiles.csv']['sha256']='d'*64
                p.write_bytes(blob(s));reseal(folder,trust,refresh_stages=False)
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_host_export_alias_stage_digest_must_match_packaged_bytes(self):
        verify=self.verifier()
        with tempfile.TemporaryDirectory() as td:
            folder,trust=fixture(Path(td));p=folder/'provenance/stages.json';stages=json.loads(p.read_bytes())
            size=len((folder/'segment_profiles.csv').read_bytes())
            stages[-1]['files']={'exports/segment_profiles.csv':dict(bytes=size,sha256='d'*64)}
            p.write_bytes(blob(stages));reseal(folder,trust,refresh_stages=False)
            with self.assertRaisesRegex(ValueError,'Stage packaged artifact differs'):verify(folder,trust)

    def test_all_copies_agree_but_invalid_rfm_still_rejected(self):
        verify=self.verifier()
        for field,value in [('CustomerID','02'),('Recency','0'),('Frequency','0'),('Monetary','NaN'),
                            ('Monetary','1.1000011'),('LastPurchaseDate','2020-01-08'),('Cluster','4')]:
            with self.subTest(field=field,value=value),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td))
                for name in ['customer_segments.csv','provenance/predictions.csv','provenance/rfm.csv']:
                    p=folder/name;rows=list(csv.DictReader(io.StringIO(p.read_text(encoding='utf-8'))))
                    if field not in rows[0]:continue
                    rows[0][field]=value;p.write_bytes(csv_bytes(list(rows[0]),rows))
                reseal(folder,trust)
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_selected_metrics_must_match_measured_candidate_and_counts(self):
        verify=self.verifier()
        for field,value,update_csv in [('silhouette_native',.7,False),('status','failed',True),
                                      ('point_count',5,True),('cluster_sizes',{'0':4},True),
                                      ('silhouette_native',2.,True),('fit_seconds',-1.,True)]:
            with self.subTest(field=field,value=value),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));p=folder/'model_selection.json';selection=json.loads(p.read_bytes())
                selection['selected_metrics'][field]=value;p.write_bytes(blob(selection))
                if update_csv:
                    metric=selection['selected_metrics'];(folder/'model_metrics.csv').write_bytes(csv_bytes(list(metric),[metric]))
                reseal(folder,trust)
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_rehashed_customer_rfm_date_unique_and_profile_corruption_rejected(self):
        verify=self.verifier()
        cases=[('customer_segments.csv','Monetary','9.100001'),('provenance/predictions.csv','Cluster','1'),
               ('provenance/rfm.csv','Frequency','9'),('provenance/rfm.csv','CustomerID','02'),
               ('customer_segments.csv','LastPurchaseDate','2020-01-08'),('segment_profiles.csv','MonetaryTotal','9.000000'),
               ('segment_profiles.csv','CustomerShare','0.9'),('segment_profiles.csv','RecencyMean','20'),
               ('segment_profiles.csv','RecencyMedian','999')]
        for name,field,value in cases:
            with self.subTest(file=name,field=field),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));p=folder/name;rows=list(csv.DictReader(io.StringIO(p.read_text(encoding='utf-8'))));rows[0][field]=value
                p.write_bytes(csv_bytes(list(rows[0]),rows));reseal(folder,trust)
                with self.assertRaises(ValueError):verify(folder,trust)

    def test_rehashed_mapping_selection_validation_and_source_corruption_rejected(self):
        verify=self.verifier()
        cases=[('mapping.json','selected_model_id','old-model'),('mapping.json','approved',False),
               ('mapping.json','profile_sha256','d'*64),('model_selection.json','selected_model_id','unmeasured'),
               ('model_selection.json','reason',''),('validation.json','model_reload',False),
               ('validation.json','passed',False),('data_quality.json','clean_total_amount','12.000000'),
               ('data_quality.json','distinct_customer_invoice_pairs',11),('data_quality.json','dataset_kind','fixture'),
               ('provenance/prepare.json','workbook_sha256','d'*64)]
        for name,field,value in cases:
            with self.subTest(file=name,field=field),tempfile.TemporaryDirectory() as td:
                folder,trust=fixture(Path(td));p=folder/name;doc=json.loads(p.read_bytes());doc[field]=value;p.write_bytes(blob(doc));reseal(folder,trust)
                with self.assertRaises(ValueError):verify(folder,trust)

@unittest.skipUnless(importlib.util.find_spec('pandas') is not None,'Dashboard pandas dependency required')
class ReproductionLoaderTests(unittest.TestCase):
    def test_loader_accepts_explicit_operator_trusted_v2(self):
        from dashboard.data_loader import load_bundle
        with tempfile.TemporaryDirectory() as td:
            folder,trust=fixture(Path(td));data=load_bundle(folder,trust_file=trust)
            self.assertEqual(data.manifest['schema_version'],'dashboard-bundle-v2')
            self.assertEqual(data.customers.CustomerID.tolist(),['0001','02','3','4'])
            self.assertEqual(sum(data.customers.Monetary),Decimal('11.000010'))
            self.assertEqual(data.strategies.set_index('Cluster').loc[0,'SegmentName'],'Khách hàng VIP')
            self.assertEqual(data.verified['customer_rows'],4)
            self.assertEqual(data.verified['manifest_sha256'],sha((folder/'manifest.json').read_bytes()))

    def test_loader_requires_trust_and_rechecks_trust_and_csv_after_cache(self):
        from dashboard.data_loader import load_bundle,BundleError
        with tempfile.TemporaryDirectory() as td:
            folder,trust=fixture(Path(td))
            with patch.dict(os.environ,{'SEGMENT_BUNDLE_TRUST':''}):
                with self.assertRaises(BundleError):load_bundle(folder)
            good=load_bundle(folder,trust_file=trust);original=trust.read_bytes();stat=trust.stat()
            trust.write_bytes(original.replace(b'a'*64,b'd'*64));os.utime(trust,ns=(stat.st_atime_ns,stat.st_mtime_ns))
            with self.assertRaises(BundleError):load_bundle(folder,trust_file=trust)
            trust.write_bytes(original);self.assertEqual(load_bundle(folder,trust_file=trust).fingerprint,good.fingerprint)
            path=folder/'customer_segments.csv';original=path.read_bytes();stat=path.stat()
            path.write_bytes(original.replace(b'1.100001',b'9.100001'));os.utime(path,ns=(stat.st_atime_ns,stat.st_mtime_ns))
            with self.assertRaises(BundleError):load_bundle(folder,trust_file=trust)
            path.write_bytes(original);self.assertEqual(load_bundle(folder,trust_file=trust).fingerprint,good.fingerprint)

    def test_loader_explicit_environment_trust(self):
        from dashboard.data_loader import load_bundle
        with tempfile.TemporaryDirectory() as td:
            folder,trust=fixture(Path(td))
            with patch.dict(os.environ,{'SEGMENT_BUNDLE_DIR':str(folder),'SEGMENT_BUNDLE_TRUST':str(trust)}):
                self.assertEqual(load_bundle().verified['total_monetary'],'11.000010')

    def test_loader_preserves_accepted_historical_v1_without_trust(self):
        from dashboard.data_loader import load_bundle,DEFAULT_BUNDLE,ACCEPTED_RUN
        data=load_bundle(DEFAULT_BUNDLE)
        self.assertEqual(data.manifest['schema_version'],'dashboard-bundle-v1')
        self.assertEqual(data.manifest['run_id'],ACCEPTED_RUN)
        self.assertEqual(data.verified['customer_rows'],4338)
        self.assertEqual(sum(data.customers.Monetary),Decimal('8911407.904000'))

if __name__=='__main__':unittest.main(verbosity=2)
