"""P6 guards and synthetic aggregation; no research model training."""
import copy
from datetime import date
from decimal import Decimal
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'jobs'),str(ROOT/'scripts'),'/opt/project/jobs']
import segments as S
from verify_dashboard_bundle import verify_bundle, write_export

class SegmentGuards(unittest.TestCase):
    def test_accepted_chain(self):
        if not (ROOT/'outputs'/S.ACCEPTED_RUN).exists():self.skipTest('Historical evidence on host')
        p=S.load_sources(ROOT/'outputs')
        self.assertEqual(p['selected_model_id'],S.ACCEPTED_MODEL)
        self.assertEqual(p['sources']['P5']['manifest_sha256'],S.ACCEPTED_SHA)

    def test_source_tampering_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/S.ACCEPTED_RUN;p.mkdir();(p/'manifest.json').write_text('{}')
            with self.assertRaises(ValueError):S.load_sources(Path(d))

    def test_mapping_bound_and_complete(self):
        config=ROOT/'config/segment_strategies_p5.json'
        if not config.exists():config=Path('/tmp/segment_strategies_p5.json')
        c=json.loads(config.read_text(encoding='utf-8'))
        S.validate_mapping(c,[0,1,2,3],S.ACCEPTED_RUN,S.ACCEPTED_MODEL)
        for key,value in [('source_run_id','fixture'),('selected_model_id','other')]:
            bad=copy.deepcopy(c);bad[key]=value
            with self.assertRaises(ValueError):S.validate_mapping(bad,[0,1,2,3],S.ACCEPTED_RUN,S.ACCEPTED_MODEL)
        bad=copy.deepcopy(c);bad['segments'].pop()
        with self.assertRaises(ValueError):S.validate_mapping(bad,[0,1,2,3],S.ACCEPTED_RUN,S.ACCEPTED_MODEL)
        bad=copy.deepcopy(c);bad['segments'].append(bad['segments'][0])
        with self.assertRaises(ValueError):S.validate_mapping(bad,[0,1,2,3],S.ACCEPTED_RUN,S.ACCEPTED_MODEL)

    def test_export_recovery_preserves_bytes_and_mtime(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'x.csv';write_export(p,b'a\n1\n');before=p.stat().st_mtime_ns
            write_export(p,b'a\n1\n');self.assertEqual(p.stat().st_mtime_ns,before)
            with self.assertRaises(ValueError):write_export(p,b'a\n2\n')
            self.assertEqual(p.read_bytes(),b'a\n1\n')

    def test_incomplete_bundle_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ValueError):verify_bundle(Path(d))

    def test_saved_bundle_and_adversarial_cases(self):
        import shutil
        bundle=Path(os.environ.get('P6_BUNDLE',str(ROOT/'outputs/p6-20261208T101115-verified/dashboard_bundle')))
        if not (bundle/'manifest.json').exists():self.skipTest('Requires completed P6 integration bundle on host')
        self.assertEqual(verify_bundle(bundle)['status'],'passed')
        for case in ['missing','hash','schema','model','source','fixture','profile','money','cluster','strategy','evidence','validation','validation_count','prediction_failed','profile_failed','saved_profile','saved_strategy','mapping_digest','p5_commit','missing_descriptor','missing_rows']:
            with self.subTest(case=case),tempfile.TemporaryDirectory() as temp:
                target=Path(temp)/'bundle';shutil.copytree(bundle,target)
                m=json.loads((target/'manifest.json').read_text());name=None
                if case=='missing':(target/'segment_profiles.csv').unlink()
                elif case=='hash':(target/'segment_profiles.csv').write_bytes(b'tampered')
                elif case=='model':m['selected_model_id']='other'
                elif case=='source':m['sources']['P4']['run_id']='unrelated'
                elif case=='fixture':m['dataset_kind']='synthetic'
                elif case=='p5_commit':m['p5_commit']='another-checkout'
                elif case=='missing_descriptor':m['files'].pop('provenance/'+S.ACCEPTED_RUN+'/manifest.json')
                elif case=='missing_rows':m['files']['segment_profiles.csv'].pop('rows')
                elif case in ['schema','profile','money','cluster']:
                    import csv,io
                    name='segment_profiles.csv' if case in ['schema','profile'] else 'customer_segments.csv'
                    reader=csv.DictReader(io.StringIO((target/name).read_text(encoding='utf-8')));columns=reader.fieldnames;rows=list(reader)
                    if case=='schema':columns=columns[::-1]
                    elif case=='profile':rows[0]['CustomerShare']='0.999'
                    elif case=='money':rows[0]['Monetary']='1.000000'
                    else:rows[0]['Cluster']='99'
                    s=io.StringIO(newline='');w=csv.DictWriter(s,columns,lineterminator='\n');w.writeheader();w.writerows(rows);(target/name).write_bytes(s.getvalue().encode('utf-8'))
                elif case=='strategy':
                    name='segment_strategies.csv';data=(target/name).read_text(encoding='utf-8');(target/name).write_text(data.replace('Khách hàng VIP','Other'),encoding='utf-8')
                elif case=='evidence':
                    name='segment_strategies.csv';data=(target/name).read_text(encoding='utf-8');(target/name).write_text(data.replace('1164 customers','9999 customers'),encoding='utf-8')
                else:
                    name='validation.json';v=json.loads((target/name).read_text())
                    if case=='validation_count':v['profile_validation']['total_frequency']=1
                    elif case=='prediction_failed':v['prediction_validation']['passed']=False
                    elif case=='profile_failed':v['profile_validation']['passed']=False
                    elif case=='saved_profile':v['profiles'][0]['CustomerCount']=9999
                    elif case=='saved_strategy':v['strategies'][0]['SegmentName']='Other'
                    elif case=='mapping_digest':v['mapping_sha256']='0'*64
                    else:v['source_unchanged']=False
                    (target/name).write_text(json.dumps(v),encoding='utf-8')
                if name:
                    data=(target/name).read_bytes();m['files'][name].update(bytes=len(data),sha256=S.sha(data))
                    if name=='validation.json':m['sources']['P6']['analysis_sha256']=S.sha(data)
                (target/'manifest.json').write_text(json.dumps(m),encoding='utf-8')
                with self.assertRaises(ValueError):verify_bundle(target)

    def test_host_publication_waits_for_full_gate(self):
        from run_segments import export_bundle
        bundle=ROOT/'outputs/p6-20261208T101115-verified/dashboard_bundle'
        if not (bundle/'manifest.json').exists():self.skipTest('Host evidence required')
        class FakeRecorder:
            def __init__(self,mode):self.mode=mode
            def call(self,label,argv,expect=0):
                if label.endswith('success'):return b''
                if label.endswith('manifest'):
                    m=json.loads((bundle/'manifest.json').read_text())
                    if self.mode=='semantic':m['selected_model_id']='other'
                    return json.dumps(m).encode()
                name=argv[-1].split('/bundle/',1)[1];data=(bundle/name).read_bytes()
                return b'corrupt-transfer' if self.mode=='hash' else data
        for mode in ['hash','semantic']:
            with self.subTest(mode=mode),tempfile.TemporaryDirectory() as d:
                dest=Path(d)
                with self.assertRaises(ValueError):export_bundle(FakeRecorder(mode),dest,'p6-20261208T101115-verified')
                self.assertFalse((dest/'dashboard_bundle/manifest.json').exists())
                self.assertFalse(any(p.is_file() for p in (dest/'dashboard_bundle').rglob('*')))
        with tempfile.TemporaryDirectory() as d:
            dest=Path(d);partial=dest/'dashboard_bundle/customer_segments.csv'
            write_export(partial,(bundle/'customer_segments.csv').read_bytes());mtime=partial.stat().st_mtime_ns
            export_bundle(FakeRecorder('valid'),dest,'p6-20261208T101115-verified')
            self.assertEqual(partial.stat().st_mtime_ns,mtime)
            before={p.name:p.stat().st_mtime_ns for p in (dest/'dashboard_bundle').iterdir() if p.is_file()}
            export_bundle(FakeRecorder('valid'),dest,'p6-20261208T101115-verified')
            self.assertEqual(before,{p.name:p.stat().st_mtime_ns for p in (dest/'dashboard_bundle').iterdir() if p.is_file()})

    def test_repeated_invocation_has_separate_logs(self):
        from run_segments import Recorder
        with tempfile.TemporaryDirectory() as d:
            one=Recorder(Path(d));one.call('same',[sys.executable,'-c','pass'])
            two=Recorder(Path(d));two.call('same',[sys.executable,'-c','pass'])
            self.assertNotEqual(one.log,two.log)

@unittest.skipUnless(importlib.util.find_spec('pyspark'),'Spark tests run in container')
class SegmentSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark=SparkSession.builder.master('local[2]').appName('P6UnitOnly').getOrCreate()
        S.configure(cls.spark)
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def frame(self):
        rows=[('01',1,2,Decimal('0.100001'),date(2020,1,2),date(2020,1,3),0),
              ('02',2,1,Decimal('0.200002'),date(2020,1,1),date(2020,1,3),0),
              ('03',1,3,Decimal('1.000003'),date(2020,1,2),date(2020,1,3),1)]
        return self.spark.createDataFrame(rows,S.PREDICTION_DDL)
    def test_profile_exact_decimal_shares(self):
        f=self.frame();p=S.build_profiles(f)
        q=S.validate_profiles(f,p)
        self.assertEqual(q['total_monetary'],'1.300006')
        self.assertEqual(q['total_frequency'],6)
        self.assertAlmostEqual(q['customer_share_sum'],1)
        self.assertAlmostEqual(q['monetary_share_sum'],1)
        self.assertEqual(p.where('Cluster=0').first().MonetaryTotal,Decimal('0.300003'))
    def test_prediction_full_multiset(self):
        f=self.frame();S.same_frame(f,f)
        from pyspark.sql import functions as F
        with self.assertRaises(ValueError):S.same_frame(f,f.withColumn('Cluster',F.lit(9)))
    def test_profile_tamper(self):
        from pyspark.sql import functions as F
        f=self.frame();p=S.build_profiles(f).withColumn('CustomerCount',F.lit(999).cast('long'))
        with self.assertRaises(ValueError):S.validate_profiles(f,p)
    def test_claim_and_readback(self):
        with tempfile.TemporaryDirectory() as d:
            uri=Path(d).as_uri();S.claim_run(self.spark,uri+'/claim','fixture')
            with self.assertRaises(FileExistsError):S.claim_run(self.spark,uri+'/claim','fixture')
            p=S.build_profiles(self.frame());p.write.mode('errorifexists').parquet(uri+'/profiles')
            S.same_frame(p,self.spark.read.parquet(uri+'/profiles'))
            with self.assertRaises(Exception):p.write.mode('errorifexists').parquet(uri+'/profiles')

if __name__=='__main__':unittest.main(verbosity=2)
