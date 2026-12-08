"""Final review regressions: accepted identity, honest optional failures, export recovery."""
from copy import deepcopy
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
JOBS=ROOT/'jobs' if (ROOT/'jobs').exists() else Path('/opt/project/jobs')
sys.path.insert(0,str(JOBS));sys.path.insert(0,str(ROOT/'scripts'))
import clustering as c
REAL=ROOT/'outputs/p5-20261208T073837'
P4=ROOT/'outputs/p4-20261208T064604'

class OptionalGuards(unittest.TestCase):
    def test_unavailable_has_no_fabricated_observations(self):
        core=dict(run_id='p5-test',source_snapshot_after={'files':['observed']})
        result=c.advanced_or_unavailable(core,None,'not committed')
        self.assertIsNone(result['source_snapshot_before'])
        self.assertIsNone(result['source_snapshot_after'])
        self.assertIsNone(result['source_unchanged'])
        self.assertIn('not committed',result['failure_reason'])

    def test_seed_reload_and_ari_errors_are_optional_and_recorded(self):
        metric=dict(status='ok',seed=123,model_id='measured')
        def broken():raise OSError('seed model cannot be read')
        got=c.optional_seed_result(metric,None,broken)
        self.assertIsNone(got['ari_vs_default']);self.assertIn('cannot be read',got['failure_reason'])
        with patch.object(c,'adjusted_rand',side_effect=ValueError('ARI failed')):
            got=c.optional_seed_result(metric,None,lambda:object())
        self.assertIsNone(got['ari_vs_default']);self.assertIn('ARI failed',got['failure_reason'])

    def test_interrupted_optional_report_is_not_read(self):
        def reader():raise AssertionError('Uncommitted report must not be parsed')
        value,reason=c.optional_report(reader,False,'missing _SUCCESS')
        self.assertIsNone(value);self.assertIn('_SUCCESS',reason)
        value,reason=c.optional_report(lambda:(_ for _ in ()).throw(OSError('partial')),True,None)
        self.assertIsNone(value);self.assertIn('partial',reason)

@unittest.skipUnless(REAL.exists() and P4.exists(),'Evidence guard cases use host saved bundles')
class EvidenceGuards(unittest.TestCase):
    def fixture(self,tmp):
        dest=Path(tmp)
        for name in ('validation.json','core_report.json','advanced_report.json','model_metrics.json','model_metrics.csv',
                     'model_selection.json','cluster_profiles.json','stability.json','customer_segments.csv'):
            shutil.copyfile(REAL/name,dest/name)
        return dest

    def test_self_consistent_substitute_p4_cannot_choose_its_own_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            t=Path(tmp);(t/'logs').mkdir()
            for name in c.P4_FILES:shutil.copyfile(P4/name,t/name)
            old='p4-20261208T064604';new='p4-substitute'
            for name in ('validation.json','logs/32-rfm-fsck.stdout.txt'):
                p=t/name;p.write_text(p.read_text(encoding='utf-8').replace(old,new),encoding='utf-8')
            m=json.loads((t/'manifest.json').read_text(encoding='utf-8').replace(old,new))
            for name in c.P4_FILES[1:]:
                data=(t/name).read_bytes();m['files'][name].update(bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
            b=json.dumps(m).encode();(t/'manifest.json').write_bytes(b)
            with self.assertRaises(ValueError):c.load_p4_provenance(t,new,m['raw_source_sha256'],hashlib.sha256(b).hexdigest())

    def test_verifier_rejects_damaged_csv_and_missing_advanced_k(self):
        import verify_clustering_bundle as verify
        with tempfile.TemporaryDirectory() as tmp:
            t=self.fixture(tmp);(t/'model_metrics.csv').write_text('truncated\n',encoding='utf-8')
            with self.assertRaises(ValueError):verify.verify(t,P4)
        with tempfile.TemporaryDirectory() as tmp:
            t=self.fixture(tmp);a=json.loads((t/'advanced_report.json').read_text(encoding='utf-8'))
            a['model_metrics'][-1]=deepcopy(a['model_metrics'][-2])
            (t/'advanced_report.json').write_text(json.dumps(a),encoding='utf-8')
            with self.assertRaises(ValueError):verify.verify(t,P4)

    def test_optimized_python_still_enforces_release_checks(self):
        with tempfile.TemporaryDirectory() as tmp:
            t=self.fixture(tmp);p=t/'customer_segments.csv';p.write_text(p.read_text(encoding='utf-8').replace('77183.600000','77184.600000',1),encoding='utf-8')
            result=subprocess.run([sys.executable,'-O',str(ROOT/'scripts/verify_clustering_bundle.py'),'--run-dir',str(t),'--source-dir',str(P4)],capture_output=True,text=True)
            self.assertNotEqual(result.returncode,0,'Optimized Python accepted altered money')

    def test_advanced_self_consistent_missing_k_is_rejected(self):
        import csv
        import verify_clustering_bundle as verify
        with tempfile.TemporaryDirectory() as tmp:
            t=self.fixture(tmp)
            a=json.loads((t/'advanced_report.json').read_text(encoding='utf-8'))
            core=json.loads((t/'core_report.json').read_text(encoding='utf-8'))
            a['model_metrics'][-1]=deepcopy(a['model_metrics'][-2])
            metrics=core['model_metrics']+a['model_metrics']
            (t/'advanced_report.json').write_text(json.dumps(a),encoding='utf-8')
            (t/'model_metrics.json').write_text(json.dumps(metrics),encoding='utf-8')
            v=json.loads((t/'validation.json').read_text(encoding='utf-8'));v.update(model_metrics=metrics,advanced_report=a)
            (t/'validation.json').write_text(json.dumps(v),encoding='utf-8')
            fields=list(dict.fromkeys(k for row in metrics for k in row))
            with (t/'model_metrics.csv').open('w',encoding='utf-8',newline='') as stream:
                writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader()
                for row in metrics:writer.writerow({k:c.json_text(v) if isinstance(v,(list,dict)) else v for k,v in row.items()})
            with self.assertRaises(ValueError):verify.verify(t,P4)

    def test_export_write_is_exclusive_idempotent_and_conflict_rejecting(self):
        import run_clustering as runner
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'data.json';runner.write_export(p,b'original')
            before=p.stat().st_mtime_ns;runner.write_export(p,b'original')
            self.assertEqual(p.stat().st_mtime_ns,before)
            with self.assertRaises(ValueError):runner.write_export(p,b'different')
            self.assertEqual(p.read_bytes(),b'original')
            legacy=Path(tmp)/'report.json';legacy.write_bytes(b'{"value":1}\r\n')
            before=legacy.stat().st_mtime_ns
            runner.write_export(legacy,b'{"value":1}\n')
            self.assertEqual(legacy.read_bytes(),b'{"value":1}\r\n')
            self.assertEqual(legacy.stat().st_mtime_ns,before)

if __name__=='__main__':unittest.main(verbosity=2)
