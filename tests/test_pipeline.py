"""P8 orchestration guards use real local immutable artifacts, no Spark required."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from pipeline_common import safe_run, safe_relative, digest, publish, StageStore, checked_call, claim_output
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"jobs"))
from reproduction import tree_manifest, authenticate_report

class PipelineGuards(unittest.TestCase):
    def test_model_tree_identity_covers_nested_bytes(self):
        a=[dict(path="metadata/part-00000",bytes=3,sha256="a"*64),dict(path="data/part-00000.parquet",bytes=8,sha256="b"*64)]
        first=tree_manifest(a)
        self.assertEqual(first,tree_manifest(list(reversed(a))))
        a[0]["sha256"]="c"*64
        self.assertNotEqual(first["sha256"],tree_manifest(a)["sha256"])
        with self.assertRaises(ValueError):tree_manifest(a+[a[0]])
        with self.assertRaises(ValueError):tree_manifest([dict(path="../metadata",bytes=1,sha256="a"*64)])

    def test_upstream_report_needs_independent_pin_and_required_model_tree(self):
        import hashlib
        run='p8-e2e';raw='a'*64
        report=dict(run_id=run,stage='train',purpose='reproduction',status='complete',source_sha256=raw,
                    artifact_trees={'training_models':{'uri':'hdfs://namenode:8020/bigdata/reproduction/'+run+'/models'}},snapshots={'rfm':{'uri':'hdfs://namenode:8020/bigdata/reproduction/'+run+'/rfm'}})
        payload=json.dumps(report).encode();pin=hashlib.sha256(payload).hexdigest()
        self.assertEqual(authenticate_report(payload,pin,run,'train',raw)['stage'],'train')
        with self.assertRaises(ValueError):authenticate_report(payload,None,run,'train',raw)
        changed=json.dumps(dict(report,artifact_trees={})).encode()
        with self.assertRaises(ValueError):authenticate_report(changed,pin,run,'train',raw)
        with self.assertRaises(ValueError):authenticate_report(changed,hashlib.sha256(changed).hexdigest(),run,'train',raw)
        escaped=dict(report,artifact_trees={'training_models':{'uri':'hdfs://namenode:8020/bigdata/models/p5-history/selected/model'}})
        data=json.dumps(escaped).encode()
        with self.assertRaises(ValueError):authenticate_report(data,hashlib.sha256(data).hexdigest(),run,'train',raw)

    def test_output_claim_rejects_unrelated_existing_directory(self):
        with tempfile.TemporaryDirectory() as td:
            old=Path(td)/'historical';old.mkdir();(old/'manifest.json').write_text('original')
            with self.assertRaises(ValueError):claim_output(old,'p8-e2e',True)
            self.assertEqual((old/'manifest.json').read_text(),'original')
            self.assertEqual(len(list(old.iterdir())),1)
            new=Path(td)/'new';claim_output(new,'p8-e2e',False)
            claim_output(new,'p8-e2e',True)
            with self.assertRaises(ValueError):claim_output(new,'p8-other',True)
            with self.assertRaises(FileExistsError):claim_output(new,'p8-e2e',False)

    def test_safe_identifiers_and_paths(self):
        self.assertEqual(safe_run('p8-e2e-20261208'),'p8-e2e-20261208')
        for x in ['../p8-x','p5-history','p8-','p8-a/b','p8-a;cmd']:
            with self.subTest(x=x),self.assertRaises(ValueError):safe_run(x)
        for x in ['../a','C:/a','a\\b','/absolute','a/../b']:
            with self.subTest(x=x),self.assertRaises(ValueError):safe_relative(x)
    def test_exclusive_publish_identical_recovery(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'file';publish(p,b'original');stamp=p.stat().st_mtime_ns
            publish(p,b'original');self.assertEqual(p.stat().st_mtime_ns,stamp)
            with self.assertRaises(ValueError):publish(p,b'changed')
            self.assertEqual(p.read_bytes(),b'original')
    def test_resume_revalidates_artifacts_and_config(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); p=root/'data';p.write_bytes(b'x')
            s=StageStore(root,'p8-e2e',{'source':'trusted'})
            s.complete('prepare',{'ok':True},['data'])
            self.assertEqual(s.recover('prepare')['result'],{'ok':True})
            with self.assertRaises(ValueError):StageStore(root,'p8-e2e',{'source':'other'}).recover('prepare')
            p.write_bytes(b'y')
            with self.assertRaises(ValueError):s.recover('prepare')
    def test_incomplete_and_dependency_tamper_fail_closed(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);s=StageStore(root,'p8-e2e',{})
            s.complete('prepare',{},[]);s.complete('upload',{},[],previous='prepare')
            self.assertEqual(s.recover('upload')['stage'],'upload')
            f=root/'stages/prepare.json';m=json.loads(f.read_text());m['status']='incomplete';f.write_text(json.dumps(m))
            with self.assertRaises(ValueError):s.recover('upload')
    def test_stage_existing_and_failure_are_not_skipped(self):
        with tempfile.TemporaryDirectory() as td:
            s=StageStore(Path(td),'p8-e2e',{});s.complete('prepare',{},[])
            with self.assertRaises(FileExistsError):s.complete('prepare',{},[])
            with self.assertRaises(FileNotFoundError):s.recover('missing')
    def test_fail_fast_records_actual_exit(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            with self.assertRaises(RuntimeError):checked_call(root,'failure',[sys.executable,'-c','import sys;print("real-output");sys.exit(7)'])
            log=json.loads((root/'commands.jsonl').read_text().splitlines()[0])
            self.assertEqual(log['exit_code'],7);self.assertIn('real-output',(root/log['stdout']).read_text())

if __name__=='__main__':unittest.main()
