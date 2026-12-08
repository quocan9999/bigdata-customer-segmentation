"""Sequential P8 orchestration. Run stages explicitly or resume verified artifacts.

Model and segment mapping decisions are operator-supplied files bound to the
current run. No latest lookup, hidden training, overwrite or historical fallback.
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import tempfile
import time

from pipeline_common import StageStore, checked_call, digest, json_bytes, publish, safe_run, claim_output

ROOT = Path(__file__).resolve().parents[1]
STAGES = ['prepare', 'upload', 'explore', 'clean', 'rfm', 'train', 'select', 'profile', 'export']


def build_bundle(out, config, store):
    """Package only newly computed bounded outputs; trust is published separately."""
    from verify_reproduction_bundle import verify_reproduction_bundle
    folder = out / 'dashboard_bundle'
    folder.mkdir(exist_ok=True)
    names = ['data_quality.json','exploration.json','rfm_summary.csv','model_metrics.csv','model_selection.json',
             'stability.json','customer_segments.csv','segment_profiles.csv','segment_strategies.csv','mapping.json','validation.json']
    for name in names:
        publish(folder / name, (out / 'exports' / name).read_bytes())
    for src, target in [('exports/rfm.csv','provenance/rfm.csv'),('exports/customer_segments.csv','provenance/predictions.csv'),('prepare.json','provenance/prepare.json')]:
        publish(folder / target, (out / src).read_bytes())
    stages = [store.recover(s) for s in STAGES[:8]]
    publish(folder / 'provenance/stages.json', json_bytes(stages))
    choice = json.loads((folder / 'model_selection.json').read_text(encoding='utf-8'))
    selected = choice['selected_metrics']
    quality = json.loads((folder / 'data_quality.json').read_text(encoding='utf-8'))
    rfm = store.recover('rfm')['result']['result']
    import csv
    files = {}
    for p in folder.rglob('*'):
        if p.is_file() and p.name!='manifest.json':
            entry = dict(bytes=p.stat().st_size, sha256=digest(p))
            if p.suffix == '.csv':
                with p.open(encoding='utf-8', newline='') as f: entry['rows'] = sum(1 for _ in csv.DictReader(f))
            files[p.relative_to(folder).as_posix()] = entry
    m = dict(schema_version='dashboard-bundle-v2', run_id=config['run_id'], purpose='reproduction',
        dataset_kind='research_candidate', instructor_approval='pending', status='complete', currency='GBP',
        analysis_date=rfm['analysis_date'], source_period=dict(date_min=quality['date_min'],date_max=quality['date_max']),
        selected_model_id=selected['model_id'], requested_k=selected['requested_k'], actual_k=selected['actual_k'],
        seed=selected['seed'], feature_variant=selected['feature_variant'], source_sha256=config['raw_source_sha256'],
        workbook_sha256=config['workbook_sha256'], versions=dict(spark='3.5.7'), resource_config=config['resources'], files=files)
    publish(folder / 'manifest.json', json_bytes(m))
    trust = dict(schema_version='reproduction-trust-v1', purpose='reproduction', run_id=config['run_id'],
        manifest_sha256=digest(folder / 'manifest.json'), raw_source_sha256=config['raw_source_sha256'],
        workbook_sha256=config['workbook_sha256'], selected_model_id=selected['model_id'],
        mapping_sha256=digest(folder / 'mapping.json'), stages_sha256=digest(folder / 'provenance/stages.json'))
    # Explicit operator decisions were checked at select/profile stages. The
    # external trust receipt pins precisely that reviewed chain, not a bundle's
    # self-asserted complete flag. A copy of bundle alone is never trusted.
    with tempfile.TemporaryDirectory(prefix='.p8-trust-validation-',dir=out) as temporary:
        candidate=Path(temporary)/'operator_trust.json'
        candidate.write_bytes(json_bytes(trust))
        verified = verify_reproduction_bundle(folder,candidate)
    publish(out / 'operator_trust.json', json_bytes(trust))
    publish(out / 'bundle_validation.json', json_bytes(verified))
    return verified


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run-id', required=True)
    p.add_argument('--output-dir', type=Path, required=True)
    p.add_argument('--dataset', type=Path, help='Existing UCI XLSX; checksum pinned in source contract')
    p.add_argument('--compose-file', type=Path, default=ROOT/'docker-compose.p8.yml')
    p.add_argument('--project', default='customer-segmentation-p8')
    p.add_argument('--storage-dir', type=Path)
    p.add_argument('--stage', choices=['all','preflight']+STAGES, default='all')
    p.add_argument('--through', choices=STAGES, default='export')
    p.add_argument('--resume', action='store_true')
    p.add_argument('--recover-only', action='store_true', help='Export already completed Spark stage; no Spark submit')
    p.add_argument('--selection-file', type=Path)
    p.add_argument('--mapping-file', type=Path)
    p.add_argument('--seed', type=int, default=42)
    p.add_argument('--max-iter', type=int, default=30)
    a = p.parse_args()
    safe_run(a.run_id)
    if a.max_iter < 1: p.error('positive maxIter required')
    if a.project != 'customer-segmentation-p8':
        import re
        if not re.fullmatch(r'[a-z0-9][a-z0-9-]{2,60}', a.project): p.error('Unsafe project name')
    out = a.output_dir.resolve()
    claim_output(out,a.run_id,a.resume)
    if a.storage_dir: os.environ['P8_STORAGE_DIR'] = str(a.storage_dir.resolve())
    compose = ['docker','compose','-p',a.project,'-f',str(a.compose_file.resolve())]
    def call(label, argv, stdin_path=None):
        return checked_call(out,label,argv,cwd=ROOT,stdin_path=stdin_path)
    def hdfs(label, *args, stdin_path=None):
        return call(label,compose+['exec','-T','namenode','hdfs','dfs']+list(args),stdin_path=stdin_path)
    def hdfs_exists(uri):
        argv=compose+['exec','-T','namenode','hdfs','dfs','-test','-e',uri]
        r=subprocess.run(argv,cwd=ROOT,capture_output=True)
        stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')
        folder=out/'logs'/('namespace-check-'+stamp);folder.mkdir(parents=True)
        (folder/'stdout.txt').write_bytes(r.stdout);(folder/'stderr.txt').write_bytes(r.stderr)
        with (out/'commands.jsonl').open('a',encoding='utf-8') as f:
            f.write(json.dumps(dict(argv=argv,exit_code=r.returncode,expected_exit=[0,1],stdout=(folder/'stdout.txt').relative_to(out).as_posix(),stderr=(folder/'stderr.txt').relative_to(out).as_posix()))+'\n')
        if r.returncode not in (0,1):raise RuntimeError('Cannot inspect HDFS namespace')
        return r.returncode==0
    def publish_hdfs(label, uri, path):
        try:
            hdfs(label,'-put','-',uri,stdin_path=path)
        except RuntimeError:
            # Exclusive HDFS publication can fail on recovery because a prior
            # transfer completed. Accept only an independently read identical
            # destination; retain the actual failed command/exit in the log.
            if hdfs(label+'-recovery-read','-cat',uri)!=Path(path).read_bytes():
                raise ValueError('Existing HDFS artifact differs; preserved: '+uri)
            print('Verified identical HDFS recovery: '+uri,flush=True)
        if hdfs(label+'-readback','-cat',uri)!=Path(path).read_bytes():
            raise ValueError('Published HDFS artifact readback differs: '+uri)
    base = 'hdfs://namenode:8020/bigdata/reproduction/' + a.run_id
    # Preflight is executable and fail-fast; no dataset/model jobs on failure.
    ps = call('preflight-compose',compose+['ps','--format','json']).decode('utf-8')
    services = [json.loads(line) for line in ps.splitlines() if line.strip()]
    needed = {'namenode','datanode','spark-master','spark-worker'}
    if not needed.issubset({s['Service'] for s in services if s['State']=='running'}):
        raise ValueError('Required Compose services not running')
    call('preflight-hdfs',compose+['exec','-T','namenode','hdfs','dfsadmin','-report'])
    call('preflight-dependencies',compose+['exec','-T','spark-master','python3','/opt/project/scripts/check_environment.py'])
    if a.stage == 'preflight': return
    source_pin = json.loads((ROOT/'config/online_retail_source.json').read_text(encoding='utf-8'))
    identity = dict(run_id=a.run_id, purpose='reproduction', dataset_kind='research_candidate',
        workbook_sha256=source_pin['workbook_sha256'], seed=a.seed, max_iter=a.max_iter,
        resources=dict(driver_memory='768m',executor_memory='2g',executor_cores=2,shuffle_partitions=8,worker_count=1))
    store = StageStore(out,a.run_id,identity)
    for index, stage in enumerate(STAGES):
        if index > STAGES.index(a.through): break
        if a.stage not in ['all',stage]: continue
        previous = STAGES[index-1] if index else None
        if previous: store.recover(previous)
        if store.path(stage).exists():
            if not a.resume: raise FileExistsError('Stage already complete: '+stage)
            store.recover(stage)
            if stage=='export':
                from verify_reproduction_bundle import verify_reproduction_bundle
                verify_reproduction_bundle(out/'dashboard_bundle',out/'operator_trust.json')
            print('Verified resume: '+stage,flush=True); continue
        if stage == 'prepare':
            if a.dataset:
                dataset = a.dataset.resolve()
            else:
                rawdir = out/'download'
                call('download',[sys.executable,'-X','utf8',ROOT/'scripts/download_dataset.py','--output-dir',rawdir])
                dataset = rawdir/'Online Retail.xlsx'
            if digest(dataset) != source_pin['workbook_sha256']: raise ValueError('Workbook differs from operator source identity')
            from prepare_dataset import convert_workbook
            report = convert_workbook(dataset,out/'source/online_retail.csv',out/'conversion.json')
            if report['csv_sha256'] != source_pin['raw_csv_sha256']: raise ValueError('Prepared CSV identity differs; preserve new files and investigate')
            prepare = dict(report,source_sha256=report['csv_sha256'],workbook_sha256=report['source_sha256'],dataset_kind='research_candidate',instructor_approval='pending')
            publish(out/'prepare.json',json_bytes(prepare))
            config = dict(identity,raw_source_sha256=report['csv_sha256'],raw_rows=report['csv_data_rows'],raw_bytes=report['csv_bytes'])
            publish(out/'config.json',json_bytes(config))
            store.complete(stage,prepare,['prepare.json','conversion.json','config.json','source/online_retail.csv'])
        elif stage == 'upload':
            config = json.loads((out/'config.json').read_text(encoding='utf-8'))
            if hdfs_exists(base):raise FileExistsError('HDFS run exists; preserved without ownership changes. Recover a completed stage or use a new run ID.')
            hdfs('create-run','-mkdir','-p',base+'/raw')
            hdfs('owner-new-run','-chown','-R','spark:supergroup',base)
            hdfs('upload-raw','-put','-',base+'/raw/online_retail.csv',stdin_path=out/'source/online_retail.csv')
            # Streaming readback is hashed, never retained as a second raw copy.
            log = out/'logs/upload-readback.bin'
            with log.open('xb') as f:
                r = subprocess.run(compose+['exec','-T','namenode','hdfs','dfs','-cat',base+'/raw/online_retail.csv'],stdout=f,stderr=subprocess.PIPE,cwd=ROOT)
            if r.returncode or digest(log) != config['raw_source_sha256']: raise ValueError('HDFS raw readback differs')
            log.unlink() # Only this invocation's verified temporary raw readback.
            report = dict(uri=base+'/raw/online_retail.csv',sha256=config['raw_source_sha256'],readback=True,bytes=config['raw_bytes'])
            publish(out/'upload.json',json_bytes(report));store.complete(stage,report,['upload.json'],previous)
        elif stage == 'export':
            config = json.loads((out/'config.json').read_text(encoding='utf-8'))
            result = build_bundle(out,config,store)
            bundle = out/'dashboard_bundle'
            for path in sorted(bundle.rglob('*')):
                if path.is_file():
                    rel = path.relative_to(bundle).as_posix()
                    hdfs('bundle-parent','-mkdir','-p',base+'/bundle/'+str(Path(rel).parent).replace('\\','/'))
                    publish_hdfs('bundle-publish',base+'/bundle/'+rel,path)
            hdfs('bundle-complete','-touchz',base+'/bundle/_SUCCESS')
            bundle_files=[p.relative_to(out).as_posix() for p in bundle.rglob('*') if p.is_file()]
            store.complete(stage,result,bundle_files+['operator_trust.json','bundle_validation.json'],previous)
        else:
            config = json.loads((out/'config.json').read_text(encoding='utf-8'))
            remote = '/tmp/'+a.run_id
            report_uri = base+'/reports/'+stage+'.json'
            expected_reports={s:digest(out/(s+'.json')) for s in STAGES[:index] if (out/(s+'.json')).is_file() and s in ['explore','clean','rfm','train','select','profile']}
            execution_config=dict(config,expected_reports=expected_reports)
            execution_path=out/'execution_configs'/(stage+'.json')
            publish(execution_path,json_bytes(execution_config))
            if not a.recover_only:
                call('stage-directory',compose+['exec','-T','spark-master','mkdir','-p',remote])
                call('stage-config',compose+['cp',str(execution_path),'spark-master:'+remote+'/config.json'])
                args = ['--stage',stage,'--config',remote+'/config.json']
                decision = a.selection_file if stage=='select' else a.mapping_file if stage=='profile' else None
                if stage in ['select','profile'] and decision is None:
                    raise ValueError('Explicit --selection-file/--mapping-file required after reviewing this run measurements')
                if decision:
                    publish(out/(stage+'-decision.json'),decision.read_bytes())
                    call('stage-decision',compose+['cp',str(decision.resolve()),'spark-master:'+remote+'/'+stage+'-decision.json'])
                    args += ['--decision',remote+'/'+stage+'-decision.json']
                cmd = compose+['exec','-T','spark-master','/opt/spark/bin/spark-submit','--master','spark://spark-master:7077','--deploy-mode','client']
                for conf in ['spark.driver.host=spark-master','spark.driver.bindAddress=0.0.0.0','spark.driver.memory=768m','spark.executor.memory=2g','spark.executor.cores=2','spark.cores.max=2','spark.sql.shuffle.partitions=8']:
                    cmd += ['--conf',conf]
                helpers = ','.join('/opt/project/jobs/'+n+'.py' for n in ['cleaning','rfm','clustering','segments','reproduction'])
                cmd += ['--py-files',helpers,'/opt/project/jobs/09_reproduce.py']+args
                call('spark-'+stage,cmd)
            report = json.loads(hdfs('read-'+stage,'-cat',report_uri))
            if report['status'] != 'complete' or report['run_id'] != a.run_id or report['source_sha256'] != config['raw_source_sha256']: raise ValueError('Untrusted HDFS stage report')
            # Recover only bounded, hash-authenticated exports; never rerun a completed fit.
            files = ['execution_configs/'+stage+'.json']
            for name, entry in report['files'].items():
                from pipeline_common import safe_relative
                safe_relative(name)
                data = hdfs('export-'+stage,'-cat',entry['uri'])
                import hashlib
                if len(data)!=entry['bytes'] or hashlib.sha256(data).hexdigest()!=entry['sha256']: raise ValueError('HDFS export changed')
                publish(out/'exports'/name,data);files.append('exports/'+name)
            publish(out/(stage+'.json'),json_bytes(report));files.append(stage+'.json')
            stored = dict(report)
            if stage in ['select','profile']:
                stored['selected_model_id'] = report['result']['selected_model_id']
            store.complete(stage,stored,files,previous)
        print('P8_STAGE_COMPLETE='+stage,flush=True)


if __name__=='__main__':
    main()
