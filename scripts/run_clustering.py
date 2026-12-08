"""Run one immutable P5 stage on the existing standalone/HDFS cluster.

Run core, inspect its exported measurements, then advanced and final with
explicit decision JSON files. No training is performed by the host Python.
"""
import argparse
import csv
from datetime import datetime,timezone
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'jobs'))
from clustering import P4_FILES,json_text,load_p4_provenance,ACCEPTED_P4_RUN,ACCEPTED_P4_MANIFEST_SHA

def write_export(path,content):
    """Create exclusively; an existing identical export is a read-only success."""
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    try:
        with path.open('xb') as f:f.write(content)
    except FileExistsError:
        existing=path.read_bytes()
        # Legacy Windows text exports use CRLF. Accept only that textual
        # difference for JSON and leave the original bytes/mtime untouched.
        same=existing==content or (path.suffix=='.json' and existing.replace(b'\r\n',b'\n')==content.replace(b'\r\n',b'\n'))
        if not same:raise ValueError('Existing export conflicts; preserved unchanged: '+str(path))

def export_stage(out,stage,run_id,provenance,hdfs):
    metric_base='/bigdata/results/metrics/'+run_id+'/'+stage
    hdfs('report-committed','dfs','-test','-e',metric_base+'/report/_SUCCESS')
    _,path=hdfs('report-read','dfs','-cat',metric_base+'/report/part-*')
    report=json.loads(path.read_text(encoding='utf-8'))
    statuses={'core':{'core_experiments_complete'},'advanced':{'advanced_experiments_complete','advanced_partial'},'final':{'complete'}}
    if (report['run_id']!=run_id or report['stage']!=stage or report['status'] not in statuses[stage] or
            report['source']['metadata_sha256']!=provenance['metadata_sha256'] or report['source_unchanged'] is not True):
        raise ValueError('Completed HDFS report/source identity mismatch')
    def json_export(name,data):
        write_export(out/name,(json.dumps(data,ensure_ascii=False,indent=2)+'\n').encode('utf-8'))
    json_export(stage+'_report.json',report)
    if stage=='final':
        json_export('advanced_report.json',report['advanced_report'])
        for name in ('all_metrics','model_selection','cluster_profiles','stability'):
            _,path=hdfs(name+'-read','dfs','-cat',metric_base+'/'+name+'/part-*')
            json_export('model_metrics.json' if name=='all_metrics' else name+'.json',json.loads(path.read_text(encoding='utf-8')))
        _,path=hdfs('prediction-csv-read','dfs','-cat','/bigdata/results/exports/'+run_id+'/customer_segments/part-*')
        write_export(out/'customer_segments.csv',path.read_bytes())
        json_export('validation.json',report)
    rows=report['model_metrics'];fields=list(dict.fromkeys(k for row in rows for k in row))
    content=io.StringIO(newline='');writer=csv.DictWriter(content,fieldnames=fields);writer.writeheader()
    for row in rows:writer.writerow({k:json_text(v) if isinstance(v,(list,dict)) else v for k,v in row.items()})
    write_export(out/('model_metrics.csv' if stage=='final' else stage+'_metrics.csv'),content.getvalue().encode('utf-8'))
    print('P5_HOST_STAGE_EXPORTED='+stage+'; status='+report['status'],flush=True)
    return report

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--stage',choices=('core','advanced','final'),required=True)
    p.add_argument('--run-id',required=True)
    p.add_argument('--source-dir',type=Path,required=True)
    p.add_argument('--raw-source-sha256',required=True)
    p.add_argument('--decision-file',type=Path)
    p.add_argument('--export-only',action='store_true',help='Read completed HDFS stage; never submit Spark or claim a run')
    p.add_argument('--export-dir',type=Path,help='Optional recovery directory; existing files must match exactly')
    a=p.parse_args()
    import re
    if not re.fullmatch(r'p5-[A-Za-z0-9._-]{1,80}',a.run_id):p.error('Safe P5 ID required')
    if not a.export_only and a.stage!='core' and not a.decision_file:p.error('Decision JSON required')
    if a.export_dir and not a.export_only:p.error('export-dir is for read-only export recovery')
    source=a.source_dir.resolve();source_hash=ACCEPTED_P4_MANIFEST_SHA
    provenance=load_p4_provenance(source,ACCEPTED_P4_RUN,a.raw_source_sha256,source_hash)
    out=a.export_dir.resolve() if a.export_dir else ROOT/'outputs'/a.run_id
    (out/'logs').mkdir(parents=True,exist_ok=True)
    invocation=a.stage+'-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')
    counter=0

    def command(label,argv,check=True):
        nonlocal counter
        counter+=1;prefix=invocation+'-'+str(counter).zfill(2)+'-'+label
        stdout=out/'logs'/(prefix+'.stdout.txt');stderr=out/'logs'/(prefix+'.stderr.txt')
        started=datetime.now(timezone.utc).isoformat()
        with stdout.open('xb') as so,stderr.open('xb') as se:
            r=subprocess.run(argv,cwd=ROOT,stdout=so,stderr=se)
        entry=dict(argv=argv,started_at=started,finished_at=datetime.now(timezone.utc).isoformat(),exit_code=r.returncode,
                   stdout=stdout.relative_to(out).as_posix(),stderr=stderr.relative_to(out).as_posix())
        with (out/'commands.jsonl').open('a',encoding='utf-8') as f:f.write(json_text(entry)+'\n')
        print(json_text(entry),flush=True)
        if check and r.returncode:raise RuntimeError('Command failed; evidence retained: '+prefix)
        return r.returncode,stdout

    def hdfs(label,*argv,check=True):
        return command(label,['docker','compose','exec','-T','namenode','hdfs',*argv],check)

    if a.export_only:
        export_stage(out,a.stage,a.run_id,provenance,hdfs)
        return

    metadata=out/'source_p4_metadata'
    for name in P4_FILES:
        dst=metadata/name;dst.parent.mkdir(parents=True,exist_ok=True)
        if dst.exists():
            if dst.read_bytes()!=(source/name).read_bytes():raise ValueError('Staged source metadata changed')
        else:shutil.copyfile(source/name,dst)
    if a.stage=='core':
        for parent in ('/bigdata/models','/bigdata/results/customer_segments'):
            exists,_=hdfs('parent-test','dfs','-test','-e',parent,check=False)
            if exists:
                hdfs('parent-mkdir','dfs','-mkdir',parent);hdfs('parent-own-new','dfs','-chown','spark',parent)
        for kind in ('metrics','exports'):
            path='/bigdata/results/'+kind+'/'+a.run_id
            exists,_=hdfs('run-test','dfs','-test','-e',path,check=False)
            if exists:
                hdfs('run-mkdir','dfs','-mkdir',path);hdfs('run-own-new','dfs','-chown','spark',path)
    remote='/tmp/'+a.run_id+'-'+invocation
    command('metadata-copy',['docker','compose','cp',str(metadata),'spark-master:'+remote])
    args=['--run-id',a.run_id,'--source-run-id',provenance['source_run_id'],'--source-metadata-dir',remote,
          '--source-manifest-sha256',source_hash,'--raw-source-sha256',a.raw_source_sha256]
    if a.decision_file:
        decision=out/(invocation+'-decision.json');shutil.copyfile(a.decision_file,decision)
        remote_decision=remote+'-decision.json'
        command('decision-copy',['docker','compose','cp',str(decision),'spark-master:'+remote_decision])
        args+=['--decision-file',remote_decision]
    job='05_compare_models.py' if a.stage=='final' else '04_train_kmeans.py'
    if a.stage!='final':args+=['--stage',a.stage]
    py_path='/tmp/bigdata-ml-py38:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip'
    argv=['docker','compose','exec','-T','-e','PYTHONPATH='+py_path,'spark-master','/opt/spark/bin/spark-submit',
          '--master','spark://spark-master:7077','--deploy-mode','client']
    for conf in ('spark.driver.host=spark-master','spark.driver.bindAddress=0.0.0.0','spark.driver.memory=768m',
                 'spark.executor.memory=2g','spark.executor.cores=2','spark.cores.max=2',
                 'spark.executorEnv.PYTHONPATH='+py_path,'spark.sql.shuffle.partitions=8'):
        argv+=['--conf',conf]
    argv+=['--py-files','/opt/project/jobs/clustering.py,/opt/project/jobs/rfm.py,/opt/project/jobs/cleaning.py',
           '/opt/project/jobs/'+job,*args]
    stop=threading.Event()

    def monitor():
        with (out/(invocation+'-resources.jsonl')).open('x',encoding='utf-8') as f:
            while not stop.is_set():
                r=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}'],capture_output=True,text=True,cwd=ROOT)
                f.write(json_text(dict(observed_at=datetime.now(timezone.utc).isoformat(),argv=['docker','stats','--no-stream','--format','{{json .}}'],
                                       exit_code=r.returncode,stdout=r.stdout,stderr=r.stderr))+'\n');f.flush()
                stop.wait(5)
    thread=threading.Thread(target=monitor,daemon=True);thread.start()
    try:command('spark-submit',argv)
    finally:stop.set();thread.join(timeout=15)
    export_stage(out,a.stage,a.run_id,provenance,hdfs)

if __name__=='__main__':main()
