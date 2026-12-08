"""Sequential P6 orchestration and immutable, read-only export recovery."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import tempfile
import time
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'jobs'),str(ROOT/'scripts')]
import segments as S
from verify_dashboard_bundle import verify_bundle,write_export

class Recorder:
    def __init__(self,out):
        self.out=out
        self.invocation_id=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:12]
        self.log=out/'logs'/self.invocation_id;self.log.mkdir(parents=True,exist_ok=False)
    def call(self,label,argv,expect=0):
        start=datetime.now(timezone.utc).isoformat()
        stdout=self.log/(label+'.stdout.txt');stderr=self.log/(label+'.stderr.txt')
        with stdout.open('xb') as o,stderr.open('xb') as e:r=subprocess.run(argv,cwd=ROOT,stdout=o,stderr=e)
        record=dict(argv=argv,started_at=start,finished_at=datetime.now(timezone.utc).isoformat(),exit_code=r.returncode,expected_exit=expect,stdout=str(stdout.relative_to(self.out)),stderr=str(stderr.relative_to(self.out)))
        with (self.out/'commands.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(record)+'\n')
        print(label,'exit',r.returncode,flush=True)
        if r.returncode!=expect:raise RuntimeError('Command failed '+label+': '+stderr.read_text(encoding='utf-8',errors='replace')[-2500:])
        return stdout.read_bytes()

def monitor(out,stop):
    with (out/'docker_stats.jsonl').open('x',encoding='utf-8') as f:
        while not stop.is_set():
            argv=['docker','stats','--no-stream','--format','{{json .}}']
            r=subprocess.run(argv,capture_output=True,text=True,cwd=ROOT)
            f.write(json.dumps(dict(observed_at=datetime.now(timezone.utc).isoformat(),argv=argv,exit_code=r.returncode,stdout=r.stdout,stderr=r.stderr))+'\n');f.flush();stop.wait(5)

def fetch(rec,uri,dest,label):
    data=rec.call(label,['docker','compose','exec','-T','namenode','hdfs','dfs','-cat',uri])
    write_export(dest,data);return data

def export_bundle(rec,out,run,prefix='export'):
    base='hdfs://namenode:8020/bigdata/results/exports/'+run+'/bundle'
    rec.call(prefix+'-success',['docker','compose','exec','-T','namenode','hdfs','dfs','-test','-e',base+'/_SUCCESS'])
    b=rec.call(prefix+'-manifest',['docker','compose','exec','-T','namenode','hdfs','dfs','-cat',base+'/manifest.json']);manifest=json.loads(b)
    S.require(manifest['run_id']==run and manifest['status']=='complete','HDFS export not complete')
    folder=out/'dashboard_bundle'
    with tempfile.TemporaryDirectory(prefix='.p6-download-',dir=out) as temporary:
        staging=Path(temporary)
        for i,name in enumerate(manifest['files']):
            S.require(not Path(name).is_absolute() and '..' not in Path(name).parts and '\\' not in name and ':' not in name,'Unsafe export path')
            data=rec.call(prefix+'-file-'+str(i),['docker','compose','exec','-T','namenode','hdfs','dfs','-cat',base+'/'+name])
            e=manifest['files'][name];S.require(S.sha(data)==e['sha256'] and len(data)==e['bytes'],'HDFS file hash mismatch')
            write_export(staging/name,data)
        write_export(staging/'manifest.json',b)
        result=verify_bundle(staging)
        # Check every existing file before publishing any new file. Recovery
        # preserves valid bytes/mtime, including on interruption or conflicts.
        for name in list(manifest['files'])+['manifest.json']:
            dest=folder/name
            if dest.exists():S.require(dest.read_bytes()==(staging/name).read_bytes(),'Existing export differs; preserved: '+str(dest))
        for name in manifest['files']:write_export(folder/name,(staging/name).read_bytes())
        write_export(folder/'manifest.json',b)
    write_export(out/(prefix+'-validation.json'),S.json_text(result).encode('utf-8'))
    print(json.dumps(result,ensure_ascii=False),flush=True)

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--run-id',required=True);parser.add_argument('--stage',choices=['all','analyze','export'],default='all');parser.add_argument('--export-only',action='store_true');parser.add_argument('--export-dir',type=Path)
    a=parser.parse_args();S.require(__import__('re').fullmatch('p6-[A-Za-z0-9-]+',a.run_id) is not None,'Invalid run ID')
    out=(a.export_dir or ROOT/'outputs'/a.run_id);out.mkdir(parents=True,exist_ok=True);rec=Recorder(out)
    if a.export_only:
        export_bundle(rec,out,a.run_id,'recovery');return
    source=S.load_sources(ROOT/'outputs');metadata=out/'source_metadata'
    for phase,record in source['sources'].items():
        for name in [record['manifest_file']]+S.SOURCE_FILES[phase]:
            write_export(metadata/record['run_id']/name,(Path(source['folders'][phase])/name).read_bytes())
    commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT).decode().strip()
    write_export(metadata/'p5_commit.txt',S.ACCEPTED_P5_COMMIT.encode('utf-8'))
    write_export(metadata/'execution_checkout.txt',commit.encode('utf-8'))
    mapping=ROOT/'config/segment_strategies_p5.json';write_export(out/'mapping.json',mapping.read_bytes())
    write_export(out/'source_provenance.json',S.json_text(source).encode('utf-8'))
    container='/tmp/'+a.run_id
    rec.call('10-create-staging',['docker','compose','exec','-T','spark-master','mkdir','-p',container])
    rec.call('11-stage-metadata',['docker','compose','cp',str(metadata),'spark-master:'+container+'/source_metadata'])
    rec.call('12-stage-mapping',['docker','compose','cp',str(mapping),'spark-master:'+container+'/mapping.json'])
    rec.call('13-stage-verifier',['docker','compose','cp',str(ROOT/'scripts/verify_dashboard_bundle.py'),'spark-master:'+container+'/verify_dashboard_bundle.py'])
    rec.call('13-source-fsck',['docker','compose','exec','-T','namenode','hdfs','fsck',source['input_uri'],'-files','-blocks','-locations'])
    # Only new namespace parents can be created/chowned. Existing parents are read as-is.
    for i,parent in enumerate(['/bigdata/results/segment_profiles','/bigdata/results/segment_strategies','/bigdata/results/exports']):
        exists=subprocess.run(['docker','compose','exec','-T','namenode','hdfs','dfs','-test','-e',parent],cwd=ROOT)
        if exists.returncode:
            rec.call('14-mkdir-'+str(i),['docker','compose','exec','-T','namenode','hdfs','dfs','-mkdir','-p',parent])
            rec.call('14-owner-'+str(i),['docker','compose','exec','-T','namenode','hdfs','dfs','-chown','spark:supergroup',parent])
    for i,parent in enumerate(['/bigdata/results/metrics/'+a.run_id,'/bigdata/results/exports/'+a.run_id]):
        exists=subprocess.run(['docker','compose','exec','-T','namenode','hdfs','dfs','-test','-e',parent],cwd=ROOT)
        if exists.returncode:
            rec.call('14-run-mkdir-'+str(i),['docker','compose','exec','-T','namenode','hdfs','dfs','-mkdir',parent])
            rec.call('14-run-owner-'+str(i),['docker','compose','exec','-T','namenode','hdfs','dfs','-chown','spark:supergroup',parent])
    stats=out/'resources'/rec.invocation_id;stats.mkdir(parents=True,exist_ok=False)
    stop=threading.Event();thread=threading.Thread(target=monitor,args=(stats,stop),daemon=True);thread.start()
    try:
        py='/tmp/bigdata-ml-py38:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip'
        helpers=','.join(['/opt/project/jobs/'+x for x in ['segments.py','clustering.py','rfm.py','cleaning.py']]+[container+'/verify_dashboard_bundle.py'])
        for stage,job,label in [('analyze','06_analyze_segments.py','15-analyze'),('export','07_export_results.py','16-export')]:
            if a.stage not in ['all',stage]:continue
            argv=['docker','compose','exec','-T','-e','PYTHONPATH='+py,'spark-master','/opt/spark/bin/spark-submit','--master','spark://spark-master:7077','--deploy-mode','client']
            for key,value in [('spark.driver.host','spark-master'),('spark.driver.bindAddress','0.0.0.0'),('spark.driver.memory','768m'),('spark.executor.memory','2g'),('spark.executor.cores','2'),('spark.cores.max','2'),('spark.executorEnv.PYTHONPATH',py)]:argv+=['--conf',key+'='+value]
            argv+=['--py-files',helpers,'/opt/project/jobs/'+job,'--run-id',a.run_id,'--source-root',container+'/source_metadata','--mapping',container+'/mapping.json']
            rec.call(label,argv)
            fetch(rec,'hdfs://namenode:8020/bigdata/results/metrics/'+a.run_id+'/'+('analysis.json' if stage=='analyze' else 'export.json'),out/(stage+'.json'),label+'-report')
    finally:stop.set();thread.join(timeout=15)
    if a.stage in ['all','export']:export_bundle(rec,out,a.run_id)

if __name__=='__main__':main()
