"""Run the read-only, zero-fit post-review Spark audit for an explicit P8 ledger."""
import argparse
import json
import os
from pathlib import Path
import sys
from pipeline_common import checked_call,digest,json_bytes,publish,safe_run

ROOT=Path(__file__).resolve().parents[1]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run-dir',type=Path,required=True);p.add_argument('--output-dir',type=Path,required=True)
    p.add_argument('--compose-file',type=Path,default=ROOT/'docker-compose.p8.yml');p.add_argument('--project',default='customer-segmentation-p8')
    p.add_argument('--storage-dir',type=Path);a=p.parse_args()
    source=a.run_dir.resolve();out=a.output_dir.resolve();out.mkdir(parents=True,exist_ok=False)
    config=json.loads((source/'config.json').read_text(encoding='utf-8'));safe_run(config['run_id'])
    config['expected_reports']={s:digest(source/(s+'.json')) for s in ['explore','clean','rfm','train','select','profile']}
    if a.storage_dir:os.environ['P8_STORAGE_DIR']=str(a.storage_dir.resolve())
    publish(out/'config.json',json_bytes(config))
    compose=['docker','compose','-p',a.project,'-f',str(a.compose_file.resolve())]
    def call(label,argv):return checked_call(out,label,argv,cwd=ROOT)
    remote='/tmp/'+config['run_id']+'-audit-config.json'
    call('audit-config',compose+['cp',str(out/'config.json'),'spark-master:'+remote])
    argv=compose+['exec','-T','spark-master','/opt/spark/bin/spark-submit','--master','spark://spark-master:7077']
    for value in ['spark.driver.host=spark-master','spark.driver.bindAddress=0.0.0.0','spark.driver.memory=768m','spark.executor.memory=2g','spark.executor.cores=2','spark.cores.max=2','spark.sql.shuffle.partitions=8']:
        argv+=['--conf',value]
    argv+=['--py-files',','.join('/opt/project/jobs/'+v+'.py' for v in ['cleaning','rfm','clustering','segments','reproduction']),'/opt/project/jobs/11_audit_reproduction.py','--config',remote]
    content=call('audit-spark',argv).decode('utf-8')
    records=[json.loads(line.split('=',1)[1]) for line in content.splitlines() if line.startswith('P8_AUDIT_JSON=')]
    if len(records)!=1 or records[0]['status']!='passed' or records[0]['model_fits']!=0:raise ValueError('Audit did not pass')
    publish(out/'validation.json',json_bytes(records[0]));print(json.dumps(records[0],ensure_ascii=False,indent=2))


if __name__=='__main__':main()
