"""Run the host-skipped Spark suites sequentially in the pinned P8 image.

These are local[2] unit tests inside the container. Standalone/HDFS integration
is separately evidenced by the reproduction and benchmark applications.
"""
import argparse
import json
from pathlib import Path
import re
import uuid
from pipeline_common import checked_call,json_bytes,publish

ROOT=Path(__file__).resolve().parents[1]
MODULES=['test_cleaning','test_rfm','test_clustering','test_segments','test_benchmark','test_sensitivity']
RUNNER='''import argparse,json,sys,unittest
p=argparse.ArgumentParser();p.add_argument('--module',required=True);a=p.parse_args()
suite=unittest.defaultTestLoader.loadTestsFromName(a.module)
r=unittest.TextTestRunner(verbosity=2).run(suite)
record=dict(module=a.module,discovered=r.testsRun,passed=r.testsRun-len(r.failures)-len(r.errors)-len(r.skipped),failed=len(r.failures),errors=len(r.errors),skipped=len(r.skipped),status='passed' if r.wasSuccessful() else 'failed')
print('SPARK_TEST_RESULT_JSON='+json.dumps(record),flush=True)
sys.exit(0 if r.wasSuccessful() else 1)
'''


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--compose-file',type=Path,default=ROOT/'docker-compose.p8.yml');p.add_argument('--project',default='customer-segmentation-p8')
    p.add_argument('--output-dir',type=Path,required=True);p.add_argument('--modules',nargs='+',choices=MODULES,default=MODULES)
    a=p.parse_args()
    if not re.fullmatch('[a-z0-9][a-z0-9_-]*',a.project):p.error('Safe explicit project required')
    out=a.output_dir.resolve();out.mkdir(parents=True,exist_ok=False)
    compose=['docker','compose','-p',a.project,'-f',str(a.compose_file.resolve())]
    def call(label,argv):return checked_call(out,label,argv,cwd=ROOT)
    remote='/tmp/p8-unit-'+uuid.uuid4().hex[:12]
    call('mkdir',compose+['exec','-T','spark-master','mkdir',remote])
    call('copy-tests',compose+['cp',str(ROOT/'tests'),'spark-master:'+remote+'/tests'])
    call('copy-config',compose+['cp',str(ROOT/'config'),'spark-master:'+remote+'/config'])
    for name in ['jobs','scripts']:
        call('link-'+name,compose+['exec','-T','spark-master','ln','-s','/opt/project/'+name,remote+'/'+name])
    publish(out/'run_tests.py',RUNNER.encode('utf-8'))
    call('copy-runner',compose+['cp',str(out/'run_tests.py'),'spark-master:'+remote+'/run_tests.py'])
    results=[]
    for module in a.modules:
        pythonpath=remote+'/tests:/opt/project/jobs:/opt/project/scripts:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip'
        argv=compose+['exec','-T','-e','PYTHONPATH='+pythonpath,'spark-master','/opt/spark/bin/spark-submit','--master','local[2]','--driver-memory','768m',
                     '--conf','spark.sql.shuffle.partitions=4','--conf','spark.ui.enabled=false','--py-files',','.join('/opt/project/jobs/'+n+'.py' for n in ['cleaning','rfm','clustering','segments','benchmark','sensitivity','reproduction']),
                     remote+'/run_tests.py','--module',module]
        text=call(module,argv).decode('utf-8')
        records=[json.loads(line.split('=',1)[1]) for line in text.splitlines() if line.startswith('SPARK_TEST_RESULT_JSON=')]
        if len(records)!=1 or records[0]['status']!='passed':raise ValueError('Missing successful suite report')
        results.append(records[0]);print(json.dumps(records[0]),flush=True)
        publish(out/(module+'.json'),json_bytes(records[0]))
    publish(out/'summary.json',json_bytes(dict(status='passed',execution='container Spark local[2] unit suites; standalone integration recorded separately',suites=results,
        discovered=sum(r['discovered'] for r in results),passed=sum(r['passed'] for r in results),failed=sum(r['failed']+r['errors'] for r in results),skipped=sum(r['skipped'] for r in results))))


if __name__=='__main__':main()
