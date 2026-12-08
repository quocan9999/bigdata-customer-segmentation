"""Run one immutable sequential Spark benchmark and sample its Compose project.

The output directory must not exist. This script never starts/builds containers or
changes resource limits. Docker statistics are sampled observations, not exact peaks.
"""
import argparse
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]


def ensure_hdfs_parent(compose, out, purpose):
    """Create/own only a new dedicated experiment parent, never change /bigdata."""
    if purpose not in ('benchmark','sensitivity'):
        raise ValueError('Unsupported isolated namespace')
    parent='/bigdata/'+purpose
    prefix=compose+['exec','-T','namenode','hdfs','dfs']
    test=subprocess.run(prefix+['-test','-e',parent],capture_output=True,text=True,cwd=ROOT)
    json_file(out/'namespace-test.json',dict(argv=prefix+['-test','-e',parent],exit_code=test.returncode,expected_exit=[0,1],stdout=test.stdout,stderr=test.stderr))
    if test.returncode not in (0,1):raise RuntimeError('HDFS namespace check failed')
    if test.returncode==1:
        for label,args in [('create',['-mkdir',parent]),('owner',['-chown','spark:supergroup',parent])]:
            r=subprocess.run(prefix+args,capture_output=True,text=True,cwd=ROOT)
            json_file(out/('namespace-'+label+'.json'),dict(argv=prefix+args,exit_code=r.returncode,stdout=r.stdout,stderr=r.stderr))
            if r.returncode:raise RuntimeError('HDFS namespace initialization failed')
sys.path.insert(0, str(ROOT / 'jobs'))
from benchmark import (EVENT_PREFIX, benchmark_uri, summarize, validate_run_id,
                       validate_scale, validate_source)


def memory_bytes(text):
    match = re.fullmatch(r'\s*([0-9.]+)\s*(B|kB|KB|KiB|MB|MiB|GB|GiB|TB|TiB)\s*', text)
    if not match:
        raise ValueError('unrecognized Docker memory unit: ' + text)
    units = {'B': 1, 'kB': 1000, 'KB': 1000, 'KiB': 1024, 'MB': 1000 ** 2,
             'MiB': 1024 ** 2, 'GB': 1000 ** 3, 'GiB': 1024 ** 3,
             'TB': 1000 ** 4, 'TiB': 1024 ** 4}
    return round(float(match[1]) * units[match[2]])


def attach_observations(rows, samples):
    for row in rows:
        observed = []
        for sample in samples:
            if not row.get('etl_started_unix', float('inf')) <= sample['observed_unix'] <= row.get('etl_ended_unix', -float('inf')):
                continue
            containers = sample.get('containers', [])
            try:
                if containers:
                    observed.append((sum(float(c['CPUPerc'].rstrip('%')) for c in containers),
                                     sum(memory_bytes(c['MemUsage'].split('/')[0].strip()) for c in containers)))
            except (KeyError, TypeError, ValueError):
                continue
        row.update(resource_sample_interval_seconds=5, resource_sample_count=len(observed),
                   observed_cpu_percent_max_sum=max((v[0] for v in observed), default=None),
                   observed_ram_bytes_max_sum=max((v[1] for v in observed), default=None),
                   resource_observation_note='5-second samples summed across this Compose project containers during ETL; observed maximum, not exact peak; Docker stats duration adds sampling jitter')


def json_file(path, value):
    with path.open('x', encoding='utf-8') as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write('\n')


def write_csv(path, rows):
    fields = list(dict.fromkeys(key for row in rows for key in row))
    if not fields:
        fields = ['benchmark_run_id', 'scale_factor', 'trial', 'status', 'failure_reason']
    with path.open('x', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False, sort_keys=True) if isinstance(v, (dict, list)) else v
                             for k, v in row.items()})


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('compose-file', 'project', 'source-uri', 'source-sha256', 'source-run-id', 'run-id'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--scales', nargs='+', type=int, default=[1, 2, 5])
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--input-partitions', type=int, default=8)
    parser.add_argument('--shuffle-partitions', type=int, default=8)
    parser.add_argument('--executor-cores', type=int, default=2)
    parser.add_argument('--executor-memory', default='2g')
    parser.add_argument('--driver-memory', default='768m')
    args = parser.parse_args()
    try:
        validate_source(args.source_uri, args.source_sha256)
        validate_run_id(args.source_run_id)
        benchmark_uri(args.run_id)
        for scale in args.scales:
            validate_scale(scale)
        if len(set(args.scales)) != len(args.scales) or min(args.trials, args.input_partitions, args.shuffle_partitions, args.executor_cores) <= 0:
            raise ValueError('unique scales and positive trials/partitions/cores required')
        if not Path(args.compose_file).is_file():
            raise ValueError('explicit Compose file does not exist')
        if not re.fullmatch(r'[a-z0-9][a-z0-9_-]*', args.project):
            raise ValueError('unsafe Compose project name')
        for value in (args.executor_memory, args.driver_memory):
            if not re.fullmatch(r'[1-9][0-9]*[mgMG]', value):
                raise ValueError('memory must have a positive integer m/g value')
    except ValueError as exc:
        parser.error(str(exc))
    return args


def main():
    args = arguments()
    out = args.output_dir
    out.mkdir(parents=True, exist_ok=False)
    compose = ['docker', 'compose', '-p', args.project, '-f', str(Path(args.compose_file).resolve())]
    invocation = dict(argv=sys.argv, benchmark_run_id=args.run_id, benchmark=True, synthetic=True,
                      source_uri=args.source_uri, source_sha256=args.source_sha256.lower(),
                      resource_sample_interval_seconds=5, started_at=datetime.now(timezone.utc).isoformat(),
                      status='running', exit_code=None)
    json_file(out / 'claim.json', invocation)
    events, samples = [], []
    stop = threading.Event()
    thread = None
    exit_code = 1
    try:
        def inspect(name, command):
            result = subprocess.run(command, capture_output=True, text=True, cwd=ROOT, timeout=60)
            json_file(out / (name + '.json'), dict(argv=command, exit_code=result.returncode,
                                                  stdout=result.stdout, stderr=result.stderr))
            if result.returncode:
                raise RuntimeError(name + ' failed: ' + result.stderr)
            return result.stdout
        container_ids = inspect('project-container-ids', compose + ['ps', '-q']).split()
        workers = inspect('worker-container-ids', compose + ['ps', '-q', 'spark-worker']).split()
        if not container_ids or not workers:
            raise RuntimeError('explicit Compose project needs running containers and spark-worker')
        inspect('compose-config', compose + ['config'])
        ensure_hdfs_parent(compose,out,'benchmark')
        command = compose + ['exec', '-T', 'spark-master', '/opt/spark/bin/spark-submit',
                             '--master', 'spark://spark-master:7077', '--driver-memory', args.driver_memory,
                             '--executor-memory', args.executor_memory, '--executor-cores', str(args.executor_cores),
                             '--conf', 'spark.cores.max=' + str(args.executor_cores * len(workers)),
                             '--conf', 'spark.dynamicAllocation.enabled=false',
                             '--conf', 'spark.sql.adaptive.enabled=false',
                             '--py-files', '/opt/project/jobs/cleaning.py,/opt/project/jobs/benchmark.py',
                             '/opt/project/jobs/08_benchmark.py', '--run-id', args.run_id,
                             '--source-run-id', args.source_run_id, '--source-uri', args.source_uri,
                             '--source-sha256', args.source_sha256, '--worker-count', str(len(workers)),
                             '--trials', str(args.trials), '--input-partitions', str(args.input_partitions),
                             '--shuffle-partitions', str(args.shuffle_partitions), '--scales'] + [str(s) for s in args.scales]
        invocation['spark_submit_argv'] = command
        json_file(out / 'command.json', dict(argv=command, host_argv=sys.argv))

        def monitor():
            with (out / 'resource_samples.jsonl').open('x', encoding='utf-8') as handle:
                while not stop.is_set():
                    sample_started = time.time()
                    sample = dict(observed_unix=sample_started, containers=[])
                    try:
                        result = subprocess.run(['docker', 'stats', '--no-stream', '--format', '{{json .}}'] + container_ids,
                                                capture_output=True, text=True, timeout=20)
                        sample.update(observed_unix=time.time(), exit_code=result.returncode,
                                      stderr=result.stderr, stdout=result.stdout)
                        if not result.returncode:
                            sample['containers'] = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
                    except Exception as exc:
                        sample['failure_reason'] = type(exc).__name__ + ': ' + str(exc)
                    samples.append(sample)
                    handle.write(json.dumps(sample, ensure_ascii=False) + '\n')
                    handle.flush()
                    # A sample starts every approximately five seconds, including docker stats latency.
                    stop.wait(max(0.1, 5 - (time.time() - sample_started)))

        thread = threading.Thread(target=monitor, daemon=True)
        thread.start()
        with (out / 'spark-submit.stdout.log').open('x', encoding='utf-8') as stdout, \
                (out / 'spark-submit.stderr.log').open('x', encoding='utf-8') as stderr:
            process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=stderr,
                                       text=True, encoding='utf-8', errors='replace', bufsize=1)
            for line in process.stdout:
                stdout.write(line)
                stdout.flush()
                if line.startswith(EVENT_PREFIX):
                    event = json.loads(line[len(EVENT_PREFIX):])
                    events.append(event)
                    if event['kind'] == 'trial':
                        metric = event['payload']
                        print('scale={} trial={} warmup={} status={} ETL={}s'.format(
                            metric['scale_factor'], metric['trial'], metric['warmup'], metric['status'], metric['elapsed_seconds']), flush=True)
            exit_code = process.wait()
        invocation['status'] = 'complete' if exit_code == 0 else 'failed'
    except Exception as exc:
        exit_code = exit_code or 1
        invocation.update(status='failed', failure_reason=type(exc).__name__ + ': ' + str(exc))
    finally:
        stop.set()
        if thread:
            thread.join(timeout=25)
        metrics = [event['payload'] for event in events if event['kind'] == 'trial']
        attach_observations(metrics, samples)
        reports = [event['payload'] for event in events if event['kind'] == 'report']
        report = reports[-1] if reports else None
        if invocation['status'] == 'complete' and (not report or report['status'] != 'complete'):
            invocation.update(status='failed', failure_reason='Spark exited without a complete benchmark report')
            exit_code = 1
        summary = summarize(metrics)
        for row in summary:
            trials = [m for m in metrics if m['scale_factor'] == row['scale_factor'] and not m['warmup']]
            row['observed_ram_bytes_max_sum'] = max((m['observed_ram_bytes_max_sum'] for m in trials if m['observed_ram_bytes_max_sum'] is not None), default=None)
            row['observed_cpu_percent_max_sum'] = max((m['observed_cpu_percent_max_sum'] for m in trials if m['observed_cpu_percent_max_sum'] is not None), default=None)
        json_file(out / 'events.json', events)
        json_file(out / 'benchmark_report.json', report)
        write_csv(out / 'benchmark_metrics.csv', metrics)
        write_csv(out / 'benchmark_summary.csv', summary)
        invocation.update(exit_code=exit_code, ended_at=datetime.now(timezone.utc).isoformat(),
                          resource_observation_note='Project-scoped five-second Docker samples; sampled maximum is not exact peak RAM/CPU',
                          hdfs_uri=benchmark_uri(args.run_id))
        json_file(out / 'runner_report.json', invocation)
        print(json.dumps(invocation, ensure_ascii=False, indent=2), flush=True)
    return exit_code


if __name__ == '__main__':
    raise SystemExit(main())
