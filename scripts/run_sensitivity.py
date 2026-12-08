"""Run isolated sequential sensitivity on explicitly pinned Spark/HDFS artifacts.

All source SHA arguments are required for experiments. Directory hashes use
sensitivity.local_tree_sha256/tree_sha256. --inspect-inputs-only describes live
hashes without fitting and saves its own immutable run; inspect those identities
before pinning them for a separate experiment run.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'jobs'))
import sensitivity as A
from run_benchmark import json_file, write_csv, ensure_hdfs_parent


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('compose-file', 'project', 'run-id'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    for name in A.INPUT_NAMES:
        parser.add_argument('--' + name.replace('_', '-') + '-uri', required=True)
        parser.add_argument('--' + name.replace('_', '-') + '-sha256')
    parser.add_argument('--max-iters', nargs='+', type=int, default=[30, 60, 100])
    parser.add_argument('--scenario-max-iter', type=int, default=30)
    parser.add_argument('--skip-duplicate-fit', action='store_true')
    parser.add_argument('--outlier', action='store_true')
    parser.add_argument('--inspect-inputs-only', action='store_true')
    parser.add_argument('--executor-cores', type=int, default=2)
    parser.add_argument('--executor-memory', default='2g')
    parser.add_argument('--driver-memory', default='768m')
    args = parser.parse_args()
    try:
        A.sensitivity_uri(args.run_id)
        for name in A.INPUT_NAMES:
            A.validate_input_uri(getattr(args, name + '_uri'))
            value = getattr(args, name + '_sha256')
            if value is None and not args.inspect_inputs_only:
                raise ValueError('explicit SHA-256 required for ' + name)
            if value is not None and not re.fullmatch(r'[0-9a-fA-F]{64}', value):
                raise ValueError('invalid SHA-256 for ' + name)
        for value in args.max_iters + [args.scenario_max_iter]:
            A.validate_max_iter(value)
        if len(set(args.max_iters)) != len(args.max_iters):
            raise ValueError('unique maxIter settings required')
        if not Path(args.compose_file).is_file() or not re.fullmatch(r'[a-z0-9][a-z0-9_-]*', args.project):
            raise ValueError('explicit existing Compose file and safe project required')
        if args.executor_cores <= 0:
            raise ValueError('executor cores must be positive')
        for memory in (args.driver_memory, args.executor_memory):
            if not re.fullmatch(r'[1-9][0-9]*[mgMG]', memory):
                raise ValueError('memory must be a positive integer followed by m/g')
    except ValueError as exc:
        parser.error(str(exc))
    return args


def main():
    args = arguments()
    out = args.output_dir
    out.mkdir(parents=True, exist_ok=False)
    compose = ['docker', 'compose', '-p', args.project, '-f', str(Path(args.compose_file).resolve())]
    invocation = dict(argv=sys.argv, sensitivity_run_id=args.run_id, sensitivity=True,
                      status='running', exit_code=None, started_at=datetime.now(timezone.utc).isoformat(),
                      source_uris={name: getattr(args, name + '_uri') for name in A.INPUT_NAMES},
                      expected_source_sha256={name: getattr(args, name + '_sha256') for name in A.INPUT_NAMES})
    json_file(out / 'claim.json', invocation)
    events = []
    code = 1
    try:
        def inspect(name, command):
            result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=60)
            json_file(out / (name + '.json'), dict(argv=command, exit_code=result.returncode,
                                                  stdout=result.stdout, stderr=result.stderr))
            if result.returncode:
                raise RuntimeError(name + ' failed: ' + result.stderr)
            return result.stdout
        workers = inspect('worker-container-ids', compose + ['ps', '-q', 'spark-worker']).split()
        if not workers:
            raise RuntimeError('explicit Compose project has no running spark-worker')
        inspect('compose-config', compose + ['config'])
        ensure_hdfs_parent(compose,out,'sensitivity')
        command = compose + ['exec', '-T', 'spark-master', '/opt/spark/bin/spark-submit',
                             '--master', 'spark://spark-master:7077', '--driver-memory', args.driver_memory,
                             '--executor-memory', args.executor_memory, '--executor-cores', str(args.executor_cores),
                             '--conf', 'spark.cores.max=' + str(args.executor_cores * len(workers)),
                             '--conf', 'spark.dynamicAllocation.enabled=false',
                             '--conf', 'spark.sql.adaptive.enabled=false',
                             '--py-files', ','.join('/opt/project/jobs/' + name for name in
                                                   ('cleaning.py', 'rfm.py', 'clustering.py', 'segments.py', 'sensitivity.py')),
                             '/opt/project/jobs/10_sensitivity.py', '--run-id', args.run_id,
                             '--scenario-max-iter', str(args.scenario_max_iter)]
        for name in A.INPUT_NAMES:
            command += ['--' + name.replace('_', '-') + '-uri', getattr(args, name + '_uri')]
            value = getattr(args, name + '_sha256')
            if value:
                command += ['--' + name.replace('_', '-') + '-sha256', value]
        for flag in ('skip_duplicate_fit', 'outlier', 'inspect_inputs_only'):
            if getattr(args, flag):
                command += ['--' + flag.replace('_', '-')]
        command += ['--max-iters'] + [str(value) for value in args.max_iters]
        invocation['spark_submit_argv'] = command
        json_file(out / 'command.json', dict(argv=command, host_argv=sys.argv))
        with (out / 'spark-submit.stdout.log').open('x', encoding='utf-8') as stdout, \
                (out / 'spark-submit.stderr.log').open('x', encoding='utf-8') as stderr:
            process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=stderr,
                                       text=True, encoding='utf-8', errors='replace', bufsize=1)
            for line in process.stdout:
                stdout.write(line)
                stdout.flush()
                if line.startswith(A.EVENT_PREFIX):
                    event = json.loads(line[len(A.EVENT_PREFIX):])
                    events.append(event)
                    if event['kind'] == 'metric':
                        metric = event['payload']
                        print('{}: status={} maxIter={} actualIter={} silhouette={} ARI={}'.format(
                            metric['scenario'], metric['status'], metric.get('configured_max_iter'), metric.get('actual_num_iter'),
                            metric.get('silhouette'), metric.get('ari_vs_historical')), flush=True)
                    else:
                        print('Sensitivity event: ' + event['kind'], flush=True)
            code = process.wait()
        invocation['status'] = 'complete' if code == 0 else 'failed'
    except Exception as exc:
        code = code or 1
        invocation.update(status='failed', failure_reason=type(exc).__name__ + ': ' + str(exc))
    finally:
        reports = [event['payload'] for event in events if event['kind'] == 'report']
        report = reports[-1] if reports else None
        expected_status = 'inputs_described' if args.inspect_inputs_only else 'complete'
        if invocation['status'] == 'complete' and (not report or report['status'] != expected_status):
            code = 1
            invocation.update(status='failed', failure_reason='Spark exited without the expected complete sensitivity report')
        json_file(out / 'events.json', events)
        json_file(out / 'sensitivity_report.json', report)
        identities = [event['payload'] for event in events if event['kind'] == 'input_identities']
        json_file(out / 'input_identities.json', identities[-1] if identities else None)
        metrics = [event['payload'] for event in events if event['kind'] == 'metric']
        write_csv(out / 'sensitivity_metrics.csv', metrics)
        for name in ('duplicate_statistics', 'outlier_statistics'):
            values = [event['payload'] for event in events if event['kind'] == name]
            if values:
                json_file(out / (name + '.json'), values[-1])
        invocation.update(exit_code=code, ended_at=datetime.now(timezone.utc).isoformat(), hdfs_uri=A.sensitivity_uri(args.run_id))
        json_file(out / 'runner_report.json', invocation)
        print(json.dumps(invocation, ensure_ascii=False, indent=2), flush=True)
    return code


if __name__ == '__main__':
    raise SystemExit(main())
