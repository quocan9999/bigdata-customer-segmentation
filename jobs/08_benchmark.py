"""Measure sequential P3 ETL on deterministic raw replicas in /bigdata/benchmark."""
import argparse
from datetime import datetime, timezone
import sys
import time

from benchmark import (benchmark_uri, emit, generate_input, run_trial, summarize,
                       validate_run_id, validate_scale, validate_source, write_json)
from cleaning import assert_new_outputs, clean_frames, configure, inspect_csv, read_raw


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('source-uri', 'source-sha256', 'source-run-id', 'run-id'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--scales', nargs='+', type=int, default=[1, 2, 5])
    parser.add_argument('--trials', type=int, default=3)
    parser.add_argument('--input-partitions', type=int, default=8)
    parser.add_argument('--shuffle-partitions', type=int, default=8)
    parser.add_argument('--worker-count', type=int, required=True)
    args = parser.parse_args()
    try:
        validate_source(args.source_uri, args.source_sha256)
        validate_run_id(args.source_run_id)
        benchmark_uri(args.run_id)
        for scale in args.scales:
            validate_scale(scale)
        if len(set(args.scales)) != len(args.scales) or min(args.trials, args.input_partitions, args.shuffle_partitions, args.worker_count) <= 0:
            raise ValueError('unique scales and positive trials/partitions/worker count required')
    except ValueError as exc:
        parser.error(str(exc))
    return args


def main():
    args = arguments()
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName('P8Benchmark-' + args.run_id).getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    configure(spark)
    spark.conf.set('spark.sql.shuffle.partitions', str(args.shuffle_partitions))
    base = benchmark_uri(args.run_id)
    report = dict(schema_version='benchmark-v1', benchmark_run_id=args.run_id,
                  benchmark=True, synthetic=True, dataset_kind='benchmark', purpose='benchmark',
                  source_run_id=args.source_run_id, source_uri=args.source_uri,
                  source_sha256=args.source_sha256.lower(), status='running',
                  application_id=spark.sparkContext.applicationId, spark_version=spark.version,
                  master=spark.sparkContext.master, scales=args.scales, trials_per_scale=args.trials,
                  warmup_trials=1, worker_count=args.worker_count, inputs=[], metrics=[],
                  measured_scope='CSV read + unchanged P3 clean_frames actions + completed Parquet write',
                  separate_scope='source verification, replica generation/write/count, output readback, resource sampling',
                  cache_state='P3 internal per-trial MEMORY_AND_DISK; blocking unpersist and clearCache between trials; OS/HDFS caches not flushed',
                  replication='raw.crossJoin(spark.range(scale)).select(original 8 columns); identifiers unchanged; duplicate rows kept',
                  resource_config={key: spark.sparkContext.getConf().get(key, 'unset') for key in (
                      'spark.driver.memory', 'spark.executor.memory', 'spark.executor.cores', 'spark.cores.max',
                      'spark.default.parallelism', 'spark.dynamicAllocation.enabled')},
                  sql_config={key: spark.conf.get(key) for key in (
                      'spark.sql.shuffle.partitions', 'spark.sql.adaptive.enabled', 'spark.sql.session.timeZone',
                      'spark.sql.ansi.enabled', 'spark.sql.decimalOperations.allowPrecisionLoss')},
                  requested_input_partitions=args.input_partitions,
                  started_at=datetime.now(timezone.utc).isoformat())
    owned = False
    try:
        if not spark.sparkContext.master.startswith('spark://'):
            raise ValueError('benchmark runtime requires the standalone Spark master')
        assert_new_outputs(spark, [base])
        write_json(spark, base + '/claim.json', report)
        owned = True
        checks = spark.sparkContext.binaryFiles(args.source_uri).map(inspect_csv).take(2)
        if len(checks) != 1 or checks[0]['sha256'] != args.source_sha256.lower():
            raise ValueError('live source SHA-256 differs from explicit source identity')
        report['source_preflight'] = checks[0]
        raw = read_raw(spark, args.source_uri)
        started = time.perf_counter()
        annotated, _, baseline = clean_frames(raw)
        try:
            if baseline['raw_count'] != checks[0]['rows']:
                raise ValueError('Spark source count differs from strict CSV preflight')
            report['source_baseline'] = baseline
        finally:
            annotated.unpersist(blocking=True)
            spark.catalog.clearCache()
        report['source_validation_seconds'] = time.perf_counter() - started
        emit('configuration', {k: v for k, v in report.items() if k not in ('metrics', 'inputs')})
        # One warm-up precedes measurements; its generated CSV/output remain isolated evidence.
        warmed_up = False
        for scale in args.scales:
            input_uri = base + '/input/scale-' + str(scale)
            generated = generate_input(spark, raw, scale, input_uri, args.input_partitions)
            generated.update(scale_factor=scale, benchmark=True, synthetic=True,
                             source_run_id=args.source_run_id, source_sha256=args.source_sha256.lower())
            if generated['actual_row_count'] != baseline['raw_count'] * scale:
                raise ValueError('generated actual Spark count differs from deterministic replication')
            report['inputs'].append(generated)
            write_json(spark, base + '/metadata/scale-' + str(scale) + '.json', generated)
            emit('input', generated)
            planned = [(0, True)] if not warmed_up else []
            planned += [(trial, False) for trial in range(1, args.trials + 1)]
            for trial, warmup in planned:
                label = 'warmup' if warmup else 'trial-' + str(trial)
                output_uri = base + '/output/scale-' + str(scale) + '/' + label
                metric = run_trial(spark, input_uri, output_uri, baseline, scale, trial, warmup)
                metric.update(benchmark_run_id=args.run_id, benchmark=True, synthetic=True,
                              source_run_id=args.source_run_id, source_sha256=args.source_sha256.lower(),
                              input_bytes=generated['input_storage']['bytes'],
                              input_file_count=generated['input_storage']['file_count'],
                              input_blocks=generated['input_storage']['blocks'],
                              shuffle_partitions=args.shuffle_partitions, worker_count=args.worker_count,
                              application_id=spark.sparkContext.applicationId,
                              executor_cores=report['resource_config']['spark.executor.cores'],
                              executor_memory=report['resource_config']['spark.executor.memory'],
                              driver_memory=report['resource_config']['spark.driver.memory'])
                report['metrics'].append(metric)
                write_json(spark, base + '/metrics/scale-' + str(scale) + '-' + label + '.json', metric)
                emit('trial', metric)
                if metric['status'] != 'ok':
                    raise RuntimeError('trial failed: ' + metric['failure_reason'])
                warmed_up = True
        after = spark.sparkContext.binaryFiles(args.source_uri).map(inspect_csv).take(2)
        if after != checks:
            raise ValueError('original source changed during benchmark')
        report.update(status='complete', source_unchanged=True, summary=summarize(report['metrics']))
    except Exception as exc:
        report.update(status='failed', failure_reason=type(exc).__name__ + ': ' + str(exc),
                      summary=summarize(report['metrics']))
        raise
    finally:
        report['ended_at'] = datetime.now(timezone.utc).isoformat()
        try:
            if owned:
                write_json(spark, base + '/report.json', report)
        finally:
            emit('report', report)
            spark.stop()


if __name__ == '__main__':
    main()
