"""Isolated, immutable P8 ETL benchmark helpers; never a research data source."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import json
import math
import re
import statistics
import time
from urllib.parse import urlsplit

from cleaning import COLUMNS, assert_new_outputs, clean_frames, clean_summary, read_raw

EVENT_PREFIX = 'BENCHMARK_EVENT_JSON: '


def validate_scale(scale):
    if type(scale) is not int or not 1 <= scale <= 10:
        raise ValueError('scale factor must be an integer from 1 to 10')
    return scale


def validate_run_id(run_id):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,95}', run_id):
        raise ValueError('unsafe run identifier')
    return run_id


def benchmark_uri(run_id):
    return 'hdfs://namenode:8020/bigdata/benchmark/' + validate_run_id(run_id)


def validate_source(uri, sha256):
    parsed = urlsplit(uri)
    if (parsed.scheme != 'hdfs' or parsed.netloc != 'namenode:8020' or
            parsed.query or parsed.fragment or
            not re.fullmatch(r'/[A-Za-z0-9/._-]+\.csv', parsed.path) or
            any(p in ('.', '..', '') for p in parsed.path.split('/')[1:])):
        raise ValueError('source must be one explicit HDFS CSV file without glob or traversal')
    if not re.fullmatch(r'[0-9a-fA-F]{64}', sha256):
        raise ValueError('explicit source SHA-256 is required')


def validate_reconciliation(baseline, observed, scale):
    validate_scale(scale)
    for record in (baseline, observed):
        for key in ('raw_count', 'clean_count', 'rejected_count'):
            if type(record[key]) is not int or record[key] < 0:
                raise ValueError('invalid measured count: ' + key)
        if record['raw_count'] != record['clean_count'] + record['rejected_count']:
            raise ValueError('raw_count must equal clean_count plus rejected_count')
    for key in ('raw_count', 'clean_count', 'rejected_count'):
        if observed[key] != baseline[key] * scale:
            raise ValueError('replica count scaling mismatch: ' + key)
    if 'clean_total_amount' in baseline:
        with localcontext() as context:
            context.prec = 50
            expected = Decimal(baseline['clean_total_amount']) * scale
            actual = Decimal(observed['clean_total_amount'])
            if not expected.is_finite() or not actual.is_finite() or actual != expected:
                raise ValueError('replica exact Monetary scaling mismatch')
    return True


def throughput(raw_count, elapsed_seconds):
    if (type(raw_count) is not int or raw_count <= 0 or
            not math.isfinite(elapsed_seconds) or elapsed_seconds <= 0):
        raise ValueError('positive actual count and finite completed ETL elapsed time required')
    return raw_count / elapsed_seconds


def summarize(metrics):
    measured = [r for r in metrics if not r.get('warmup')]
    results = []
    for scale in sorted({r['scale_factor'] for r in measured}):
        group = [r for r in measured if r['scale_factor'] == scale]
        ok = [r for r in group if r['status'] == 'ok']
        record = dict(scale_factor=scale, successful_trials=len(ok),
                      failed_trials=len(group) - len(ok), status='ok' if ok and len(ok) == len(group) else 'partial')
        if ok:
            values = [r['elapsed_seconds'] for r in ok]
            record.update(elapsed_median_seconds=statistics.median(values),
                          elapsed_min_seconds=min(values), elapsed_max_seconds=max(values),
                          throughput_median_rows_per_second=statistics.median(r['throughput_rows_per_second'] for r in ok))
        results.append(record)
    base = next((r.get('elapsed_median_seconds') for r in results if r['scale_factor'] == 1), None)
    for record in results:
        record['time_ratio_vs_1x'] = record['elapsed_median_seconds'] / base if base and 'elapsed_median_seconds' in record else None
    return results


def emit(kind, payload):
    print(EVENT_PREFIX + json.dumps(dict(kind=kind, payload=payload), ensure_ascii=False, sort_keys=True), flush=True)


def write_json(spark, uri, payload):
    """Hadoop create(false) is exclusive, including the run claim and failure report."""
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = fs.create(path, False)
    writer = spark._jvm.java.io.OutputStreamWriter(stream, 'UTF-8')
    try:
        writer.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + '\n')
    finally:
        writer.close()


def filesystem_stats(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    files = fs.listFiles(path, True)
    data = []
    while files.hasNext():
        item = files.next()
        if item.getPath().getName().startswith(('_', '.')):
            continue
        data.append(dict(uri=item.getPath().toString(), bytes=item.getLen(),
                         blocks=len(item.getBlockLocations()), block_size=item.getBlockSize(),
                         replication=item.getReplication()))
    return dict(bytes=sum(f['bytes'] for f in data), file_count=len(data),
                blocks=sum(f['blocks'] for f in data), files=data)


def generate_input(spark, source, scale, uri, input_partitions):
    validate_scale(scale)
    if type(input_partitions) is not int or input_partitions <= 0:
        raise ValueError('input partitions must be positive')
    assert_new_outputs(spark, [uri])
    started = time.perf_counter()
    replica = source.crossJoin(spark.range(scale)).select(*COLUMNS).repartition(input_partitions)
    planned = time.perf_counter()
    # Preserve raw strings, quotes, embedded newlines and missing fields exactly through CSV serialization.
    (replica.write.mode('errorifexists').option('header', True).option('encoding', 'UTF-8')
     .option('quote', '"').option('escape', '"').option('ignoreLeadingWhiteSpace', False)
     .option('ignoreTrailingWhiteSpace', False).csv(uri))
    written = time.perf_counter()
    observed = read_raw(spark, uri)
    count = observed.count()  # actual Spark records, not expected_count * scale
    return dict(generation_plan_seconds=planned - started, input_write_seconds=written - planned,
                input_verify_seconds=time.perf_counter() - written,
                actual_row_count=count, input_partitions=observed.rdd.getNumPartitions(),
                requested_input_partitions=input_partitions, input_uri=uri,
                input_storage=filesystem_stats(spark, uri))


def run_trial(spark, input_uri, output_uri, baseline, scale, trial, warmup):
    """ETL starts before CSV read construction and stops after successful Parquet write.

    P3's complete clean_frames (including quality/duplicate actions and its internal
    per-trial MEMORY_AND_DISK cache) is measured unchanged. Readback validation and
    metadata inspection are separate. Spark caches are released with blocking=True.
    OS/HDFS caches are not flushed, so these are sequential warm-environment trials.
    """
    annotated = None
    result = dict(scale_factor=scale, trial=trial, warmup=warmup, status='failed',
                  input_uri=input_uri, output_uri=output_uri, failure_reason=None,
                  raw_count=None, clean_count=None, rejected_count=None,
                  elapsed_seconds=None, throughput_rows_per_second=None,
                  output_write_seconds=None, validation_seconds=None)
    try:
        assert_new_outputs(spark, [output_uri])
        result['etl_started_unix'] = time.time()
        started = time.perf_counter()
        raw = read_raw(spark, input_uri)
        result['input_partitions'] = raw.rdd.getNumPartitions()
        annotated, clean, quality = clean_frames(raw)
        result.update({key: quality[key] for key in ('raw_count', 'clean_count', 'rejected_count', 'clean_total_amount')})
        writing = time.perf_counter()
        clean.write.mode('errorifexists').parquet(output_uri)
        ended = time.perf_counter()
        result.update(elapsed_seconds=ended - started, output_write_seconds=ended - writing,
                      etl_ended_unix=time.time())
        result['throughput_rows_per_second'] = throughput(quality['raw_count'], result['elapsed_seconds'])
        validation_started = time.perf_counter()
        validate_reconciliation(baseline, quality, scale)
        reread = spark.read.parquet(output_uri)
        actual = clean_summary(reread)
        for key, value in actual.items():
            if quality[key] != value:
                raise ValueError('Parquet readback mismatch: ' + key)
        if [(f.name, f.dataType.simpleString()) for f in clean.schema] != [(f.name, f.dataType.simpleString()) for f in reread.schema]:
            raise ValueError('Parquet readback schema mismatch')
        result.update(validation_seconds=time.perf_counter() - validation_started,
                      output_partitions=reread.rdd.getNumPartitions(),
                      output_storage=filesystem_stats(spark, output_uri),
                      row_reconciliation_passed=True, readback_passed=True, status='ok',
                      duplicate_policy=quality['duplicate_policy'])
        result['output_bytes'] = result['output_storage']['bytes']
    except Exception as exc:
        result['failure_reason'] = type(exc).__name__ + ': ' + str(exc)
        if 'etl_started_unix' in result and 'etl_ended_unix' not in result:
            result['etl_ended_unix'] = time.time()
            result['failed_attempt_seconds'] = time.perf_counter() - started
    finally:
        if annotated is not None:
            annotated.unpersist(blocking=True)
        spark.catalog.clearCache()
    return result
