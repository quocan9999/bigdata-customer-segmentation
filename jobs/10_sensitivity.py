"""P8 independent maxIter/duplicate/optional outlier sensitivity on pinned inputs."""
import argparse
from datetime import datetime, timezone
import json
import re
import time

import cleaning
import clustering as C
import rfm as R
import segments as S
import sensitivity as A


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    for name in A.INPUT_NAMES:
        parser.add_argument('--' + name.replace('_', '-') + '-uri', required=True)
        parser.add_argument('--' + name.replace('_', '-') + '-sha256')
    parser.add_argument('--max-iters', nargs='+', type=int, default=[30, 60, 100])
    parser.add_argument('--scenario-max-iter', type=int, default=30)
    parser.add_argument('--skip-duplicate-fit', action='store_true')
    parser.add_argument('--outlier', action='store_true')
    parser.add_argument('--inspect-inputs-only', action='store_true', help='Describe input content hashes without training or transforming data')
    args = parser.parse_args()
    try:
        A.sensitivity_uri(args.run_id)
        for name in A.INPUT_NAMES:
            A.validate_input_uri(getattr(args, name + '_uri'))
            digest = getattr(args, name + '_sha256')
            if digest is None and not args.inspect_inputs_only:
                raise ValueError('explicit input SHA-256 required: ' + name)
            if digest is not None and not re.fullmatch(r'[0-9a-fA-F]{64}', digest):
                raise ValueError('invalid SHA-256: ' + name)
        for value in args.max_iters + [args.scenario_max_iter]:
            A.validate_max_iter(value)
        if not args.max_iters or len(set(args.max_iters)) != len(args.max_iters):
            raise ValueError('unique maxIter settings required')
    except ValueError as exc:
        parser.error(str(exc))
    return args


def main():
    args = arguments()
    from pyspark.sql import SparkSession
    from pyspark.ml import PipelineModel
    spark = SparkSession.builder.appName('P8Sensitivity-' + args.run_id).getOrCreate()
    R.configure(spark)
    spark.sparkContext.setLogLevel('WARN')
    base = A.sensitivity_uri(args.run_id)
    report = dict(schema_version='sensitivity-v1', sensitivity_run_id=args.run_id,
                  purpose='sensitivity', dataset_kind='sensitivity', sensitivity=True, synthetic=False,
                  historical_source_run_id=S.ACCEPTED_RUN, historical_model_id=S.ACCEPTED_MODEL,
                  application_id=spark.sparkContext.applicationId, spark_version=spark.version,
                  master=spark.sparkContext.master, configured_max_iters=args.max_iters,
                  scenario_max_iter=args.scenario_max_iter, outlier_requested=args.outlier,
                  duplicate_fit_requested=not args.skip_duplicate_fit,
                  inspect_inputs_only=args.inspect_inputs_only, status='running', metrics=[],
                  started_at=datetime.now(timezone.utc).isoformat(),
                  source_uris={name: getattr(args, name + '_uri') for name in A.INPUT_NAMES},
                  expected_source_sha256={name: getattr(args, name + '_sha256') for name in A.INPUT_NAMES},
                  resource_config={key: spark.sparkContext.getConf().get(key, 'unset') for key in (
                      'spark.driver.memory', 'spark.executor.memory', 'spark.executor.cores', 'spark.cores.max')},
                  sql_config={key: spark.conf.get(key) for key in ('spark.sql.shuffle.partitions', 'spark.sql.session.timeZone', 'spark.sql.adaptive.enabled')},
                  limitations=['Single sequential fit per scenario; no repeated-fit timing uncertainty estimate',
                               'Refitted duplicate/outlier feature spaces differ from historical preprocessing; native silhouettes are descriptive',
                               'Exact duplicate removal is an alternative policy; duplicates are not proven errors',
                               'Historical research models, predictions and dashboard bundle are read-only inputs'])
    owned = False
    frames = []
    def write_json(uri, value):
        S.write_bytes(spark, uri, (C.json_text(value) + '\n').encode('utf-8'))
    def record(metric):
        metric.update(sensitivity_run_id=args.run_id, sensitivity=True, dataset_kind='sensitivity',
                      application_id=spark.sparkContext.applicationId)
        report['metrics'].append(metric)
        write_json(base + '/metrics/' + metric['scenario'] + '.json', metric)
        A.emit('metric', metric)
        if metric['status'] not in ('ok', 'statistics_only'):
            raise RuntimeError('sensitivity experiment failed: ' + str(metric['failure_reason']))
    try:
        if not spark.sparkContext.master.startswith('spark://'):
            raise ValueError('standalone Spark master required')
        cleaning.assert_new_outputs(spark, [base])
        write_json(base + '/claim.json', report)
        owned = True
        for name in ('source_clean', 'source_rfm'):
            A.require_committed_parquet(spark, getattr(args, name + '_uri'))
        before = {name: A.snapshot_identity(spark, getattr(args, name + '_uri'), getattr(args, name + '_sha256')) for name in A.INPUT_NAMES}
        report['source_snapshots_before'] = before
        A.emit('input_identities', before)
        if args.inspect_inputs_only:
            report['status'] = 'inputs_described'
        else:
            if before['historical_predictions']['sha256'] != S.ACCEPTED_CSV_SHA:
                raise ValueError('historical prediction CSV differs from independently pinned accepted P5 CSV')
            load_started = time.perf_counter()
            clean = spark.read.parquet(args.source_clean_uri)
            rfm = spark.read.parquet(args.source_rfm_uri).cache()
            frames.append(rfm)
            report['rfm_validation'] = C.validate_input(rfm)
            C.require_same_rfm(R.build_rfm(clean), rfm)
            reference = (spark.read.schema(S.PREDICTION_DDL).option('header', True).option('enforceSchema', False)
                         .option('mode', 'FAILFAST').csv(args.historical_predictions_uri).cache())
            frames.append(reference)
            report['historical_predictions_validation'] = C.validate_predictions(rfm, reference, range(4))
            preprocessor = PipelineModel.load(args.historical_preprocessing_uri)
            A.validate_preprocessor(preprocessor)
            historical_model = C.load_model('kmeans', args.historical_model_uri)
            params = {p.name: value for p, value in historical_model.extractParamMap().items()}
            A.experiment_parameters(params, 30)
            if params['maxIter'] != 30:
                raise ValueError('historical P5 selected model must have configured maxIter=30')
            report['historical_parameters'] = params
            fixed = preprocessor.transform(rfm).cache()
            frames.append(fixed)
            fixed.count()
            C.validate_vectors(fixed)
            loaded_predictions = historical_model.transform(fixed).select(*C.RFM_COLUMNS, 'Cluster')
            if loaded_predictions.exceptAll(reference).limit(1).count() or reference.exceptAll(loaded_predictions).limit(1).count():
                raise ValueError('historical model/preprocessor reload does not reproduce accepted P5 predictions')
            report['historical_reload_passed'] = True
            report['historical_silhouette'], error = C.silhouette(historical_model.transform(fixed))
            if error:
                raise ValueError('historical silhouette evaluation failed: ' + error)
            report['input_validation_seconds'] = time.perf_counter() - load_started
            for maximum in args.max_iters:
                name = 'maxiter-' + str(maximum)
                record(A.fit_scenario(spark, fixed, rfm, reference, params, maximum, base + '/experiments/' + name,
                                      name, 'fixed historical P5 fitted log_standard pipeline; no refit'))

            dedup = duplicate_rfm = delta = duplicate_features = None
            try:
                dedup, duplicate_rfm, delta, stats = A.duplicate_scenario(clean, rfm)
                report['duplicate'] = stats
                write_json(base + '/duplicate_statistics.json', stats)
                A.emit('duplicate_statistics', stats)
                for name, frame in [('clean', dedup), ('rfm', duplicate_rfm), ('customer_deltas', delta)]:
                    frame.write.mode('errorifexists').parquet(base + '/exact-dedup/' + name)
                if args.skip_duplicate_fit:
                    metric = dict(scenario='exact-dedup', status='statistics_only', model_fit_status='not_executed',
                                  failure_reason=None, model_fit_note='operator requested --skip-duplicate-fit')
                else:
                    # Refit once on the alternate RFM, keeping the P5 feature order/formulas/algorithm.
                    alternate_pre = C.fit_preprocessor(duplicate_rfm, 'log_standard')
                    alternate_pre.write().save(base + '/exact-dedup/preprocessing')
                    duplicate_features = alternate_pre.transform(duplicate_rfm).cache()
                    duplicate_features.count()
                    metric = A.fit_scenario(spark, duplicate_features, duplicate_rfm, reference, params, args.scenario_max_iter,
                                            base + '/experiments/exact-dedup', 'exact-dedup',
                                            'log_standard preprocessing refit once on deduplicated RFM; same feature order/formulas and KMeans parameters')
                metric.update({key: stats[key] for key in ('clean_rows_before', 'clean_rows_after', 'duplicate_rows_removed',
                                                         'monetary_changed_customers', 'total_monetary_before', 'total_monetary_after',
                                                         'total_monetary_delta', 'total_frequency_before', 'total_frequency_after', 'total_frequency_delta')})
                record(metric)
            finally:
                for frame in (duplicate_features, delta, duplicate_rfm, dedup):
                    if frame is not None:
                        frame.unpersist(blocking=True)

            if args.outlier:
                capped = capped_features = None
                try:
                    capped, stats = A.outlier_scenario(rfm)
                    capped = capped.cache()
                    report['outlier'] = stats
                    write_json(base + '/outlier_statistics.json', stats)
                    A.emit('outlier_statistics', stats)
                    capped.write.mode('errorifexists').parquet(base + '/monetary-p99-cap/rfm')
                    alternate_pre = C.fit_preprocessor(capped, 'log_standard')
                    alternate_pre.write().save(base + '/monetary-p99-cap/preprocessing')
                    capped_features = alternate_pre.transform(capped).cache()
                    capped_features.count()
                    metric = A.fit_scenario(spark, capped_features, capped, reference, params, args.scenario_max_iter,
                                            base + '/experiments/monetary-p99-cap', 'monetary-p99-cap',
                                            'log_standard preprocessing refit once on P99-capped RFM; a-priori Monetary cap, Recency/Frequency unchanged')
                    metric.update({key: stats[key] for key in ('threshold_monetary', 'affected_customers', 'quantile', 'relative_rank_error',
                                                             'total_monetary_before', 'total_monetary_after', 'total_monetary_delta')})
                    record(metric)
                finally:
                    for frame in (capped_features, capped):
                        if frame is not None:
                            frame.unpersist(blocking=True)
            else:
                report['outlier'] = dict(status='not_executed', reason='Optional outlier experiment was not requested')
            report['status'] = 'complete'
        for name in ('source_clean', 'source_rfm'):
            A.require_committed_parquet(spark, getattr(args, name + '_uri'))
        after = {name: A.snapshot_identity(spark, getattr(args, name + '_uri')) for name in A.INPUT_NAMES}
        report['source_snapshots_after'] = after
        if after != before:
            raise ValueError('source artifact content changed during sensitivity experiments')
        report['source_unchanged'] = True
    except Exception as exc:
        report.update(status='failed', failure_reason=type(exc).__name__ + ': ' + str(exc))
        raise
    finally:
        report['ended_at'] = datetime.now(timezone.utc).isoformat()
        try:
            if owned:
                write_json(base + '/report.json', report)
        finally:
            A.emit('report', report)
            for frame in reversed(frames):
                frame.unpersist(blocking=True)
            spark.stop()


if __name__ == '__main__':
    main()
