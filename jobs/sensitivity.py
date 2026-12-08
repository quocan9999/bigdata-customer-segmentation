"""P8 sensitivity: immutable inputs, exact RFM deltas and bounded label comparisons."""
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import math
from pathlib import Path
import re
import time
from urllib.parse import urlsplit

import cleaning
import clustering as C
import rfm as R

EVENT_PREFIX = 'SENSITIVITY_EVENT_JSON: '
INPUT_NAMES = ('source_clean', 'source_rfm', 'historical_preprocessing', 'historical_model', 'historical_predictions')


def sensitivity_uri(run_id):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,95}', run_id):
        raise ValueError('unsafe sensitivity run identifier')
    return 'hdfs://namenode:8020/bigdata/sensitivity/' + run_id


def validate_input_uri(uri):
    parsed = urlsplit(uri)
    if (parsed.scheme != 'hdfs' or parsed.netloc != 'namenode:8020' or parsed.query or parsed.fragment or
            not re.fullmatch(r'/[A-Za-z0-9/._-]+', parsed.path) or
            any(part in ('.', '..', '') for part in parsed.path.split('/')[1:])):
        raise ValueError('one explicit HDFS input without glob or traversal required')
    return uri


def validate_max_iter(value):
    if type(value) is not int or not 1 <= value <= 100:
        raise ValueError('maxIter must be an integer from 1 to 100')
    return value


def experiment_parameters(historical, max_iter):
    validate_max_iter(max_iter)
    required = dict(k=4, seed=42, featuresCol='features', predictionCol='Cluster',
                    initMode='k-means||', initSteps=2, distanceMeasure='euclidean')
    if any(historical.get(key) != value for key, value in required.items()):
        raise ValueError('historical model must preserve selected P5 K=4/seed=42/features and estimator settings')
    validate_max_iter(historical.get('maxIter'))
    if not math.isfinite(historical.get('tol', float('nan'))) or historical['tol'] <= 0:
        raise ValueError('historical tolerance missing or invalid')
    return dict(historical, maxIter=max_iter)


def exact_money_delta(before, after):
    try:
        with localcontext() as context:
            context.prec = 50
            old, new = Decimal(str(before)), Decimal(str(after))
            if not old.is_finite() or not new.is_finite():
                raise ValueError('nonfinite Monetary')
            return format(new - old, '.6f')
    except InvalidOperation as exc:
        raise ValueError('invalid exact Monetary') from exc


def coverage_summary(reference_count, scenario_count, common_count):
    if (any(type(value) is not int for value in (reference_count, scenario_count, common_count)) or
            min(reference_count, scenario_count) <= 0 or not 0 <= common_count <= min(reference_count, scenario_count)):
        raise ValueError('impossible customer coverage counts')
    return dict(reference_customer_count=reference_count, scenario_customer_count=scenario_count,
                common_customer_count=common_count, reference_only_customers=reference_count - common_count,
                scenario_only_customers=scenario_count - common_count,
                reference_coverage_fraction=common_count / reference_count,
                scenario_coverage_fraction=common_count / scenario_count)


def tree_sha256(entries):
    """Portable digest of sorted relative path/bytes/SHA; excludes Hadoop marker files.

    Canonical JSON uses sort_keys=True, separators=(',', ':'), ensure_ascii=True,
    with no trailing newline. File paths must already be relative to their root.
    """
    rows = []
    for item in entries:
        path = item['path']
        if (not path or path.startswith('/') or '\\' in path or
                any(part in ('', '.', '..') for part in path.split('/')) or
                any(part.startswith(('.', '_')) for part in path.split('/')) or
                type(item['bytes']) is not int or item['bytes'] < 0 or
                not re.fullmatch(r'[0-9a-f]{64}', item['sha256'])):
            raise ValueError('invalid portable input tree descriptor')
        rows.append(dict(path=path, bytes=item['bytes'], sha256=item['sha256']))
    if not rows or len(rows) > 10000 or len({r['path'] for r in rows}) != len(rows):
        raise ValueError('empty, duplicate or unbounded input tree')
    encoded = json.dumps(sorted(rows, key=lambda r: r['path']), sort_keys=True, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def local_tree_sha256(folder):
    root = Path(folder)
    rows = []
    for path in root.rglob('*'):
        relative = path.relative_to(root).as_posix()
        if path.is_file() and not any(part.startswith(('.', '_')) for part in relative.split('/')):
            content = path.read_bytes()
            rows.append(dict(path=relative, bytes=len(content), sha256=hashlib.sha256(content).hexdigest()))
    return tree_sha256(rows)


def snapshot_identity(spark, uri, expected_sha256=None):
    """Workers hash individual file bytes; only bounded descriptors reach the driver."""
    validate_input_uri(uri)
    root = spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    status = fs.getFileStatus(root)
    directory = status.isDirectory()
    source_path = urlsplit(uri).path
    files = []
    if directory:
        iterator = fs.listFiles(root, True)
        while iterator.hasNext():
            item = iterator.next()
            path = item.getPath().toUri().getPath()
            relative = path[len(source_path.rstrip('/')) + 1:]
            if not any(part.startswith(('.', '_')) for part in relative.split('/')):
                files.append(dict(uri=item.getPath().toString(), path=path, bytes=item.getLen(), relative=relative))
    else:
        files = [dict(uri=uri, path=source_path, bytes=status.getLen(), relative=root.getName())]
    if not files or len(files) > 10000:
        raise ValueError('empty or unbounded source snapshot')
    observed = spark.sparkContext.binaryFiles(','.join(f['uri'] for f in files)).map(R.hash_binary).take(len(files) + 1)
    lookup = {f['path']: f for f in files}
    if len(observed) != len(files) or {(r['path'], r['bytes']) for r in observed} != {(f['path'], f['bytes']) for f in files}:
        raise ValueError('input listing/hash read mismatch')
    entries = [dict(path=lookup[r['path']]['relative'], bytes=r['bytes'], sha256=r['sha256']) for r in observed]
    digest = tree_sha256(entries) if directory else entries[0]['sha256']
    if expected_sha256 is not None and digest != expected_sha256.lower():
        raise ValueError('explicit input SHA-256 mismatch: ' + uri)
    return dict(uri=uri, identity_type='portable-tree-sha256' if directory else 'file-sha256',
                sha256=digest, files=sorted(entries, key=lambda r: r['path']),
                total_bytes=sum(r['bytes'] for r in entries), file_count=len(entries))


def require_committed_parquet(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri.rstrip('/') + '/_SUCCESS')
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path) or fs.getFileStatus(path).getLen() != 0:
        raise ValueError('source Parquet snapshot lacks an empty _SUCCESS marker: ' + uri)


def common_ari(reference, scenario):
    reference_count = C.labels_valid(reference)
    scenario_count = C.labels_valid(scenario)
    ids = reference.select('CustomerID').join(scenario.select('CustomerID'), 'CustomerID', 'inner')
    count = ids.count()
    result = coverage_summary(reference_count, scenario_count, count)
    if count < 2:
        raise ValueError('ARI needs at least two common customers')
    left = reference.join(ids, 'CustomerID', 'inner').select('CustomerID', 'Cluster')
    right = scenario.join(ids, 'CustomerID', 'inner').select('CustomerID', 'Cluster')
    return dict(result, ari_vs_historical=C.adjusted_rand(left, right),
                ari_method='existing exact contingency ARI after explicit common-CustomerID intersection')


def compare_rfm(reference, scenario):
    from pyspark.sql import functions as F
    before, after = C.validate_input(reference), C.validate_input(scenario)
    left = reference.select('CustomerID', F.col('Monetary').alias('ReferenceMonetary'),
                            F.col('Frequency').alias('ReferenceFrequency'), F.col('Recency').alias('ReferenceRecency'))
    right = scenario.select('CustomerID', F.col('Monetary').alias('ScenarioMonetary'),
                            F.col('Frequency').alias('ScenarioFrequency'), F.col('Recency').alias('ScenarioRecency'))
    delta = (left.join(right, 'CustomerID', 'inner')
             .withColumn('MonetaryDelta', (F.col('ScenarioMonetary') - F.col('ReferenceMonetary')).cast('decimal(38,6)'))
             .withColumn('FrequencyDelta', F.col('ScenarioFrequency') - F.col('ReferenceFrequency'))
             .withColumn('RecencyDelta', F.col('ScenarioRecency') - F.col('ReferenceRecency')).cache())
    try:
        aggregate = delta.agg(F.count('*').alias('common'),
                              cleaning.count_if(F.col('MonetaryDelta') != 0).alias('monetary_changed'),
                              cleaning.count_if(F.col('FrequencyDelta') != 0).alias('frequency_changed'),
                              cleaning.count_if(F.col('RecencyDelta') != 0).alias('recency_changed'),
                              F.sum('MonetaryDelta').alias('sum_delta'), F.min('MonetaryDelta').alias('min_delta'),
                              F.max('MonetaryDelta').alias('max_delta')).first().asDict()
        if aggregate['sum_delta'] is None:
            raise ValueError('empty or overflow per-customer Monetary delta')
        coverage = coverage_summary(before['rfm_count'], after['rfm_count'], aggregate['common'])
        exact_delta = exact_money_delta(before['total_monetary'], after['total_monetary'])
        # Dedup and winsorization preserve every customer; prove that before interpreting total deltas.
        if coverage['reference_only_customers'] or coverage['scenario_only_customers'] or Decimal(exact_delta) != aggregate['sum_delta']:
            raise ValueError('customer coverage or exact Monetary delta reconciliation failed')
        distribution = dict(min_exact=str(aggregate['min_delta']), max_exact=str(aggregate['max_delta']),
                            sum_exact=str(aggregate['sum_delta']),
                            quantile_probabilities=[0., .25, .5, .75, .95, 1.],
                            quantiles_approx=delta.select(F.col('MonetaryDelta').cast('double').alias('value')).approxQuantile('value', [0., .25, .5, .75, .95, 1.], .001),
                            quantile_method='Spark approxQuantile on double MonetaryDelta; relative rank error .001; sums/min/max remain exact Decimal')
        result = dict(coverage, rfm_before=before, rfm_after=after,
                      monetary_changed_customers=aggregate['monetary_changed'],
                      frequency_changed_customers=aggregate['frequency_changed'], recency_changed_customers=aggregate['recency_changed'],
                      total_monetary_before=before['total_monetary'], total_monetary_after=after['total_monetary'],
                      total_monetary_delta=exact_delta, total_frequency_before=before['total_frequency'],
                      total_frequency_after=after['total_frequency'],
                      total_frequency_delta=after['total_frequency'] - before['total_frequency'],
                      monetary_delta_distribution=distribution)
        return delta, result
    except Exception:
        delta.unpersist(blocking=True)
        raise


def duplicate_scenario(clean, reference_rfm):
    from pyspark.sql import functions as F
    R.validate_clean(clean)
    for column in ('InvoiceNo', 'StockCode', 'Description', 'CustomerID', 'Country'):
        if clean.where(~F.col(column).eqNullSafe(cleaning.normalized_text(column))).limit(1).count():
            raise ValueError('exact duplicate sensitivity requires normalized clean text: ' + column)
    before = clean.count()
    dedup = clean.dropDuplicates(list(cleaning.COLUMNS)).cache()
    features = None
    delta = None
    try:
        after = dedup.count()
        features = R.build_rfm(dedup).cache()
        R.validate_rfm(dedup, features)
        delta, comparison = compare_rfm(reference_rfm, features)
        if comparison['frequency_changed_customers'] or comparison['recency_changed_customers']:
            raise ValueError('exact duplicate removal unexpectedly changed frequency or recency')
        return dedup, features, delta, dict(comparison, status='complete', scenario='exact_dedup',
                                          clean_rows_before=before, clean_rows_after=after,
                                          duplicate_rows_removed=before - after,
                                          duplicate_columns=list(cleaning.COLUMNS),
                                          interpretation='alternative exact-duplicate policy sensitivity; duplicate rows are not proven transaction errors')
    except Exception:
        for frame in (delta, features, dedup):
            if frame is not None:
                frame.unpersist(blocking=True)
        raise


def outlier_scenario(reference_rfm, quantile=.99, relative_error=.001):
    from pyspark.sql import functions as F
    if not 0 < quantile < 1 or not 0 <= relative_error <= .1:
        raise ValueError('invalid a-priori quantile/rank-error policy')
    C.validate_input(reference_rfm)
    value = reference_rfm.approxQuantile('Monetary', [quantile], relative_error)
    if len(value) != 1 or not math.isfinite(value[0]) or value[0] <= 0:
        raise ValueError('invalid observed Monetary cap')
    with localcontext() as context:
        context.prec = 50
        threshold = Decimal(str(value[0])).quantize(Decimal('.000001'))
    capped = reference_rfm.withColumn('Monetary', F.when(F.col('Monetary') > F.lit(threshold), F.lit(threshold)).otherwise(F.col('Monetary')).cast('decimal(38,6)'))
    delta, comparison = compare_rfm(reference_rfm, capped)
    delta.unpersist(blocking=True)
    return capped, dict(comparison, status='complete', scenario='monetary_p99_cap', threshold_monetary=str(threshold),
                        affected_customers=comparison['monetary_changed_customers'],
                        quantile=quantile, relative_rank_error=relative_error,
                        threshold_method='a-priori Monetary P99; Spark approxQuantile; threshold converted from double and rounded to Decimal(38,6)',
                        changed_features=['Monetary'], preserved_features=['Recency', 'Frequency'],
                        interpretation='optional capped-feature sensitivity, not replacement RFM or proof of erroneous high-value customers')


def validate_preprocessor(preprocessor):
    from pyspark.ml.feature import SQLTransformer, VectorAssembler, StandardScalerModel
    stages = preprocessor.stages
    statement = 'SELECT *, ' + ', '.join('LOG1P(CAST(`' + name + '` AS DOUBLE)) AS _ml_' + str(i) for i, name in enumerate(C.FEATURES)) + ' FROM __THIS__'
    if (len(stages) != 3 or not isinstance(stages[0], SQLTransformer) or stages[0].getStatement() != statement or
            not isinstance(stages[1], VectorAssembler) or stages[1].getInputCols() != ['_ml_0', '_ml_1', '_ml_2'] or
            stages[1].getOutputCol() != '_assembled' or not isinstance(stages[2], StandardScalerModel) or
            stages[2].getInputCol() != '_assembled' or stages[2].getOutputCol() != 'features' or
            stages[2].getWithMean() or not stages[2].getWithStd()):
        raise ValueError('historical preprocessing must be P5 ordered log1p + uncentered StandardScaler')
    return True


def fit_scenario(spark, features, source_rfm, reference_labels, historical_parameters, max_iter, artifact_uri, scenario, preprocessing_policy):
    """One sequential fit; model/prediction writes and evaluation remain outside fit_seconds."""
    from pyspark.ml.clustering import KMeans
    from pyspark.sql import functions as F
    cleaning.assert_new_outputs(spark, [artifact_uri])
    metric = dict(scenario=scenario, status='failed', configured_max_iter=max_iter,
                  actual_num_iter=None, silhouette=None, training_cost=None, fit_seconds=None,
                  ari_vs_historical=None, cluster_sizes={}, failure_reason=None,
                  preprocessing_policy=preprocessing_policy, feature_order=list(C.FEATURES),
                  silhouette_comparison_note='maxIter uses the identical fixed feature space; refitted-scenario native silhouettes use different transformed data and are not a controlled same-point-space ranking')
    prediction = None
    try:
        params = experiment_parameters(historical_parameters, max_iter)
        counts = C.vector_counts(features)
        C.validate_k(4, *counts)
        metric.update(parameters=params, customer_count=counts[0], distinct_feature_vectors=counts[1],
                      total_frequency=C.validate_input(source_rfm)['total_frequency'],
                      total_monetary=C.validate_input(source_rfm)['total_monetary'])
        estimator = KMeans(**params)
        metric['fit_started_unix'] = time.time()
        start = time.perf_counter()
        try:
            model = estimator.fit(features)
        finally:
            metric.update(fit_seconds=time.perf_counter() - start, fit_ended_unix=time.time())
        if not model.hasSummary:
            raise ValueError('fitted model lacks measured training summary')
        metric.update(actual_num_iter=int(model.summary.numIter), training_cost=float(model.summary.trainingCost))
        if not math.isfinite(metric['training_cost']) or not 0 <= metric['actual_num_iter'] <= max_iter:
            raise ValueError('invalid measured training cost/iteration count')
        model.write().save(artifact_uri + '/model')
        evaluation_started = time.perf_counter()
        prediction = model.transform(features).cache()
        canonical = prediction.select(*C.RFM_COLUMNS, 'Cluster')
        validation = C.validate_predictions(source_rfm, canonical, range(4))
        metric.update(cluster_sizes=validation['cluster_sizes'], actual_k=len(validation['cluster_sizes']))
        metric['silhouette'], silhouette_error = C.silhouette(prediction)
        metric.update(common_ari(reference_labels, canonical))
        metric['profiles'] = C.cluster_profiles(canonical)
        canonical.write.mode('errorifexists').parquet(artifact_uri + '/predictions')
        readback = spark.read.parquet(artifact_uri + '/predictions')
        C.validate_predictions(source_rfm, readback, range(4))
        if canonical.exceptAll(readback).limit(1).count() or readback.exceptAll(canonical).limit(1).count():
            raise ValueError('sensitivity prediction readback mismatch')
        if silhouette_error or metric['actual_k'] != 4:
            raise ValueError(silhouette_error or 'requested K differs from measured actual K')
        metric.update(status='ok', evaluation_seconds=time.perf_counter() - evaluation_started,
                      model_uri=artifact_uri + '/model', predictions_uri=artifact_uri + '/predictions',
                      prediction_readback_passed=True, reached_iteration_limit=metric['actual_num_iter'] >= max_iter,
                      iteration_note='Measured numIter records the implementation stopping point; it does not establish a global optimum')
    except Exception as exc:
        metric['failure_reason'] = type(exc).__name__ + ': ' + str(exc)
    finally:
        if prediction is not None:
            prediction.unpersist(blocking=True)
    return metric


def emit(kind, payload):
    print(EVENT_PREFIX + C.json_text(dict(kind=kind, payload=payload)), flush=True)
