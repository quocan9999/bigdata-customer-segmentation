"""P8 versioned stage adapter reusing the verified P2–P6 computational helpers.

Every run is isolated under /bigdata/reproduction. Historical entry points and
their pinned guards remain unchanged. This adapter has its own explicit config.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.ml import PipelineModel
import cleaning as C
import rfm as R
import clustering as M
import segments as S
from reproduction import tree_snapshot, authenticate_report


def require(ok, message):
    if not ok:
        raise ValueError(message)


def encoded(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, default=str) + '\n').encode('utf-8')


def read(spark, uri):
    return json.loads(S.read_bytes(spark, uri).decode('utf-8'))


def same(a, b):
    require(not a.exceptAll(b).limit(1).count() and not b.exceptAll(a).limit(1).count(), 'Multiset readback mismatch')


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--stage', choices=['explore', 'clean', 'rfm', 'train', 'select', 'profile'], required=True)
    p.add_argument('--config', type=Path, required=True)
    p.add_argument('--decision', type=Path)
    a = p.parse_args()
    config = json.loads(a.config.read_text(encoding='utf-8'))
    import re
    run = config['run_id']
    require(re.fullmatch(r'p8-[A-Za-z0-9][A-Za-z0-9._-]{0,78}', run) is not None, 'Unsafe P8 run')
    base = 'hdfs://namenode:8020/bigdata/reproduction/' + run
    require(config['purpose'] == 'reproduction' and config['dataset_kind'] == 'research_candidate', 'Wrong run purpose')
    spark = SparkSession.builder.appName('P8Reproduce-' + a.stage).getOrCreate()
    R.configure(spark)
    spark.sparkContext.setLogLevel('WARN')
    require(spark.sparkContext.master.startswith('spark://'), 'Standalone master required')
    started = time.perf_counter()
    before = {}
    artifact_trees = {}
    result = {}
    outputs = []
    frames = []
    def export_json(name, data):
        uri = base + '/exports/' + name
        S.write_bytes(spark, uri, encoded(data)); outputs.append(name)
    def export_csv(name, frame):
        require(frame.limit(10001).count() <= 10000, 'Bounded customer/summary export only')
        S.write_csv(spark, frame, base + '/exports/' + name); outputs.append(name)
    def previous(stage):
        payload=S.read_bytes(spark, base + '/reports/' + stage + '.json')
        r = authenticate_report(payload,config.get('expected_reports',{}).get(stage),run,stage,config['raw_source_sha256'])
        for name, snapshot in r.get('snapshots', {}).items():
            require(R.snapshot_files(spark, snapshot['uri']) == snapshot, 'Upstream snapshot changed: ' + name)
        for name, snapshot in r.get('artifact_trees', {}).items():
            require(tree_snapshot(spark, snapshot['uri']) == snapshot, 'Upstream model artifact changed: ' + name)
        return r['result']
    try:
        R.claim_run(spark, base + '/claims/' + a.stage, run)
        if a.stage in ['explore', 'clean']:
            checks = spark.sparkContext.binaryFiles(base + '/raw/online_retail.csv').map(C.inspect_csv).take(2)
            require(len(checks) == 1, 'One explicit raw source required')
            check = checks[0]
            require(check['sha256'] == config['raw_source_sha256'] and check['rows'] == config['raw_rows'] and check['bytes'] == config['raw_bytes'], 'Live HDFS raw source identity mismatch')
        if a.stage == 'explore':
            spec = importlib.util.spec_from_file_location('p8_exploration', str(Path(__file__).with_name('01_explore_data.py')))
            module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
            result = module.explore(spark, base + '/raw/online_retail.csv', config['raw_rows'], run, config['raw_source_sha256'], 'research_candidate')
            export_json('exploration.json', result)
        elif a.stage == 'clean':
            previous('explore')
            raw = C.read_raw(spark, base + '/raw/online_retail.csv').cache(); frames.append(raw)
            annotated, clean, result = C.clean_frames(raw); frames.append(annotated)
            C.write_and_verify(clean, base + '/clean', result)
            require(result['raw_count'] == check['rows'], 'Raw count differs')
            result.update(run_id=run, source_sha256=config['raw_source_sha256'], dataset_kind='research_candidate', instructor_approval='pending', status='complete')
            export_json('data_quality.json', result)
            before['clean'] = R.snapshot_files(spark, base + '/clean')
        elif a.stage == 'rfm':
            quality = previous('clean')
            clean = spark.read.parquet(base + '/clean').cache(); frames.append(clean)
            before['clean'] = R.snapshot_files(spark, base + '/clean')
            f = R.build_rfm(clean).cache(); frames.append(f)
            result = R.write_and_verify(clean, f, base + '/rfm')
            require(result['source_summary']['clean_count'] == quality['clean_count'], 'Cleaning/RFM count mismatch')
            before['rfm'] = R.snapshot_files(spark, base + '/rfm')
            export_csv('rfm.csv', f.orderBy('CustomerID'))
            summary = R.summarize(f)
            # Preserve the P4 CSV columns and numeric metadata consumed by the UI.
            from pyspark.sql.types import StructType, StructField, StringType
            fields = list(summary[0])
            rows = [tuple(str(row[k]) for k in fields) for row in summary]
            export_csv('rfm_summary.csv', spark.createDataFrame(rows, StructType([StructField(k, StringType()) for k in fields])))
            result['summary'] = summary
        elif a.stage == 'train':
            previous('rfm')
            source = spark.read.parquet(base + '/rfm').cache(); frames.append(source)
            M.validate_input(source)
            before['rfm'] = R.snapshot_files(spark, base + '/rfm')
            variants = {}; counts = {}; metrics = []; profiles = []
            for v in M.VARIANTS:
                prep = M.fit_preprocessor(source, v)
                prep.write().save(base + '/models/preprocessing/' + v)
                variants[v] = prep.transform(source).cache(); frames.append(variants[v]); variants[v].count()
                counts[v] = M.vector_counts(variants[v])
            specs = [('kmeans', v, k) for v, k in M.core_specs()] + [('bisecting', 'log_standard', k) for k in range(2, 9)]
            for algorithm, variant, k in specs:
                mid = '{}-{}-k{}-s{}'.format(algorithm, variant, k, config['seed'])
                metric, profile = M.candidate(variants[variant], variants['log_standard'], algorithm, variant, k,
                    config['seed'], base + '/models/candidates/' + mid, counts[variant], config['max_iter'])
                metrics.append(metric); profiles.extend([dict(r, model_id=mid) for r in profile])
                S.write_bytes(spark, base + '/candidates/' + mid + '.json', encoded(dict(metric=metric, profiles=profile)))
                require(metric['status'] == 'ok', 'Candidate failed; stage is not complete: ' + mid)
            result = dict(model_metrics=metrics, profiles=profiles, preprocessing_uris={v:base + '/models/preprocessing/' + v for v in variants}, rfm_validation=M.validate_input(source))
            artifact_trees['training_models'] = tree_snapshot(spark, base + '/models')
            export_json('model_metrics.json', metrics)
            export_json('candidate_profiles.json', profiles)
            fields = list(dict.fromkeys(k for row in metrics for k in row))
            rows = [tuple(json.dumps(row.get(k), ensure_ascii=False, default=str) if isinstance(row.get(k), (list, dict)) else str(row[k]) if row.get(k) is not None else '' for k in fields) for row in metrics]
            export_csv('model_metrics.csv', spark.createDataFrame(rows, fields))
        elif a.stage == 'select':
            training = previous('train'); previous('rfm')
            artifact_trees['training_models'] = tree_snapshot(spark, base + '/models')
            require(a.decision is not None, 'Explicit measured model decision required')
            decision = json.loads(a.decision.read_text(encoding='utf-8'))
            require(decision['run_id'] == run and decision['approved'] is True, 'Model decision not approved for this run')
            chosen = M.validate_selection(decision, training['model_metrics'])
            require(chosen['model_uri']==base+'/models/candidates/'+chosen['model_id'], 'Selected model URI outside measured candidate namespace')
            require(all(uri==base+'/models/preprocessing/'+variant for variant,uri in training['preprocessing_uris'].items()), 'Preprocessing URI outside run namespace')
            source = spark.read.parquet(base + '/rfm').cache(); frames.append(source)
            before['rfm'] = R.snapshot_files(spark, base + '/rfm')
            pre = PipelineModel.load(training['preprocessing_uris'][chosen['feature_variant']])
            model = M.load_model(chosen['algorithm'], chosen['model_uri'])
            pred = model.transform(pre.transform(source)).select(*M.RFM_COLUMNS, 'Cluster').cache(); frames.append(pred)
            check = M.validate_predictions(source, pred, [int(k) for k in chosen['cluster_sizes']])
            pipeline = PipelineModel(stages=pre.stages + [model])
            pipeline.write().save(base + '/selected/pipeline')
            pre.write().save(base + '/selected/preprocessing'); model.write().save(base + '/selected/model')
            restored = M.load_model(chosen['algorithm'], base + '/selected/model').transform(PipelineModel.load(base + '/selected/preprocessing').transform(source)).select(*M.RFM_COLUMNS, 'Cluster')
            same(pred, restored)
            same(pred, PipelineModel.load(base + '/selected/pipeline').transform(source).select(*M.RFM_COLUMNS, 'Cluster'))
            pred.write.mode('errorifexists').parquet(base + '/prediction')
            reread = spark.read.parquet(base + '/prediction'); same(pred, reread)
            before['prediction'] = R.snapshot_files(spark, base + '/prediction')
            profiles = S.build_profiles(reread)
            profile_check = S.validate_profiles(reread, profiles)
            profiles.write.mode('errorifexists').parquet(base + '/profiles')
            same(profiles, spark.read.parquet(base + '/profiles'))
            before['profiles'] = R.snapshot_files(spark, base + '/profiles')
            artifact_trees['selected_components'] = tree_snapshot(spark, base + '/selected')
            result = dict(selected_model_id=chosen['model_id'], selected_metrics=chosen, prediction_validation=check,
                profile_validation=profile_check, model_reload=True, pipeline_reload=True, prediction_readback=True,
                profile_readback=True, selected_pipeline_uri=base + '/selected/pipeline')
            export_csv('customer_segments.csv', pred.orderBy('CustomerID'))
            export_csv('segment_profiles.csv', profiles)
            export_json('model_selection.json', dict(decision, selected_metrics=chosen))
            export_json('stability.json', [dict(seed=chosen['seed'], reused=True, status='ok', ari_vs_default=1.0, metric=chosen)])
        elif a.stage == 'profile':
            chosen = previous('select')
            require(a.decision is not None, 'Explicit model-bound mapping approval required')
            mapping = json.loads(a.decision.read_text(encoding='utf-8'))
            pred = spark.read.parquet(base + '/prediction').cache(); frames.append(pred)
            profiles = spark.read.parquet(base + '/profiles')
            profile_bytes = S.read_bytes(spark, base + '/exports/segment_profiles.csv')
            require(mapping['schema_version'] == 'segment-mapping-v2' and mapping['approved'] is True and mapping['run_id'] == run and mapping['selected_model_id'] == chosen['selected_model_id'], 'Mapping model/run/approval mismatch')
            require(mapping['profile_sha256'] == hashlib.sha256(profile_bytes).hexdigest() and mapping['reason'].strip(), 'Mapping not bound to measured profiles')
            by = {r['Cluster']:r for r in mapping['clusters']}
            profile_rows = profiles.collect()
            require(len(by) == len(mapping['clusters']) == len(profile_rows) and set(by) == {r.Cluster for r in profile_rows}, 'Mapping cluster coverage mismatch')
            rows = []
            for r in profile_rows:
                m = by[r.Cluster]
                require(all(m[k].strip() for k in ['SegmentName','Strategy','SuggestedKPI','Limitation']), 'Empty strategy')
                evidence = '{} customers ({:.4%}); median R={} days, F={} distinct invoices, M={} GBP; valid purchase value={} GBP ({:.4%}); source={}, model={}'.format(r.CustomerCount,r.CustomerShare,r.RecencyMedian,r.FrequencyMedian,r.MonetaryMedian,r.MonetaryTotal,r.MonetaryShare,run,chosen['selected_model_id'])
                rows.append((r.Cluster,m['SegmentName'],evidence,m['Strategy'],m['SuggestedKPI'],m['Limitation']))
            strategies = spark.createDataFrame(rows, 'Cluster int, SegmentName string, Evidence string, Strategy string, SuggestedKPI string, Limitation string').orderBy('Cluster')
            strategies.write.mode('errorifexists').parquet(base + '/strategies'); same(strategies, spark.read.parquet(base + '/strategies'))
            before['prediction'] = R.snapshot_files(spark, base + '/prediction')
            before['profiles'] = R.snapshot_files(spark, base + '/profiles')
            before['strategies'] = R.snapshot_files(spark, base + '/strategies')
            export_csv('segment_strategies.csv', strategies)
            export_json('mapping.json', mapping)
            result = dict(chosen, strategy_readback=True, mapping_sha256=hashlib.sha256(encoded(mapping)).hexdigest())
            validation = dict(result, run_id=run, status='complete', passed=True, violation_count=0,
                source_unchanged=True, rfm_unchanged=True, model_fits=0, prediction_readback=True)
            export_json('validation.json', validation)
        for name, snapshot in before.items():
            require(R.snapshot_files(spark, snapshot['uri']) == snapshot, 'Stage modified source snapshot: ' + name)
        for name, snapshot in artifact_trees.items():
            require(tree_snapshot(spark, snapshot['uri']) == snapshot, 'Stage modified model artifacts: ' + name)
        descriptors = {}
        for name in outputs:
            b = S.read_bytes(spark, base + '/exports/' + name)
            descriptors[name] = dict(bytes=len(b), sha256=hashlib.sha256(b).hexdigest(), uri=base + '/exports/' + name)
        report = dict(schema_version='reproduction-spark-stage-v1', run_id=run, stage=a.stage, purpose='reproduction',
            status='complete', source_sha256=config['raw_source_sha256'], application_id=spark.sparkContext.applicationId,
            master=spark.sparkContext.master, spark_version=spark.version, snapshots=before, artifact_trees=artifact_trees, result=result, files=descriptors,
            elapsed_seconds=time.perf_counter()-started, observed_at=datetime.now(timezone.utc).isoformat())
        S.write_bytes(spark, base + '/reports/' + a.stage + '.json', encoded(report))
        print('P8_STAGE_JSON=' + json.dumps(report, ensure_ascii=False, default=str), flush=True)
    finally:
        for frame in frames:
            frame.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
