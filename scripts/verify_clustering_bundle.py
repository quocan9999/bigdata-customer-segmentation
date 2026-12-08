"""Independent bounded CSV/Decimal reconciliation of exported P5 evidence."""
import argparse
import csv
from collections import Counter, defaultdict
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'jobs'))
from clustering import ACCEPTED_P4_RUN, ACCEPTED_P4_MANIFEST_SHA, load_p4_provenance

def require(condition, message='P5 evidence validation failed'):
    if not condition:
        raise ValueError(message)

def check_metrics_csv(path, metrics):
    fields = list(dict.fromkeys((k for row in metrics for k in row)))
    with path.open(encoding='utf-8', newline='') as stream:
        reader = csv.DictReader(stream)
        require(reader.fieldnames == fields, 'Delivered model_metrics.csv header differs')
        rows = list(reader)
    require(len(rows) == len(metrics), 'Delivered model_metrics.csv row count differs')
    for actual, expected in zip(rows, metrics):
        for key in fields:
            value = expected.get(key)
            value = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False) if isinstance(value, (dict, list)) else '' if value is None else str(value)
            require(actual.get(key) == value, 'Delivered model_metrics.csv differs: ' + key)

def check_advanced(core, advanced):
    require(advanced['status'] in ('advanced_experiments_complete','advanced_partial','advanced_unavailable'),'Invalid Advanced status')
    if advanced['status'] == 'advanced_unavailable':
        require(bool(advanced.get('failure_reason')) and advanced['model_metrics'] == [], 'Missing Advanced failure reason')
        require(all((advanced.get(k) is None for k in ('source_snapshot_before', 'source_snapshot_after', 'source_unchanged'))), 'Unavailable Advanced contains unobserved snapshot claims')
        return
    if advanced['status'] == 'advanced_experiments_complete':
        variant = advanced['comparison_decision']['feature_variant']
        rows = advanced['model_metrics']
        require(len(rows) == 7 and {(m['algorithm'], m['feature_variant'], m['requested_k']) for m in rows} == {('bisecting', variant, k) for k in range(2, 9)}, 'A1 matrix must contain seven distinct K values')
        for key in ('feature_order', 'reference_variant', 'withMean', 'withStd'):
            require(advanced[key] == core[key], 'A1 comparison preprocessing differs: ' + key)
        for m in rows:
            peer = next((r for r in core['model_metrics'] if r['feature_variant'] == variant and r['requested_k'] == m['requested_k']), None)
            require(peer is not None and m['status'] == 'ok' and (m['actual_k'] == m['requested_k']), 'A1 incomplete candidate')
            for key in ('seed', 'max_iter', 'point_count', 'distinct_feature_vectors'):
                require(m[key] == peer[key], 'A1 comparison config differs: ' + key)

def load(path):
    return json.loads(path.read_text(encoding='utf-8'))

def verify(run, source):
    v = load(run / 'validation.json')
    core = load(run / 'core_report.json')
    advanced = load(run / 'advanced_report.json')
    if v['status'] != 'complete':
        raise ValueError('P5 not complete')
    metrics = load(run / 'model_metrics.json')
    selection = load(run / 'model_selection.json')
    require(v['model_metrics']==metrics and v['advanced_report']==advanced,'Delivered records differ from final HDFS report')
    load_p4_provenance(source, ACCEPTED_P4_RUN, v['source']['raw_source_sha256'], ACCEPTED_P4_MANIFEST_SHA)
    check_metrics_csv(run / 'model_metrics.csv', metrics)
    check_advanced(core, advanced)
    expected = {('kmeans', 'raw', 4)} | {('kmeans', variant, k) for variant in ('standard', 'log_standard') for k in range(2, 9)}
    actual = {(m['algorithm'], m['feature_variant'], m['requested_k']) for m in core['model_metrics']}
    require(actual == expected and len(core['model_metrics']) == 15, 'Core matrix incomplete/repeated')
    require(all((m['status'] == 'ok' and m['actual_k'] == m['requested_k'] for m in core['model_metrics'])), 'P5 evidence acceptance check failed')
    require(metrics == core['model_metrics'] + advanced['model_metrics'], 'P5 evidence acceptance check failed')
    selected = next((m for m in metrics if m['model_id'] == v['selected_model_id']))
    require(selected == selection['selected_metrics'] == v['selected_metrics'], 'P5 evidence acceptance check failed')
    for m in metrics:
        if m['status'] == 'ok':
            require(sum(m['cluster_sizes'].values()) == v['input_validation']['rfm_count'], 'P5 evidence acceptance check failed')
            require(len(m['cluster_sizes']) == m['actual_k'], 'P5 evidence acceptance check failed')
            require(all((-1 <= m[k] <= 1 for k in ('silhouette_native', 'silhouette_reference'))), 'P5 evidence acceptance check failed')
        else:
            require(m['failure_reason'], 'P5 evidence acceptance check failed')
    for report in (core, advanced, v):
        if report['status'] == 'advanced_unavailable':
            continue
        require(report['source_snapshot_before'] == report['source_snapshot_after'] == core['source_snapshot_before'], 'P5 evidence acceptance check failed')
        require(report['source_unchanged'] is True, 'P5 evidence acceptance check failed')
    for key in ('preprocessing_reload_passed', 'model_reload_passed', 'combined_pipeline_reload_passed', 'prediction_readback_multiset_equal'):
        require(v[key] is True, 'P5 evidence acceptance check failed')
    with (source / 'rfm.csv').open(encoding='utf-8', newline='') as f:
        original = list(csv.DictReader(f))
    with (run / 'customer_segments.csv').open(encoding='utf-8', newline='') as f:
        predicted = list(csv.DictReader(f))
    require(0 < len(original) <= 10000 and len(original) == len(predicted), 'P5 evidence acceptance check failed')
    by_id = {r['CustomerID']: r for r in original}
    require(len(by_id) == len(original), 'P5 evidence acceptance check failed')
    seen = set()
    sizes = Counter()
    money = defaultdict(Decimal)
    total_f = 0
    with localcontext() as context:
        context.prec = 50
        for row in predicted:
            cid = row['CustomerID']
            require(cid not in seen and cid in by_id, 'P5 evidence acceptance check failed')
            seen.add(cid)
            old = by_id[cid]
            for key in ('CustomerID', 'LastPurchaseDate', 'AnalysisDate'):
                require(row[key] == old[key], (cid, key))
            for key in ('Recency', 'Frequency'):
                require(int(row[key]) == int(old[key]), (cid, key))
            require(Decimal(row['Monetary']) == Decimal(old['Monetary']), (cid, 'Monetary'))
            c = str(int(row['Cluster']))
            require(c in selected['cluster_sizes'], 'P5 evidence acceptance check failed')
            sizes[c] += 1
            money[c] += Decimal(row['Monetary'])
            total_f += int(row['Frequency'])
        require(dict(sizes) == selected['cluster_sizes'] == v['prediction_validation']['cluster_sizes'], 'P5 evidence acceptance check failed')
        require(sum(money.values()) == Decimal(v['input_validation']['total_monetary']), 'P5 evidence acceptance check failed')
        require(total_f == v['input_validation']['total_frequency'], 'P5 evidence acceptance check failed')
        profiles = load(run / 'cluster_profiles.json')
        require(len(profiles) == len(sizes), 'P5 evidence acceptance check failed')
        for row in profiles:
            c = str(row['Cluster'])
            require(row['CustomerCount'] == sizes[c] and Decimal(row['MonetaryTotal']) == money[c], 'P5 evidence acceptance check failed')
    stability = load(run / 'stability.json')
    require({s['seed'] for s in stability} == {42, 123, 2026}, 'P5 evidence acceptance check failed')
    if v['stability_passed']:
        require(all((s['metric']['status'] == 'ok' and -1 <= s['ari_vs_default'] <= 1 for s in stability)), 'P5 evidence acceptance check failed')
    return dict(status='passed', run_id=v['run_id'], customer_rows_verified=len(predicted), full_per_customer_rfm_equal=True, exact_total_monetary=str(sum(money.values())), total_frequency=total_f, cluster_sizes=dict(sizes), core_unique_fits=15, advanced_candidates=len(advanced['model_metrics']), model_reload_passed=True, source_unchanged=True, source_csv_sha256=hashlib.sha256((source / 'rfm.csv').read_bytes()).hexdigest(), prediction_csv_sha256=hashlib.sha256((run / 'customer_segments.csv').read_bytes()).hexdigest())
if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run-dir', type=Path, required=True)
    p.add_argument('--source-dir', type=Path, required=True)
    a = p.parse_args()
    result = verify(a.run_dir, a.source_dir)
    with (a.run_dir / 'bundle_validation.json').open('x', encoding='utf-8') as f:
        f.write(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
