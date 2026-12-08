"""Compact Terminal views of SAVED P8 JSON/CSV/logs. Never submit Spark or fit models."""
import argparse
import json
import textwrap
from pathlib import Path


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--evidence-dir',type=Path,required=True)
    p.add_argument('--view',choices=['environment','pipeline','benchmark','sensitivity','validation'],required=True);a=p.parse_args()
    root=a.evidence_dir
    def doc(name):return json.loads((root/name).read_text(encoding='utf-8'))
    config=doc('reproduction/config.json')
    print('P8 | SAVED EXPERIMENT RESULTS | READ ONLY - NO SPARK / TRAINING / TEST RERUN')
    print('Evidence: '+root.name+' | Reproduction: '+config['run_id'])
    print('View: '+a.view+' | Values loaded from saved JSON/CSV/logs; money kept exact.\n')
    if a.view=='environment':
        probe=doc('environment/standalone-probe.stdout.txt')
        print('REPRODUCED IMAGE - DRIVER / EXECUTORS')
        for label,record in [('Driver',probe['driver'])]+[('Executor '+str(i+1),r) for i,r in enumerate(probe['executors'])]:
            v=record['versions'];print(f"{label:12} Python={v['python']} Spark={v['spark']} NumPy={v['numpy']} SciPy={v['scipy']}")
            print(' '*13+'NumPy: '+record['module_paths']['numpy'])
        print('Probe: '+probe['status']+' | App: '+probe['application_id'])
        print('Master: '+probe['master']+' | FS: '+probe['default_filesystem'])
        print('\nRESOURCE CONFIG (SAVED)')
        print(json.dumps(config['resources'],ensure_ascii=False))
        print('Dependency source: pinned image/wheel hashes; no manual /tmp package installation.')
        print('P8 uses separate Compose project/network/ports and fresh HDFS/scratch bind storage.')
        print('Docker samples are observed values with timestamps, not exact resource peaks.')
    elif a.view=='pipeline':
        print(f"{'Stage':12} {'Status':12} {'Application ID':32} {'Spark seconds':>14}")
        for stage in ['prepare','upload','explore','clean','rfm','train','select','profile','export']:
            ledger=doc('reproduction/stages/'+stage+'.json');r=ledger['result']
            print(f"{stage:12} {ledger['status']:12} {r.get('application_id','host / no Spark'):32} {r.get('elapsed_seconds','-')!s:>14.14}")
        comparison=doc('e2e_data_comparison.json');q=doc('reproduction/exports/data_quality.json');v=doc('reproduction/bundle_validation.json')
        selection=doc('reproduction/exports/model_selection.json')['selected_metrics']
        print(f"\nRows: {q['raw_count']:,} = {q['clean_count']:,} + {q['rejected_count']:,}")
        print(f"Customers={v['customer_rows']:,} | Frequency={v['total_frequency']:,} | Exact Monetary={v['total_monetary']} GBP")
        print('Model: '+selection['model_id']+' | K='+str(selection['actual_k'])+' | seed='+str(selection['seed']))
        print('Full RFM CSV equal='+str(comparison['full_six_column_rfm_csv_byte_equal'])+' | ARI vs P5='+str(comparison['model_comparison']['ari_vs_historical']))
        print('New silhouette='+str(selection['silhouette_native'])+' | Bundle gate='+v['status']+' | violations='+str(v['violation_count']))
        print('Manifest: reproduction/dashboard_bundle/manifest.json | External pin: reproduction/operator_trust.json')
        print('Source CSV SHA-256: '+config['raw_source_sha256'])
    elif a.view=='benchmark':
        groups=[]
        for folder,label in [('benchmark-r1','A'),('benchmark-10x','B')]:
            r=doc(folder+'/benchmark_report.json');runner=doc(folder+'/runner_report.json')
            if r['status']!='complete' or runner['status']!='complete':raise ValueError('Benchmark is not complete')
            import csv
            rows=list(csv.DictReader((root/folder/'benchmark_metrics.csv').open(encoding='utf-8')))
            print(label+': '+r['application_id']+' | '+r['benchmark_run_id'])
            for s in r['summary']:
                measured=[x for x in rows if x['warmup']=='False' and int(x['scale_factor'])==s['scale_factor'] and x['status']=='ok']
                groups.append((label,s,measured))
        print(f"\n{'App/Scale':10} {'Raw':>10} {'Clean':>10} {'Rejected':>10} {'MiB':>9} {'Median s':>10} {'rows/s':>10} {'RAM GiB*':>10} {'n':>3}")
        for label,s,rows in groups:
            first=rows[0];ram=max(int(r['observed_ram_bytes_max_sum']) for r in rows if r.get('observed_ram_bytes_max_sum'))/1024**3
            print(f"{label+'/'+str(s['scale_factor'])+'x':10} {int(first['raw_count']):>10,} {int(first['clean_count']):>10,} {int(first['rejected_count']):>10,} {int(first['input_bytes'])/1024**2:>9.2f} {s['elapsed_median_seconds']:>10.3f} {s['throughput_median_rows_per_second']:>10.1f} {ram:>10.3f} {len(rows):>3}")
        print('\nETL = CSV read + unchanged P3 cleaning + completed Parquet write. Generation/readback excluded.')
        print('Warm-ups excluded. A/B are different applications; B has its own 1x bridge, not pooled with A.')
        print('* RAM = maximum observed project sum in timestamped samples; not exact peak. All count/money scaling gates passed.')
        print('Replicas are deterministic synthetic benchmark data, not additional real customers.')
    elif a.view=='sensitivity':
        r=doc('sensitivity/sensitivity_report.json')
        print('Run: '+r['sensitivity_run_id']+' | App: '+r['application_id']+' | status='+r['status'])
        print(f"\n{'Scenario':20} {'maxIter':>8} {'Actual':>7} {'Silhouette':>12} {'ARI vs P5':>12} {'Cluster sizes (IDs arbitrary)':>40}")
        for row in r['metrics']:
            sizes=' '.join(k+':'+str(v) for k,v in sorted(row['cluster_sizes'].items()))
            print(f"{row['scenario']:20} {row['configured_max_iter']:>8} {row['actual_num_iter']:>7} {row['silhouette']:>12.6f} {row['ari_vs_historical']:>12.6f} {sizes:>40}")
        d=r['duplicate'];o=r['outlier']
        print(f"\nDuplicate: {d['clean_rows_before']:,} -> {d['clean_rows_after']:,}; removed={d['duplicate_rows_removed']:,}; M changed customers={d['monetary_changed_customers']:,}")
        print('Duplicate exact M: '+d['total_monetary_before']+' -> '+d['total_monetary_after']+'; delta='+d['total_monetary_delta'])
        print('Outlier P99 cap: '+o['threshold_monetary']+'; affected='+str(o['affected_customers'])+'; feature-M delta='+o['total_monetary_delta'])
        print('MaxIter: fixed P5 preprocessing. Dedup/P99: preprocessing refit once per separate scenario.')
        print('ARI uses common CustomerIDs with saved coverage. Native scores across refitted spaces are not directly comparable.')
        print('Capped M is a scenario feature value, not financial loss. Historical sources unchanged='+str(r['source_unchanged']))
    else:
        gate=doc('reproduction/bundle_validation.json');audit=doc('post-review-audit/validation.json')
        print('BUNDLE: '+gate['status']+' | customer rows='+str(gate['customer_rows'])+' | exact M='+gate['total_monetary'])
        print('AUDIT: '+audit['status']+' | App='+audit['application_id']+' | model fits='+str(audit['model_fits'])+' | violations='+str(audit['violation_count']))
        print('Stage reports authenticated='+str(len(audit['stage_reports_authenticated']))+' | snapshots='+str(audit['snapshots_checked'])+' | model trees='+str(audit['model_trees_checked']))
        for name,label in [('test_results.json','TESTS'),('preservation_final.json','HISTORY'),('clone_validation.json','CLEAN CLONE'),('zip_validation.json','EVIDENCE ZIP'),('git_delivery.json','GIT DELIVERY')]:
            file=root/name
            if file.exists():
                saved=json.loads(file.read_text(encoding='utf-8'))
                fields=['status','discovered','passed','failed','skipped','checked_files','changed_files','missing_files','head','remote_head','sha256','entry_count']
                summary={k:saved[k] for k in fields if k in saved}
                if name=='test_results.json':
                    summary={k:saved[k] for k in ['status','host','container','host_spark_skips_passed_in_container'] if k in saved}
                print('\n'+textwrap.fill(label+': '+json.dumps(summary,ensure_ascii=False),width=125))
            else:print(label+': not recorded yet; no PASS assumed')
        print('\nAC-01 remains management-only/open; this display does not imply instructor approval. P9 not implemented.')
    print('\nREAD ONLY: saved evidence displayed; no Spark, model fits, tests or historical-data writes performed.')


if __name__=='__main__':main()
