"""Create report PNGs exclusively from a completed, measured P8 benchmark export."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import statistics
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'jobs'))
from benchmark import summarize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-dir', type=Path, required=True)
    args = parser.parse_args()
    out = args.run_dir
    report = json.loads((out / 'benchmark_report.json').read_text(encoding='utf-8'))
    runner = json.loads((out / 'runner_report.json').read_text(encoding='utf-8'))
    if (not report or report['status'] != 'complete' or runner['status'] != 'complete' or
            not report.get('benchmark') or not report.get('synthetic') or
            report['benchmark_run_id'] != runner['benchmark_run_id']):
        raise ValueError('A completed measured benchmark and successful runner are required')
    metrics = [m for m in report['metrics'] if not m['warmup'] and m['status'] == 'ok']
    if not metrics:
        raise ValueError('No successful measured trials; refusing to create charts')
    summary = summarize(metrics)
    scales = [s['scale_factor'] for s in summary]
    labels = [str(s) + 'x' for s in scales]
    inputs = {row['scale_factor']: row for row in report['inputs']}
    if any(sum(m['scale_factor'] == s for m in metrics) != report['trials_per_scale'] for s in scales):
        raise ValueError('Recorded successful trial count differs from declared experiment')
    with (out / 'benchmark_metrics.csv').open(encoding='utf-8', newline='') as handle:
        sampled_metrics = list(csv.DictReader(handle))
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    charts = out / 'charts'
    charts.mkdir(exist_ok=False)
    plt.rcParams.update({'font.size': 11, 'axes.spines.top': False, 'axes.spines.right': False,
                         'figure.facecolor': 'white', 'axes.titleweight': 'bold'})
    env = '{} worker(s), executor {} cores / {}, Spark {}'.format(
        report['worker_count'], report['resource_config']['spark.executor.cores'],
        report['resource_config']['spark.executor.memory'], report['spark_version'])
    caption = '{}\nDeterministic raw replicas; {} trials/scale; CSV read + P3 cleaning + Parquet write; warm-up excluded'.format(env, report['trials_per_scale'])
    def figure():
        fig, ax = plt.subplots(figsize=(10, 5.5), layout='constrained')
        ax.grid(axis='y', alpha=.2)
        return fig, ax
    def save(fig, name):
        fig.supxlabel(caption, fontsize=8)
        fig.savefig(charts / name, dpi=200, bbox_inches='tight')
        plt.close(fig)
    x = list(range(len(scales)))
    medians = [r['elapsed_median_seconds'] for r in summary]
    fig, ax = figure()
    ax.errorbar(x, medians, yerr=[[r['elapsed_median_seconds'] - r['elapsed_min_seconds'] for r in summary],
                                [r['elapsed_max_seconds'] - r['elapsed_median_seconds'] for r in summary]],
                fmt='o-', color='#176B87', capsize=6, linewidth=2)
    ax.set(title='ETL elapsed time: median with observed min/max', xlabel='Raw dataset replication factor',
           ylabel='Completed ETL elapsed time (seconds)', xticks=x, xticklabels=labels, ylim=(0, None))
    save(fig, 'P8_Benchmark_01_ETL_Time.png')
    fig, ax = figure()
    bars = ax.bar(x, [r['throughput_median_rows_per_second'] for r in summary], color='#176B87', width=.55)
    ax.bar_label(bars, fmt='%.0f', padding=4)
    ax.set(title='Measured ETL throughput', xlabel='Raw dataset replication factor',
           ylabel='Actual raw rows / ETL second (median)', xticks=x, xticklabels=labels)
    ax.margins(y=.15)
    save(fig, 'P8_Benchmark_02_Throughput.png')
    fig, ax = figure()
    ax.bar([v - .18 for v in x], [inputs[s]['input_storage']['bytes'] / 1024 ** 2 for s in scales],
           width=.36, color='#176B87', label='Generated raw CSV input')
    ax.bar([v + .18 for v in x], [statistics.median(m['output_bytes'] for m in metrics if m['scale_factor'] == s) / 1024 ** 2 for s in scales],
           width=.36, color='#C37428', label='Clean Parquet output (median/trial)')
    ax.set(title='Measured HDFS data size', xlabel='Raw dataset replication factor', ylabel='Logical file size (MiB)',
           xticks=x, xticklabels=labels)
    ax.legend()
    save(fig, 'P8_Benchmark_03_Data_Size.png')
    # Use sample observations only if each scale has at least one; otherwise show real trial variation.
    memory = {}
    for scale in scales:
        memory[scale] = [float(m['observed_ram_bytes_max_sum']) / 1024 ** 3 for m in sampled_metrics
                         if m['scale_factor'] == str(scale) and m['warmup'] == 'False' and
                         m['status'] == 'ok' and m.get('observed_ram_bytes_max_sum')]
    fig, ax = figure()
    if all(memory.values()):
        ax.bar(x, [max(memory[s]) for s in scales], color='#6D4A8D', width=.55)
        ax.set(title='Observed project RAM: maximum of five-second ETL samples',
               xlabel='Raw dataset replication factor', ylabel='Sum of Compose container RAM (GiB)',
               xticks=x, xticklabels=labels)
        save(fig, 'P8_Benchmark_04_Observed_RAM.png')
    else:
        for trial in range(1, report['trials_per_scale'] + 1):
            ax.plot(x, [next(m['elapsed_seconds'] for m in metrics if m['scale_factor'] == s and m['trial'] == trial) for s in scales],
                    marker='o', label='Trial ' + str(trial))
        ax.set(title='Observed variation across sequential ETL trials', xlabel='Raw dataset replication factor',
               ylabel='Completed ETL elapsed time (seconds)', xticks=x, xticklabels=labels)
        ax.legend()
        save(fig, 'P8_Benchmark_04_Trial_Variation.png')
    manifest = dict(benchmark_run_id=report['benchmark_run_id'], benchmark=True, synthetic=True,
                    environment=env, measured_scope=report['measured_scope'],
                    note='Actual Spark/HDFS observations only; single-host scale-up experiment, not multi-machine scale-out or HA; sampled RAM is not exact peak',
                    source_files={name: hashlib.sha256((out / name).read_bytes()).hexdigest()
                                  for name in ('benchmark_report.json', 'runner_report.json', 'benchmark_metrics.csv')},
                    files={path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(charts.glob('*.png'))},
                    matplotlib_version=matplotlib.__version__)
    (charts / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(manifest, indent=2))


if __name__ == '__main__':
    main()
