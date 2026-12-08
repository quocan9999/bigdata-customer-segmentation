"""Curate measured P8 charts without pooling distinct applications or inventing trials."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import statistics


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--evidence-dir',type=Path,required=True);p.add_argument('--output-dir',type=Path,required=True);a=p.parse_args()
    sources={};groups=[]
    for relative,series in [('benchmark-r1','A: 1x/2x/5x'),('benchmark-10x','B: bridge 1x/10x')]:
        folder=a.evidence_dir/relative;report=json.loads((folder/'benchmark_report.json').read_text(encoding='utf-8'))
        runner=json.loads((folder/'runner_report.json').read_text(encoding='utf-8'))
        if report['status']!='complete' or runner['status']!='complete' or not report['source_unchanged'] or not report['synthetic']:
            raise ValueError('Only completed, verified benchmark measurements can be plotted')
        rows=list(csv.DictReader((folder/'benchmark_metrics.csv').open(encoding='utf-8',newline='')))
        for summary in report['summary']:
            scale=summary['scale_factor'];m=[r for r in rows if int(r['scale_factor'])==scale and r['warmup']=='False' and r['status']=='ok']
            if len(m)!=summary['successful_trials'] or not m:raise ValueError('Measured CSV/report trial mismatch')
            peaks=[int(r['observed_ram_bytes_max_sum']) for r in m if r.get('observed_ram_bytes_max_sum')]
            groups.append(dict(summary,series=series,application_id=report['application_id'],run_id=report['benchmark_run_id'],
                raw_count=int(m[0]['raw_count']),clean_count=int(m[0]['clean_count']),rejected_count=int(m[0]['rejected_count']),
                input_bytes=int(m[0]['input_bytes']),output_bytes_median=statistics.median(int(r['output_bytes']) for r in m),
                observed_ram_bytes_max=max(peaks) if peaks else None,input_partitions=sorted({int(r['input_partitions']) for r in m}),
                trials=len(m),resource_note='Project-scoped sampled maximum; configured 5-second delay plus command jitter, not exact peak'))
        for name in ['benchmark_report.json','benchmark_metrics.csv','runner_report.json']:
            sources[relative+'/'+name]=sha(folder/name)
    sensitivity=json.loads((a.evidence_dir/'sensitivity/sensitivity_report.json').read_text(encoding='utf-8'))
    if sensitivity['status']!='complete' or not sensitivity['source_unchanged']:raise ValueError('Sensitivity not complete')
    metrics=sensitivity['metrics']
    if any(r['status']!='ok' for r in metrics):raise ValueError('Failed sensitivity measurement')
    sources['sensitivity/sensitivity_report.json']=sha(a.evidence_dir/'sensitivity/sensitivity_report.json')
    out=a.output_dir;out.mkdir(parents=True,exist_ok=False)
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.size':11,'axes.spines.top':False,'axes.spines.right':False,'figure.facecolor':'white'})
    files={}
    colors=['#176d88','#bc672f']
    footer='1 worker / 2 executor cores / 2g; 3 measured trials per point; deterministic replicas; warm-ups excluded'
    def save(fig,name,caption):
        fig.tight_layout(rect=(0,.07,1,.96));fig.text(.5,.018,caption,ha='center',fontsize=9)
        path=out/name;fig.savefig(path,dpi=200,bbox_inches='tight');plt.close(fig);files[name]=sha(path)
    for name,field,ylabel,title in [('P8_01_ETL_Time.png','elapsed_median_seconds','Completed ETL time (seconds)','CSV read + P3 cleaning + completed Parquet write'),
                                  ('P8_02_Throughput.png','throughput_median_rows_per_second','Measured raw rows / completed ETL second','Measured throughput; separate application baselines')]:
        fig,ax=plt.subplots(figsize=(10,5.6))
        for index,series in enumerate(dict.fromkeys(r['series'] for r in groups)):
            data=[r for r in groups if r['series']==series];x=[r['scale_factor'] for r in data];y=[r[field] for r in data]
            if field=='elapsed_median_seconds':
                low=[r[field]-r['elapsed_min_seconds'] for r in data];high=[r['elapsed_max_seconds']-r[field] for r in data]
                ax.errorbar(x,y,yerr=[low,high],fmt='o-',capsize=5,label=series,color=colors[index])
            else:ax.plot(x,y,'o-',label=series,color=colors[index])
        ax.set(xlabel='Deterministic replication factor',ylabel=ylabel,title=title,xticks=[1,2,5,10]);ax.set_ylim(bottom=0);ax.grid(axis='y',alpha=.2);ax.legend()
        save(fig,name,footer+'\nA and B are different applications; 1x bridge is shown separately, not pooled. Time bars show observed min/max.')
    fig,ax=plt.subplots(figsize=(10,5.6))
    primary=[r for r in groups if r['series'].startswith('A')]+[r for r in groups if r['scale_factor']==10]
    x=list(range(len(primary)));ax.bar(x,[r['input_bytes']/1024**2 for r in primary],label='Actual generated CSV',color='#176d88')
    ax.bar(x,[r['output_bytes_median']/1024**2 for r in primary],label='Median clean Parquet',color='#bc672f')
    ax.set(xticks=x,xticklabels=[str(r['scale_factor'])+'x' for r in primary],ylabel='MiB (2^20 bytes)',title='Measured HDFS input and clean output size');ax.legend();ax.grid(axis='y',alpha=.2)
    save(fig,'P8_03_HDFS_Size.png',footer+'\nEight generated CSV files; actual reader partitions are recorded separately. Data replication is not new customers.')
    fig,ax=plt.subplots(figsize=(10,5.6));labels=[str(r['scale_factor'])+'x / '+r['series'][0] for r in groups]
    if any(r['observed_ram_bytes_max'] is None for r in groups):raise ValueError('RAM samples missing; cannot invent peak values')
    ax.bar(range(len(groups)),[r['observed_ram_bytes_max']/1024**3 for r in groups],color=['#176d88' if r['series'].startswith('A') else '#bc672f' for r in groups])
    ax.set(xticks=range(len(groups)),xticklabels=labels,ylabel='Observed project RAM (GiB)',title='Maximum observed sum during ETL: NN + DN + driver + executor');ax.grid(axis='y',alpha=.2)
    save(fig,'P8_04_Observed_RAM.png','Project-scoped Docker samples, configured 5-second delay plus command jitter; sampled maxima, not exact peaks.\nDifferent applications A/B are retained; original research containers are excluded.')
    fixed=[r for r in metrics if r['scenario'].startswith('maxiter-')]
    fig,axes=plt.subplots(1,3,figsize=(13,4.8));x=[r['configured_max_iter'] for r in fixed]
    for ax,key,label in zip(axes,['actual_num_iter','silhouette','ari_vs_historical'],['Actual iterations','Silhouette (fixed P5 feature space)','ARI versus historical P5']):
        values=[r[key] for r in fixed];ax.plot(x,values,'o-',color='#176d88');ax.set(xlabel='Configured maxIter',ylabel=label,xticks=x);ax.grid(alpha=.2)
        for xx,yy in zip(x,values):ax.annotate(str(yy) if key=='actual_num_iter' else f'{yy:.6f}',(xx,yy),xytext=(0,8),textcoords='offset points',ha='center',fontsize=9)
        if key!='actual_num_iter':ax.set_ylim(0,1.08)
        else:ax.set_ylim(0,max(values)*1.25)
    save(fig,'P8_05_MaxIter_Sensitivity.png','One fit per setting; fixed historical P5 preprocessing, same RFM/K4/seed42/other parameters.\nAn implementation stopping point does not prove a global optimum; no accepted model was replaced.')
    fig,axes=plt.subplots(1,2,figsize=(12,5.6));labels=[r['scenario'] for r in metrics];positions=list(range(len(metrics)))
    axes[0].bar(positions,[r['ari_vs_historical'] for r in metrics],color='#176d88');axes[0].set(ylabel='ARI versus historical P5',ylim=(0,1.08),title='Label-invariant agreement on common CustomerIDs')
    bottoms=[0]*len(metrics)
    for rank,color in enumerate(['#176d88','#388978','#ba6d35','#9072ac']):
        sizes=[sorted(r['cluster_sizes'].values(),reverse=True)[rank] for r in metrics]
        axes[1].bar(positions,sizes,bottom=bottoms,color=color,label='Size rank '+str(rank+1));bottoms=[a+b for a,b in zip(bottoms,sizes)]
    axes[1].set(ylabel='Customers',title='Cluster sizes ranked within each model');axes[1].legend(fontsize=8)
    for ax in axes:ax.set_xticks(positions,labels,rotation=25,ha='right');ax.grid(axis='y',alpha=.2)
    save(fig,'P8_06_Policy_Sensitivity.png','Fixed maxIter space versus separately refitted dedup/P99-cap scenarios. Cluster labels are not aligned across models.\nP99 is an a-priori feature cap, not financial loss or proof that outliers/duplicates are erroneous; sources remain unchanged.')
    summary=dict(schema_version='p8-curated-results-v1',benchmark_groups=groups,sensitivity_metrics=metrics,
        duplicate=sensitivity['duplicate'],outlier=sensitivity['outlier'],sources=sources,
        caveat='A/B have separate warm-ups and 1x baselines; no pooling. Sensitivity native scores across refitted spaces are not a same-space ranking.')
    (out/'results.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
    (out/'manifest.json').write_text(json.dumps(dict(source_files=sources,files=files,matplotlib_version=matplotlib.__version__),indent=2)+'\n',encoding='utf-8')
    print(json.dumps(dict(charts=len(files),files=files),indent=2))


if __name__=='__main__':main()
