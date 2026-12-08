"""Static Word/PPT figures from a verified, exported P5 bundle; no model fitting."""
import argparse
from decimal import Decimal
import json
from pathlib import Path

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--run-dir',type=Path,required=True);a=p.parse_args()
    out=a.run_dir;validation=json.loads((out/'validation.json').read_text(encoding='utf-8'))
    if validation['status']!='complete':raise ValueError('Complete measured P5 validation required')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    metrics=json.loads((out/'model_metrics.json').read_text(encoding='utf-8'))
    profiles=json.loads((out/'cluster_profiles.json').read_text(encoding='utf-8'))
    charts=out/'charts';charts.mkdir(exist_ok=False)
    plt.rcParams.update({'font.size':11,'axes.spines.top':False,'axes.spines.right':False,'figure.facecolor':'white'})
    caption='Source: Spark standalone / '+validation['run_id']+'; all P4 customers retained'
    def save(fig,name):
        fig.supxlabel(caption,fontsize=8);fig.savefig(charts/name,dpi=200,bbox_inches='tight');plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(13,4.8),layout='constrained')
    for ax,column,title in zip(axes,('silhouette_native','silhouette_reference'),('Native: compare within each feature space','Shared reference: log1p + StandardScaler')):
        for algorithm,variant,color,marker in [('kmeans','standard','#C37428','o'),('kmeans','log_standard','#176B87','s'),('bisecting','log_standard','#6D4A8D','^'),('bisecting','standard','#6D4A8D','^')]:
            rows=sorted([m for m in metrics if m['algorithm']==algorithm and m['feature_variant']==variant and m['status']=='ok'],key=lambda m:m['requested_k'])
            if rows:ax.plot([r['requested_k'] for r in rows],[r[column] for r in rows],marker=marker,color=color,label=algorithm+' / '+variant)
        ax.set(title=title,xlabel='Requested K',ylabel='Squared-Euclidean silhouette',xticks=list(range(2,9)));ax.grid(alpha=.2);ax.legend(fontsize=8)
    save(fig,'P5_01_Silhouette_vs_K.png')
    baselines=[next(m for m in metrics if m['algorithm']=='kmeans' and m['feature_variant']==v and m['requested_k']==4) for v in ('raw','standard','log_standard')]
    fig,ax=plt.subplots(figsize=(8,4.8),layout='constrained');bars=ax.bar(['B0 raw','B1 standard','B2 log_standard'],[r['silhouette_reference'] for r in baselines],color=['#A5A7AA','#C37428','#176B87'])
    ax.bar_label(bars,fmt='%.4f',padding=4);ax.axhline(0,color='#555555',linewidth=.7)
    ax.set(title='Baseline comparison at K=4, seed=42',ylabel='Silhouette in shared log_standard reference space');ax.margins(y=.2)
    save(fig,'P5_02_Baseline_Reference.png')
    profiles=sorted(profiles,key=lambda r:r['Cluster']);labels=[str(r['Cluster']) for r in profiles]
    fig,ax=plt.subplots(figsize=(8,4.8),layout='constrained');bars=ax.bar(labels,[r['CustomerCount'] for r in profiles],color='#176B87');ax.bar_label(bars,padding=3)
    ax.set(title=validation['selected_model_id'],xlabel='Cluster ID (arbitrary label)',ylabel='Customers');ax.margins(y=.12)
    save(fig,'P5_03_Selected_Cluster_Sizes.png')
    fig,axes=plt.subplots(1,3,figsize=(13,4.8),layout='constrained')
    for ax,feature,unit in zip(axes,('Recency','Frequency','Monetary'),('Days','Distinct invoices/customer','GBP valid purchases/customer')):
        x=list(range(len(profiles)))
        ax.bar([i-.18 for i in x],[r[feature+'Mean'] for r in profiles],width=.36,color='#176B87',label='Mean')
        ax.bar([i+.18 for i in x],[r[feature+'Median'] for r in profiles],width=.36,color='#C37428',label='Approx. median')
        ax.set(title=feature+' (original scale)',xlabel='Cluster ID',ylabel=unit,xticks=x,xticklabels=labels);ax.legend(fontsize=8)
    save(fig,'P5_04_Selected_RFM_Profiles.png')
    manifest=dict(run_id=validation['run_id'],source_files=['validation.json','model_metrics.json','cluster_profiles.json'],
                  note='Real measured aggregates. Cluster descriptions only; no P6 naming/marketing. Median percentile_approx accuracy 10000.',
                  files=sorted(p.name for p in charts.glob('*.png')),matplotlib_version=matplotlib.__version__)
    (charts/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(manifest))

if __name__=='__main__':main()
