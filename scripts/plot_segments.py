"""Four report figures from the independently verified, bounded P6 bundle."""
import argparse
import csv
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from verify_dashboard_bundle import verify_bundle,write_export

COLORS={0:'#3478a8',1:'#bd662e',2:'#318877',3:'#8e69a6'}

def main():
    p=argparse.ArgumentParser();p.add_argument('--bundle',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
    result=verify_bundle(a.bundle);a.out.mkdir(parents=True,exist_ok=True)
    def read(name):
        with (a.bundle/name).open(encoding='utf-8',newline='') as f:return list(csv.DictReader(f))
    profiles=sorted(read('segment_profiles.csv'),key=lambda x:int(x['Cluster']))
    strategies={int(r['Cluster']):r['SegmentName'] for r in read('segment_strategies.csv')}
    people=read('customer_segments.csv');ids=[int(r['Cluster']) for r in profiles];colors=[COLORS[i] for i in ids]
    labels=['C{} · {}'.format(i,strategies[i]) for i in ids]
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':10,'axes.spines.top':False,'axes.spines.right':False,'figure.facecolor':'white','axes.grid':True,'grid.alpha':.16,'axes.axisbelow':True})
    charts=[]
    def save(fig,name,caption):
        path=a.out/name
        if path.exists():raise FileExistsError(path)
        fig.text(.01,.012,'Nguồn: '+result['run_id']+' · model kmeans-log_standard-k4-s42 · dữ liệu quá khứ; không đo hiệu quả tiếp thị',fontsize=8,color='#444')
        fig.savefig(path,dpi=220,bbox_inches='tight',facecolor='white');plt.close(fig)
        b=path.read_bytes();charts.append(dict(file=name,caption=caption,bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),source_run_id=result['run_id']))
    fig,axes=plt.subplots(1,2,figsize=(14,5.5));fig.suptitle('Quy mô khách hàng của bốn phân khúc',fontsize=17,fontweight='bold')
    counts=[int(r['CustomerCount']) for r in profiles];shares=[float(r['CustomerShare'])*100 for r in profiles]
    for ax,values,title,unit in [(axes[0],counts,'Số khách hàng','khách'),(axes[1],shares,'Tỷ trọng khách hàng','%')]:
        bars=ax.barh(labels,values,color=colors);ax.invert_yaxis();ax.set_title(title);ax.set_xlabel(unit);ax.set_xlim(0,max(values)*1.2)
        ax.bar_label(bars,labels=[format(v,',') if unit=='khách' else '{:.2f}%'.format(v) for v in values],padding=5)
    fig.tight_layout(rect=[0,.04,1,.93]);save(fig,'P6_01_Customer_Count_Share.png','Hình P6.1. Số lượng và tỷ trọng khách theo Cluster ID; tổng từ bundle đã đối soát.')
    fig,ax=plt.subplots(figsize=(13,5.5));fig.suptitle('Mức tập trung giá trị mua hợp lệ theo phân khúc',fontsize=17,fontweight='bold')
    values=[float(r['MonetaryShare'])*100 for r in profiles];bars=ax.barh(labels,values,color=colors);ax.invert_yaxis();ax.set_xlabel('% tổng giá trị mua hợp lệ (GBP)');ax.set_xlim(0,max(values)*1.42)
    ax.bar_label(bars,labels=['{:.2f}% · {:,.2f} GBP'.format(v,float(r['MonetaryTotal'])) for v,r in zip(values,profiles)],padding=6)
    fig.tight_layout(rect=[0,.05,1,.93]);save(fig,'P6_02_Valid_Purchase_Value_Share.png','Hình P6.2. Tỷ trọng và tổng giá trị mua hợp lệ, không phải doanh thu ròng; nhãn làm tròn hai số lẻ.')
    fig,axes=plt.subplots(1,3,figsize=(15,5.5));fig.suptitle('RFM ở đơn vị gốc: mean và median',fontsize=17,fontweight='bold')
    for ax,feature,unit in zip(axes,['Recency','Frequency','Monetary'],['ngày','hóa đơn phân biệt / khách','GBP / khách']):
        for pos,r in enumerate(profiles):
            ax.bar(pos-.18,float(r[feature+'Mean']),.34,color=COLORS[int(r['Cluster'])],alpha=.45)
            ax.bar(pos+.18,float(r[feature+'Median']),.34,color=COLORS[int(r['Cluster'])])
        ax.set_xticks(range(len(ids)),['C'+str(i) for i in ids]);ax.set_title(feature);ax.set_ylabel(unit)
    axes[0].plot([],[],color='#555',linewidth=8,alpha=.45,label='Mean');axes[0].plot([],[],color='#555',linewidth=8,label='Median xấp xỉ');axes[0].legend(frameon=False)
    fig.tight_layout(rect=[0,.05,1,.93]);save(fig,'P6_03_RFM_Mean_Median.png','Hình P6.3. Mean double và median Spark percentile_approx accuracy=10000; ba trục độc lập, không so trực tiếp đơn vị R/F/M.')
    fig,axes=plt.subplots(1,3,figsize=(16,5.8));fig.suptitle('Toàn bộ khách hàng theo nhãn phân cụm đã nghiệm thu',fontsize=17,fontweight='bold')
    pairs=[('Recency','Frequency','ngày','hóa đơn phân biệt'),('Recency','Monetary','ngày','GBP'),('Frequency','Monetary','hóa đơn phân biệt','GBP')]
    for ax,(x,y,xunit,yunit) in zip(axes,pairs):
        for c in ids:
            group=[r for r in people if int(r['Cluster'])==c]
            ax.scatter([float(r[x]) for r in group],[float(r[y]) for r in group],s=9,alpha=.45,color=COLORS[c],label='C'+str(c),edgecolors='none')
        ax.set_xscale('log');ax.set_yscale('log');ax.set_xlabel(x+' ('+xunit+'; log10 axis)');ax.set_ylabel(y+' ('+yunit+'; log10 axis)');ax.legend(frameon=False,markerscale=2)
    fig.tight_layout(rect=[0,.05,1,.93]);save(fig,'P6_04_Customer_RFM_Pairs.png','Hình P6.4. Tất cả khách trong CSV, không lấy mẫu/bỏ outlier; trục log10 chỉ để hiển thị, không fit lại hoặc đổi RFM.')
    meta=dict(status='complete',run_id=result['run_id'],observed_at=datetime.now(timezone.utc).isoformat(),matplotlib=matplotlib.__version__,source_manifest_sha256=hashlib.sha256((a.bundle/'manifest.json').read_bytes()).hexdigest(),charts=charts)
    write_export(a.out/'manifest.json',json.dumps(meta,ensure_ascii=False,indent=2).encode('utf-8'));print(json.dumps(meta,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
