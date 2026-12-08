"""Small dashboard operations, never a replacement for the Spark pipeline."""
import csv
from decimal import Decimal,localcontext
import io

EXPORT_COLUMNS=['CustomerID','Recency','Frequency','Monetary','LastPurchaseDate','AnalysisDate','Cluster','SegmentName']

def kpis(frame):
    with localcontext() as ctx:
        ctx.prec=50
        amount=sum(frame.Monetary,Decimal(0))
    return dict(customers=len(frame),frequency=sum(map(int,frame.Frequency)),monetary=amount)

def global_kpis(data):
    values=kpis(data.customers)
    quality=data.json['data_quality.json']
    chosen=data.json['model_selection.json']['selected_metrics']
    return dict(values,clean_rows=quality['clean_count'],invoices=quality['distinct_invoices'],segments=len(data.profiles),silhouette=float(chosen['silhouette_native']))

def filter_customers(frame,clusters=None,customer_id='',recency=None,frequency=None,monetary=None):
    mask=frame.CustomerID.notna()
    if clusters is not None:mask &= frame.Cluster.isin(clusters)
    if customer_id.strip():mask &= frame.CustomerID.eq(customer_id.strip())
    for name,limits in [('Recency',recency),('Frequency',frequency),('Monetary',monetary)]:
        if limits is not None:
            low,high=limits
            if name=='Monetary':
                low,high=Decimal(str(low)),Decimal(str(high))
                if not low.is_finite() or not high.is_finite():raise ValueError('Khoảng Monetary phải là số hữu hạn.')
            if low>high:raise ValueError('Cận dưới phải nhỏ hơn hoặc bằng cận trên: '+name)
            mask &= frame[name].between(low,high,inclusive='both')
    return frame.loc[mask].copy()

def export_customers(frame):
    text=io.StringIO(newline='');writer=csv.DictWriter(text,EXPORT_COLUMNS,lineterminator='\n');writer.writeheader()
    for row in frame[EXPORT_COLUMNS].to_dict('records'):
        row['CustomerID']=str(row['CustomerID']);row['Monetary']=format(row['Monetary'],'.6f');writer.writerow(row)
    return text.getvalue().encode('utf-8-sig')
