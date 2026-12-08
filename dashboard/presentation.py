"""Six task-focused views, using only the verified bounded bundle."""
from datetime import date
from decimal import Decimal
from html import escape
import json
import re
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dashboard.analytics import global_kpis,kpis,filter_customers,export_customers
from dashboard.components import header,metrics,money,plot,color_map,profiles_table,scatter,table,insight,segment_cards,FEATURES,COLORS
from dashboard.formatting import number,percent,compact_money,numeric_summary

VARIANTS={'raw':'Dữ liệu gốc','standard':'Chuẩn hóa','log_standard':'Log1p + chuẩn hóa'}
ALGORITHMS={'kmeans':'K-means','bisecting':'Bisecting K-means'}
REASONS={'csv_structure_invalid':'Cấu trúc CSV lỗi','customer_id_invalid':'Thiếu hoặc sai mã khách',
    'invoice_or_date_invalid':'Hóa đơn hoặc ngày không hợp lệ','cancelled_invoice':'Hóa đơn hủy',
    'quantity_invalid':'Số lượng không hợp lệ','unit_price_invalid':'Đơn giá không hợp lệ','line_amount_invalid':'Giá trị dòng không hợp lệ'}
COLUMNS={'InvoiceNo':'Mã hóa đơn','StockCode':'Mã sản phẩm','Description':'Mô tả','Quantity':'Số lượng','InvoiceDate':'Ngày giao dịch','UnitPrice':'Đơn giá','CustomerID':'Mã khách','Country':'Quốc gia'}

def period(d):
    p=d.manifest['source_period']
    return 'Dữ liệu lịch sử '+date.fromisoformat(p['date_min'][:10]).strftime('%d/%m/%Y')+' – '+date.fromisoformat(p['date_max'][:10]).strftime('%d/%m/%Y')

def reference_date(d):return date.fromisoformat(d.manifest['analysis_date']).strftime('%d/%m/%Y')

def short_labels(d):
    labels={r.Cluster:r.SegmentName.removeprefix('Khách hàng ') for r in d.profiles.itertuples()}
    return {key:value[:1].upper()+value[1:] for key,value in labels.items()}

def overview(d):
    header('Tổng quan',period(d))
    k=global_kpis(d);p=d.profiles.copy();p['Giá trị mua']=p.MonetaryTotal.map(float)
    metrics([('Khách hàng',number(k['customers']),'Khách có giao dịch mua hợp lệ'),
        ('Giá trị mua (GBP)',compact_money(k['monetary']),money(k['monetary'],6)+' GBP'),
        ('Hóa đơn',number(k['invoices']),'Số hóa đơn mua hợp lệ phân biệt'),
        ('Phân khúc',number(k['segments']),'Các nhóm hành vi khách hàng')],key='main_kpis')
    dominant=p.loc[p.MonetaryShare.idxmax()]
    insight('<strong>'+escape(dominant.SegmentName)+'</strong> chiếm <strong>'+percent(dominant.CustomerShare)+'</strong> khách hàng, đóng góp <strong>'+percent(dominant.MonetaryShare)+'</strong> giá trị mua.')
    with st.container(key='two_panels'):
        a,b=st.columns([1,1.15])
        with a,st.container(border=True):
            st.subheader('Cơ cấu khách hàng')
            fig=go.Figure(go.Pie(labels=p.SegmentName,values=p.CustomerCount,hole=.7,sort=False,
                marker_colors=[COLORS[int(c)] for c in p.Cluster],
                customdata=[[number(r.CustomerCount),percent(r.CustomerShare)] for r in p.itertuples()],
                textinfo='none',hovertemplate='%{label}<br>%{customdata[0]} khách · %{customdata[1]}<extra></extra>'))
            fig.update_layout(legend=dict(orientation='h',y=-.12,x=0),annotations=[dict(text='<b>'+number(k['customers'])+'</b><br>khách hàng',x=.5,y=.5,showarrow=False,font_size=21)])
            plot(fig,'overview_donut',330)
        with b,st.container(border=True):
            st.subheader('Giá trị mua theo phân khúc')
            fig=px.bar(p,y='SegmentName',x='Giá trị mua',color='SegmentName',orientation='h',color_discrete_map=color_map(d),
                custom_data=['MonetaryShare'],labels={'SegmentName':'','Giá trị mua':'GBP'})
            fig.update_traces(hovertemplate='%{y}<br>%{x:,.2f} GBP<extra></extra>')
            fig.update_layout(showlegend=False,yaxis=dict(autorange='reversed'),xaxis=dict(tickformat=',.0f',nticks=4))
            plot(fig,'overview_value',330)
    with st.container(border=True):
        st.subheader('Tỷ trọng khách và giá trị mua')
        fig=go.Figure()
        for label,col,color in [('Khách hàng','CustomerShare','#3478a8'),('Giá trị mua','MonetaryShare','#bd662e')]:
            fig.add_bar(name=label,x=p.SegmentName,y=p[col]*100,marker_color=color,hovertemplate='%{x}<br>%{y:.2f}%<extra>'+label+'</extra>')
        fig.update_layout(barmode='group',yaxis_title='Tỷ trọng (%)',legend=dict(orientation='h',y=1.18))
        plot(fig,'overview_share',285)
    st.subheader('Bốn phân khúc khách hàng');profiles_table(d)
    st.caption('Giá trị mua hợp lệ trong quá khứ, không phải doanh thu ròng hoặc lợi nhuận.')

def quality(d):
    header('Chất lượng dữ liệu','Theo dõi các dòng hàng từ dữ liệu gốc đến tập khách hàng phân tích.')
    q=d.json['data_quality.json']
    metrics([('Dòng ban đầu',number(q['raw_count']),None),('Dòng hợp lệ',number(q['clean_count']),None),
        ('Dòng bị loại',number(q['rejected_count']),None),('Tỷ lệ giữ lại',percent(q['retained_fraction']),None)],key='main_kpis')
    stages=['UCI Online Retail','HDFS raw','Spark ETL','Clean Parquet','RFM','Phân khúc','Dashboard']
    st.html('<div class="ux-pipeline">'+'<b>→</b>'.join('<span>'+escape(x)+'</span>' for x in stages)+'</div>')
    reasons=pd.DataFrame([{'Lý do':REASONS[k],'Bị loại đầu tiên':v,'Phát hiện tổng cộng':q['diagnostic_counts'][k]} for k,v in q['rejected_count_by_reason'].items()])
    main=reasons.loc[reasons['Bị loại đầu tiên']>0].sort_values('Bị loại đầu tiên',ascending=False)
    missing=pd.DataFrame([{'Thuộc tính':COLUMNS.get(k,k),'Dòng thiếu':v} for k,v in q['missing_by_column'].items()])
    with st.container(key='two_panels'):
        a,b=st.columns(2)
        with a,st.container(border=True):
            st.subheader('Nguyên nhân loại bỏ')
            fig=px.bar(main,x='Bị loại đầu tiên',y='Lý do',orientation='h',color_discrete_sequence=['#3478a8'],text='Bị loại đầu tiên')
            fig.update_layout(yaxis=dict(autorange='reversed'),xaxis=dict(title='Dòng hàng',tickformat=',d',nticks=4,range=[0,int(main['Bị loại đầu tiên'].max())*1.3]),yaxis_title='')
            fig.update_traces(texttemplate='%{x:,d}',textposition='outside',cliponaxis=False,hovertemplate='%{y}<br>%{x:,d} dòng hàng<extra></extra>')
            plot(fig,'quality_reasons',320)
            st.caption('Mỗi dòng hàng chỉ được tính vào lý do loại bỏ đầu tiên.')
        with b,st.container(border=True):
            st.subheader('Dữ liệu còn thiếu trong nguồn')
            fig=px.bar(missing.loc[missing['Dòng thiếu']>0].sort_values('Dòng thiếu',ascending=False),x='Dòng thiếu',y='Thuộc tính',orientation='h',color_discrete_sequence=['#8e69a6'],text='Dòng thiếu')
            fig.update_traces(texttemplate='%{x:,d}',textposition='outside',cliponaxis=False,hovertemplate='%{y}<br>%{x:,d} dòng<extra></extra>')
            fig.update_layout(yaxis=dict(autorange='reversed'),xaxis=dict(title='Dòng hàng',tickformat=',d',nticks=4,range=[0,int(missing['Dòng thiếu'].max())*1.3]),yaxis_title='')
            plot(fig,'quality_missing',320)
            st.caption('Các thuộc tính không thiếu dữ liệu được lưu trong bảng chi tiết.')
    with st.expander('Chi tiết kiểm tra và quy tắc xử lý'):
        st.write('**Đối soát số dòng:** '+number(q['raw_count'])+' = '+number(q['clean_count'])+' + '+number(q['rejected_count']))
        table(reasons)
        st.caption('Phát hiện tổng cộng có thể chồng lấn; không cộng cột này để suy ra số dòng bị loại.')
        table(missing)
        duplicates=pd.DataFrame([dict(Phạm_vi=label,**q[key]) for label,key in [('Trước xử lý','duplicate_normalized_raw'),('Sau xử lý','duplicate_clean')]]).rename(columns={'Phạm_vi':'Phạm vi','groups':'Nhóm trùng','rows_in_groups':'Dòng trong nhóm','extra_rows':'Dòng lặp thêm'})
        table(duplicates)
        st.write('Giữ tất cả dòng trùng trên 8 cột chuẩn hóa; chưa có khóa dòng hàng để phân biệt lỗi nhập với mua lặp. Không tự loại ngoại lệ.')
        schema=pd.DataFrame(q['clean_schema']['fields'])[['name','type','nullable']].rename(columns={'name':'Thuộc tính','type':'Kiểu dữ liệu','nullable':'Cho phép null'})
        table(schema)
        st.caption('Đơn giá decimal(20,6); LineAmount/Monetary decimal(38,6). Tiền được đối soát chính xác, bản sao số thực chỉ dùng vẽ biểu đồ.')

def rfm(d):
    header('Phân tích RFM','Hành vi mua hàng tại ngày tham chiếu '+reference_date(d)+'.')
    summary=numeric_summary(d.tables['rfm_summary.csv']);med=summary.set_index('feature')['median']
    metrics([('Lần mua gần nhất',number(med['Recency'])+' ngày','Trung vị Recency'),('Số lần mua',number(med['Frequency'])+' hóa đơn','Trung vị Frequency'),('Giá trị mỗi khách',money(med['Monetary'])+' GBP','Trung vị Monetary')])
    a,b=st.columns([3,2]);feature=a.selectbox('Đặc trưng',list(FEATURES),format_func=FEATURES.get,key='rfm_feature')
    log=b.toggle('Thang log10',key='rfm_log',help='Chỉ đổi trục biểu đồ; không phải biến đổi dùng huấn luyện mô hình.')
    frame=d.customers.copy();frame['Giá trị']=frame[feature].map(float)
    with st.container(key='two_panels'):
        a,b=st.columns([1.35,1])
        with a,st.container(border=True):
            st.subheader('Phân bố khách hàng')
            fig=px.histogram(frame,x='Giá trị',nbins=45,log_x=log,color_discrete_sequence=['#3478a8'],labels={'Giá trị':FEATURES[feature]})
            fig.update_layout(yaxis_title='Khách hàng',bargap=.06);plot(fig,'rfm_hist')
        with b,st.container(border=True):
            st.subheader('Độ phân tán và ngoại lệ')
            fig=px.box(frame,y='Giá trị',points='outliers',log_y=log,color_discrete_sequence=['#3478a8'],labels={'Giá trị':FEATURES[feature]})
            plot(fig,'rfm_box')
    row=summary.loc[summary.feature==feature].iloc[0]
    st.caption('Trung bình '+number(row['mean'],2)+' · Trung vị '+number(row['median'],2)+' · Độ lệch '+number(row['skewness'],2)+'. Đã hiển thị đủ '+number(len(frame))+' khách, giữ nguyên ngoại lệ.')
    st.subheader('Thống kê mô tả')
    names={'feature':'Đặc trưng','min':'Thấp nhất','p25':'P25','median':'Trung vị','p75':'P75','max':'Cao nhất','mean':'Trung bình'}
    display=summary[list(names)].copy();display['feature']=display.feature.map(FEATURES)
    table(display.rename(columns=names))
    with st.expander('Công thức và thống kê bổ sung'):
        st.write('**R:** số ngày từ lần mua gần nhất đến ngày tham chiếu. **F:** số hóa đơn phân biệt của khách. **M:** tổng giá trị mua hợp lệ của khách.')
        st.caption('Ngày tham chiếu: '+date.fromisoformat(d.manifest['analysis_date']).strftime('%d/%m/%Y')+'. Quantile Spark xấp xỉ, sai số hạng ≤ 0,001; độ lệch chuẩn mẫu. Log10 ở trên chỉ thay trục hiển thị.')
        table(summary.rename(columns={'feature':'Đặc trưng','count':'Số khách','p95':'P95','p99':'P99','stddev':'Độ lệch chuẩn','skewness':'Độ lệch','iqr_outlier_customers':'Khách ngoài IQR','unit':'Đơn vị'}))
    with st.expander('Xem bảng RFM mẫu'):
        customer_table(d.customers.head(8))

def model_frame(d):
    frame=d.tables['model_metrics.csv'].copy()
    for col in ['requested_k','actual_k','seed','min_cluster_size']:frame[col]=frame[col].map(int)
    for col in ['silhouette_native','silhouette_reference','fit_seconds']:frame[col]=pd.to_numeric(frame[col],errors='raise')
    return frame

def models(d):
    header('Đánh giá mô hình','Chọn phân khúc có ý nghĩa từ chất lượng phân tách, quy mô nhóm và khả năng diễn giải.')
    choice=d.json['model_selection.json'];chosen=choice['selected_metrics'];df=model_frame(d)
    metrics([('Mô hình chọn',ALGORITHMS[chosen['algorithm']],VARIANTS[chosen['feature_variant']]),
        ('Số phân khúc',number(chosen['actual_k']),None),('Silhouette',number(chosen['silhouette_native'],4),'Trong không gian Log1p + chuẩn hóa'),
        ('Cụm nhỏ nhất',number(chosen['min_cluster_size'])+' khách',None)],key='main_kpis')
    insight('<strong>Log1p + chuẩn hóa</strong> giúp các nhóm cân đối và dễ diễn giải hơn baseline. K='+number(chosen['actual_k'])+' tách thêm hành vi mua gần đây; không phải lựa chọn có Silhouette cao nhất.')
    with st.expander('Khám phá toàn bộ thử nghiệm'):
        a,b,c=st.columns([2,2,1]);alg=a.multiselect('Thuật toán',sorted(df.algorithm.unique()),default=sorted(df.algorithm.unique()),format_func=ALGORITHMS.get,key='model_algorithms')
        variants=b.multiselect('Đặc trưng thử nghiệm',sorted(df.feature_variant.unique()),default=sorted(df.feature_variant.unique()),format_func=VARIANTS.get,key='model_variants')
        ks=c.multiselect('Số cụm K',sorted(df.requested_k.unique()),default=sorted(df.requested_k.unique()),key='model_k')
        selected=df.loc[df.algorithm.isin(alg)&df.feature_variant.isin(variants)&df.requested_k.isin(ks)]
        display=selected[['algorithm','feature_variant','requested_k','actual_k','silhouette_native','silhouette_reference','min_cluster_size']].copy()
        display.algorithm=display.algorithm.map(ALGORITHMS);display.feature_variant=display.feature_variant.map(VARIANTS)
        table(display.rename(columns={'algorithm':'Thuật toán','feature_variant':'Đặc trưng','requested_k':'K yêu cầu','actual_k':'K thực tế','silhouette_native':'Native','silhouette_reference':'Reference','min_cluster_size':'Cụm nhỏ nhất'}),{'Native':lambda x:number(x,4),'Reference':lambda x:number(x,4)})
        st.caption(number(len(selected))+' / '+number(len(df))+' ứng viên khớp điều kiện.')
    a,b=st.columns([1,1]);mode=a.radio('Cách đánh giá',['Native silhouette','Reference silhouette'],horizontal=True,key='score_space')
    if mode.startswith('Native'):
        space=b.selectbox('Không gian đặc trưng',['log_standard','standard'],format_func=VARIANTS.get,key='model_space')
    else:
        space='log_standard';b.caption('Không gian tham chiếu');b.write('**Log1p + chuẩn hóa**')
    score='silhouette_native' if mode.startswith('Native') else 'silhouette_reference'
    compared=selected.loc[selected.feature_variant==space] if score=='silhouette_native' else selected
    with st.container(key='two_panels'):
        a,b=st.columns([1.15,1])
        with a,st.container(border=True):
            st.subheader('Silhouette theo số cụm')
            if compared.empty:st.info('Không có ứng viên khớp bộ lọc. Chọn thêm thuật toán, đặc trưng hoặc K.')
            else:
                chart=compared.copy();chart['Thuật toán']=chart.algorithm.map(ALGORITHMS);chart['Đặc trưng']=chart.feature_variant.map(VARIANTS)
                if score=='silhouette_native':
                    fig=px.line(chart.sort_values('requested_k'),x='requested_k',y=score,color='Thuật toán',markers=True,color_discrete_sequence=['#2454c6','#318877'],labels={'requested_k':'Số cụm K',score:'Silhouette'})
                else:fig=px.line(chart.sort_values('requested_k'),x='requested_k',y=score,color='Đặc trưng',line_dash='Thuật toán',markers=True,labels={'requested_k':'Số cụm K',score:'Silhouette'})
                fig.update_traces(hovertemplate='K=%{x}<br>Silhouette: %{y:.4f}<extra>%{fullData.name}</extra>')
                fig.add_vline(x=chosen['requested_k'],line_dash='dot',line_color='#bd662e',annotation_text='K='+number(chosen['requested_k'])+' được chọn',annotation_position='top right')
                fig.update_layout(xaxis_title='Số cụm K',yaxis_title='Silhouette',legend=dict(orientation='h',y=-.22))
                fig.update_yaxes(tickformat='.2f');plot(fig,'model_scores',355)
            st.caption('Native: so sánh trong cùng không gian đặc trưng.' if score=='silhouette_native' else 'Reference: cùng không gian Log1p + chuẩn hóa; chỉ là góc nhìn đối chứng.')
        with b,st.container(border=True):
            st.subheader('Cơ cấu cụm sau cải tiến')
            baseline=df.loc[(df.algorithm=='kmeans')&(df.requested_k==chosen['requested_k'])]
            fig=go.Figure();ranked={r.feature_variant:sorted(json.loads(r.cluster_sizes).values(),reverse=True) for r in baseline.itertuples()}
            rank_colors=['#2454c6','#6c8fd9','#a7bee9','#dce5f5','#e8edf4','#edf1f8','#f2f5fa','#f6f8fb']
            for rank in range(max(map(len,ranked.values()))):
                fig.add_bar(name='Nhóm '+number(rank+1),y=[VARIANTS[v] for v in ranked],x=[counts[rank] if rank<len(counts) else 0 for counts in ranked.values()],orientation='h',marker_color=rank_colors[rank%len(rank_colors)],hovertemplate='%{y}<br>%{x:,d} khách<extra>%{fullData.name}</extra>')
            fig.update_layout(barmode='stack',xaxis=dict(title='Khách hàng',tickformat=',d',nticks=4),showlegend=False,yaxis=dict(autorange='reversed'));plot(fig,'model_balance',355)
            st.caption('Nhóm xếp theo quy mô trong mỗi mô hình; không đồng nhất nhãn giữa các mô hình.')
    with st.expander('Độ ổn định và tham số mô hình'):
        rows=[]
        for item in d.json['stability.json']:
            metric=item.get('metric') or {};rows.append({'Seed':item['seed'],'Silhouette':metric.get('silhouette_native'),'ARI so với seed mặc định':item.get('ari_vs_default')})
        table(pd.DataFrame(rows),{'Silhouette':lambda x:number(x,4),'ARI so với seed mặc định':lambda x:number(x,4)})
        st.caption('ARI bất biến với hoán vị nhãn. Nhiều seed hỗ trợ kiểm tra độ ổn định, không chứng minh ổn định tuyệt đối.')
        st.write('K=2 chia nhóm mua ít/nhiều; K=3 đơn giản hơn và điểm nhỉnh hơn K được chọn. Số nhóm cuối cùng ưu tiên diễn giải hành vi và tránh các cụm quá nhỏ.')
        st.caption('Giới hạn vòng lặp '+number(chosen['max_iter'])+'; số vòng ghi nhận '+number(chosen.get('num_iter',0))+'. Chưa khẳng định hội tụ.')
        st.json(chosen['parameters'])

def suggested_kpi_summary(value):
    summary=value.split(';',1)[0]
    prefix='Đề xuất:'
    return summary[len(prefix):].lstrip() if summary.startswith(prefix) else summary

def segments(d):
    header('Phân khúc khách hàng','Hành vi tại ngày tham chiếu '+reference_date(d)+' và hướng chăm sóc đề xuất.')
    segment_cards(d)
    labels=short_labels(d)
    selected=st.multiselect('Phân khúc phân tích',list(labels),default=list(labels),format_func=labels.get,key='segment_clusters')
    frame=filter_customers(d.customers,clusters=selected)
    if frame.empty:st.info('Chọn một hoặc nhiều phân khúc để khám phá hành vi khách hàng.');return
    p=d.profiles.loc[d.profiles.Cluster.isin(selected)]
    with st.container(border=True):
        st.subheader('Hành vi mua hàng của nhóm')
        a,b=st.columns([2,1]);feature=a.selectbox('So sánh đặc trưng',list(FEATURES),format_func=FEATURES.get,key='segment_feature')
        stat=b.radio('Thống kê',['Median','Mean'],format_func=lambda s:'Trung vị' if s=='Median' else 'Trung bình',horizontal=True,key='segment_stat')
        fig=px.bar(p,x='SegmentName',y=feature+stat,color='SegmentName',color_discrete_map=color_map(d),labels={'SegmentName':'',feature+stat:FEATURES[feature]})
        fig.update_layout(showlegend=False);plot(fig,'segment_rfm',300)
        with st.expander('Xem mean và median RFM'):
            table(p[['SegmentName','RecencyMean','RecencyMedian','FrequencyMean','FrequencyMedian','MonetaryMean','MonetaryMedian']].rename(columns={'SegmentName':'Phân khúc','RecencyMean':'R trung bình (ngày)','RecencyMedian':'R trung vị (ngày)','FrequencyMean':'F trung bình','FrequencyMedian':'F trung vị','MonetaryMean':'M trung bình (GBP)','MonetaryMedian':'M trung vị (GBP)'}))
    with st.container(border=True):
        st.subheader('Khám phá từng khách hàng');scatter(d,frame,'segment_pairs')
    st.subheader('Chiến lược chăm sóc')
    st.caption('Đề xuất thử nghiệm; KPI chưa được đo. Dữ liệu không xác nhận khách đã rời bỏ.')
    for row in d.strategies.loc[d.strategies.Cluster.isin(selected)].to_dict('records'):
        with st.container(border=True):
            st.subheader(row['SegmentName'])
            st.write(row['Strategy'].split(';')[0].rstrip('.')+'.')
            st.write('**KPI đề xuất:** '+suggested_kpi_summary(row['SuggestedKPI']))
            with st.expander('Xem đầy đủ chiến lược và giới hạn'):
                st.write(row['Strategy']);st.write(row['SuggestedKPI']);st.caption(row['Limitation'])

def parse_money(value):
    value=value.strip()
    if ',' in value:
        if not re.fullmatch(r'[+-]?(?:[0-9]{1,3}(?:\.[0-9]{3})+|[0-9]+),[0-9]{1,6}',value):raise ValueError('Invalid Vietnamese money')
        return Decimal(value.replace('.','').replace(',','.'))
    # Vietnamese grouping wins in the ambiguous 1.000 case. A decimal with
    # three fractional digits can be entered explicitly as 1,000 instead.
    if re.fullmatch(r'[+-]?[0-9]{1,3}(?:\.[0-9]{3})+',value):return Decimal(value.replace('.',''))
    return Decimal(value)

def customer_table(frame,height=None):
    kwargs={} if height is None else dict(height=height)
    display=frame[['CustomerID','SegmentName','Recency','Frequency','Monetary','LastPurchaseDate']].copy()
    display['LastPurchaseDate']=display.LastPurchaseDate.map(date.fromisoformat)
    table(display,{'Monetary':lambda x:money(x,2),'LastPurchaseDate':lambda x:x.strftime('%d/%m/%Y')},column_config={'CustomerID':'Mã khách','SegmentName':'Phân khúc','Recency':'R (ngày)','Frequency':'F (hóa đơn)','Monetary':'M (GBP)','LastPurchaseDate':'Mua gần nhất'},**kwargs)

def customers(d):
    header('Tra cứu khách hàng','Tìm khách hàng và khám phá hành vi mua trong dữ liệu lịch sử.')
    frame=d.customers;labels=short_labels(d)
    if 'customer_filter_generation' not in st.session_state:st.session_state['customer_filter_generation']=0
    generation=st.session_state['customer_filter_generation'];widget_key=lambda name:f'{name}_{generation}'
    def reset():st.session_state['customer_filter_generation']+=1
    with st.container(border=True):
        a,b=st.columns([1,2.4]);cid=a.text_input('CustomerID',key=widget_key('customer_id'),placeholder='Nhập mã khách hàng')
        clusters=b.multiselect('Phân khúc',list(labels),default=list(labels),format_func=labels.get,key=widget_key('customer_clusters'))
        with st.expander('Bộ lọc nâng cao R/F/M'):
            a,b=st.columns(2)
            recency=a.slider('Lần mua gần nhất (ngày)',int(frame.Recency.min()),int(frame.Recency.max()),(int(frame.Recency.min()),int(frame.Recency.max())),key=widget_key('recency_range'))
            frequency=b.slider('Số hóa đơn',int(frame.Frequency.min()),int(frame.Frequency.max()),(int(frame.Frequency.min()),int(frame.Frequency.max())),key=widget_key('frequency_range'))
            a,b=st.columns(2)
            low=a.text_input('Giá trị mua từ (GBP)',value=money(min(frame.Monetary),6),key=widget_key('monetary_low'))
            high=b.text_input('Giá trị mua đến (GBP)',value=money(max(frame.Monetary),6),key=widget_key('monetary_high'))
            st.caption('Dấu chấm nhóm nghìn: 1.000 = 1000; dấu phẩy thập phân: 1.234,50. Cũng nhận 1234.50; giữ chính xác 6 số lẻ.')
        st.button('Đặt lại bộ lọc',key='reset_filters',on_click=reset)
    try:filtered=filter_customers(frame,clusters=clusters,customer_id=cid,recency=recency,frequency=frequency,monetary=(parse_money(low),parse_money(high)))
    except (ValueError,ArithmeticError):st.warning('Khoảng giá trị mua chưa hợp lệ. Kiểm tra số nhập và cận dưới không vượt cận trên.');return
    values=kpis(filtered)
    metrics([('Khách hàng tìm thấy',number(values['customers']),'Trên '+number(len(frame))+' khách hàng'),('Hóa đơn trong bộ lọc',number(values['frequency']),None),('Giá trị mua (GBP)',compact_money(values['monetary']),money(values['monetary'],6)+' GBP chính xác')])
    if filtered.empty:
        st.info('Chưa tìm thấy khách hàng. Thử mã khác, mở rộng điều kiện hoặc đặt lại bộ lọc.');return
    st.subheader('Kết quả tra cứu');customer_table(filtered,height=340)
    st.download_button('Tải danh sách CSV',data=export_customers(filtered),file_name='khach_hang_da_loc.csv',mime='text/csv',key='download_customers')
    selected=st.selectbox('Xem chi tiết khách hàng',filtered.CustomerID.tolist(),index=None,placeholder='Chọn mã khách hàng',key=widget_key('selected_customer'))
    if selected is not None:
        person=filtered.loc[filtered.CustomerID==selected].iloc[0];strategy=d.strategies.loc[d.strategies.Cluster==person.Cluster].iloc[0]
        with st.container(border=True):
            st.subheader('Khách '+person.CustomerID+' · '+person.SegmentName)
            st.write('Lần mua cuối cách ngày '+reference_date(d)+' '+number(person.Recency)+' ngày · '+number(person.Frequency)+' hóa đơn · '+money(person.Monetary)+' GBP')
            st.caption('Lần mua cuối: '+date.fromisoformat(person.LastPurchaseDate).strftime('%d/%m/%Y'))
            st.write(strategy.Strategy.split(';')[0].rstrip('.')+'.')
            st.caption('KPI đề xuất, chưa đo: '+suggested_kpi_summary(strategy.SuggestedKPI))
    with st.expander('Thông tin xuất CSV'):
        st.caption('UTF-8, tên nhóm tiếng Việt; giữ mã khách dạng chuỗi và tiền đủ 6 số lẻ. Khi nhập Excel, chọn kiểu Text cho CustomerID để giữ số 0 đầu. Dữ liệu là RFM tổng hợp, không gồm lịch sử từng hóa đơn hoặc sản phẩm.')
