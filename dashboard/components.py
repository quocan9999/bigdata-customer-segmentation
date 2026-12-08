"""Consistent Vietnamese analytics components on native Streamlit."""
from html import escape
from decimal import Decimal
import pandas as pd
import streamlit as st
import plotly.express as px
from dashboard.formatting import number,percent,compact_money

COLORS={0:'#3478a8',1:'#bd662e',2:'#318877',3:'#8e69a6'}
FEATURES={'Recency':'Recency (ngày)','Frequency':'Frequency (hóa đơn/khách)','Monetary':'Monetary (GBP/khách)'}
SHORT_FEATURES={'Recency':'Lần mua gần nhất','Frequency':'Số lần mua','Monetary':'Giá trị mua'}

def current_data():return st.session_state['_verified_bundle']
def header(title,description):
    st.title(title);st.caption(description)
def money(value,digits=2):return number(value,digits)
def metrics(items,key=None):
    with st.container(key=key):
        for col,(label,value,helptext) in zip(st.columns(len(items)),items):
            col.metric(label,value,help=helptext,border=True)

def table(frame,formats=None,**kwargs):
    # Display formats do not convert the numeric Arrow data used for sorting.
    formats={} if formats is None else dict(formats)
    for col in frame.columns:
        if col not in formats:
            if pd.api.types.is_bool_dtype(frame[col]):formats[col]=lambda x:'Có' if x else 'Không'
            elif pd.api.types.is_integer_dtype(frame[col]):formats[col]=lambda x:number(x)
            elif pd.api.types.is_numeric_dtype(frame[col]):formats[col]=lambda x:number(x,2)
            elif any(isinstance(x,Decimal) for x in frame[col]):formats[col]=lambda x:number(x,2)
    st.dataframe(frame.style.format(formats,na_rep='—'),hide_index=True,width='stretch',**kwargs)

def plot(fig,key,height=340):
    fig.update_layout(template='plotly_white',height=height,separators=',.',
        font=dict(family='Arial, sans-serif',size=13,color='#526176'),
        margin=dict(l=8,r=18,t=25,b=30),paper_bgcolor='white',plot_bgcolor='white',
        legend_title_text='',legend=dict(font_size=12),hoverlabel=dict(font_size=13),
        title_font=dict(size=15,color='#16243a'))
    fig.update_xaxes(zeroline=False,showline=False,gridcolor='#edf1f5')
    fig.update_yaxes(zeroline=False,showline=False,gridcolor='#edf1f5')
    st.plotly_chart(fig,width='stretch',key=key,config=dict(displaylogo=False,modeBarButtonsToRemove=['lasso2d','select2d']))

def color_map(data):return {r.SegmentName:COLORS[r.Cluster] for r in data.profiles.itertuples()}
def profiles_table(data,frame=None):
    frame=data.profiles if frame is None else frame
    display=frame[['SegmentName','CustomerCount','CustomerShare','MonetaryTotal','MonetaryShare']].rename(columns={
        'SegmentName':'Phân khúc','CustomerCount':'Khách hàng','CustomerShare':'Tỷ trọng khách',
        'MonetaryTotal':'Giá trị mua (GBP)','MonetaryShare':'Tỷ trọng giá trị'})
    table(display,{'Tỷ trọng khách':percent,'Tỷ trọng giá trị':percent})

def insight(text):st.html('<div class="ux-insight">'+text+'</div>')
def behavior(row):return 'Lần mua cuối cách ngày tham chiếu '+number(row.RecencyMedian)+' ngày · '+number(row.FrequencyMedian)+' hóa đơn/khách (trung vị)'
def segment_cards(data):
    cards=[]
    for r in data.profiles.itertuples():
        cards.append('<article class="ux-segment" style="--segment:'+COLORS[r.Cluster]+'">'
            '<h3>'+escape(r.SegmentName)+'</h3><div class="ux-count">'+number(r.CustomerCount)+'</div>'
            '<p>khách hàng · '+percent(r.CustomerShare)+'</p><p><strong>'+compact_money(r.MonetaryTotal)+' GBP</strong></p>'
            '<p class="ux-behavior">'+escape(behavior(r))+'</p></article>')
    st.html('<div class="ux-segments">'+''.join(cards)+'</div>')

def scatter(data,frame,key):
    a,b,c=st.columns([2,2,2])
    x=a.selectbox('Trục ngang',list(FEATURES),format_func=FEATURES.get,key=key+'_x')
    y=b.selectbox('Trục dọc',list(FEATURES),index=2,format_func=FEATURES.get,key=key+'_y')
    log=c.toggle('Thang log10',value=True,key=key+'_log',help='Mở rộng phần giá trị thấp để dễ quan sát. Không biến đổi dữ liệu hay mô hình.')
    chart=frame.copy();chart['MonetaryChart']=chart.Monetary.map(float)
    chart['Tiền hiển thị']=chart.Monetary.map(lambda x:number(x,2))
    chart['R hiển thị']=chart.Recency.map(number);chart['F hiển thị']=chart.Frequency.map(number)
    axis=lambda n:'MonetaryChart' if n=='Monetary' else n
    fig=px.scatter(chart,x=axis(x),y=axis(y),color='SegmentName',color_discrete_map=color_map(data),
        custom_data=['CustomerID','R hiển thị','F hiển thị','Tiền hiển thị'],log_x=log,log_y=log,
        labels={axis(x):FEATURES[x],axis(y):FEATURES[y],'SegmentName':''})
    fig.update_traces(marker=dict(size=6,opacity=.65),hovertemplate='Khách %{customdata[0]}<br>R: %{customdata[1]} ngày<br>F: %{customdata[2]} hóa đơn<br>M: %{customdata[3]} GBP<extra>%{fullData.name}</extra>')
    fig.update_layout(legend=dict(orientation='h',y=-.22,x=0))
    plot(fig,key+'_scatter',440)
    st.caption(number(len(frame))+' khách hàng · Đủ dữ liệu, không lấy mẫu. Log10 chỉ đổi cách hiển thị.')
