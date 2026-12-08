"""Local-only interactive customer segmentation dashboard."""
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
import streamlit as st
from dashboard.data_loader import load_bundle,BundleError
import logging

st.set_page_config(page_title='Phân tích khách hàng',layout='wide',initial_sidebar_state='expanded')
st.html('<style>'+(ROOT/'dashboard/styles.css').read_text(encoding='utf-8')+'</style>')
with st.sidebar:
    with st.container(key='brand'):
        st.subheader('Phân tích khách hàng')
        st.caption('UCI Online Retail')
navigation=st.navigation([
    st.Page('views/overview.py',title='Tổng quan',default=True),
    st.Page('views/quality.py',title='Chất lượng dữ liệu'),
    st.Page('views/rfm.py',title='Phân tích RFM'),
    st.Page('views/models.py',title='Đánh giá mô hình'),
    st.Page('views/segments.py',title='Phân khúc khách hàng'),
    st.Page('views/customers.py',title='Tra cứu khách hàng')],position='hidden')
with st.sidebar:
    for path,title in [('overview','Tổng quan'),('quality','Chất lượng dữ liệu'),('rfm','Phân tích RFM'),
        ('models','Đánh giá mô hình'),('segments','Phân khúc khách hàng'),('customers','Tra cứu khách hàng')]:
        st.page_link('views/'+path+'.py',label=title)
st.session_state.pop('_verified_bundle',None)
try:data=load_bundle()
except BundleError as exc:
    logging.getLogger(__name__).error('Dashboard data verification failed: %s',exc)
    st.error('Không thể mở dữ liệu phân tích. Bộ dữ liệu bị thiếu, đã thay đổi hoặc không đúng phiên bản.')
    st.info('Kiểm tra bộ dữ liệu được cấu hình hoặc liên hệ người quản trị để khôi phục bản hợp lệ.');st.stop()
st.session_state['_verified_bundle']=data
with st.sidebar:
    with st.expander('Thông tin dữ liệu'):
        st.write('Nguồn: UCI Online Retail')
        st.caption('Tham chiếu RFM: '+data.manifest['analysis_date'])
        st.write('Run: '+data.manifest['run_id']);st.write('Model: '+data.manifest['selected_model_id'])
        st.caption('Schema: '+data.manifest['schema_version'])
        from dashboard.data_loader import ACCEPTED_MANIFEST_SHA
        st.caption('SHA-256: '+ACCEPTED_MANIFEST_SHA)
with st.container(key='workspace'):navigation.run()
