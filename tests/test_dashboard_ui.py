"""P7 UX regressions: numeric sorting, locale, disclosure, and rerun hygiene."""
from pathlib import Path
from decimal import Decimal
import importlib.util
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
AVAILABLE=importlib.util.find_spec('streamlit') is not None

@unittest.skipUnless(AVAILABLE,'P7 dependencies required')
class DashboardUX(unittest.TestCase):
    def test_segment_kpi_summary_omits_source_prefix_and_keeps_full_disclosure(self):
        from streamlit.testing.v1 import AppTest
        from dashboard.data_loader import load_bundle
        d=load_bundle();original=d.strategies.copy(deep=True)
        at=AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
        at.switch_page('views/segments.py').run()
        self.assertFalse(at.exception);self.assertFalse(at.error)
        summaries=[x.value for x in at.markdown if x.value.startswith('**KPI đề xuất:** ')]
        self.assertEqual(summaries,[
            '**KPI đề xuất:** tỷ lệ mua lại 60 ngày = khách có mua mới / khách đủ cửa sổ theo dõi',
            '**KPI đề xuất:** tỷ lệ duy trì mua 60 ngày',
            '**KPI đề xuất:** tỷ lệ phát sinh hóa đơn tiếp theo trong 30/60 ngày',
            '**KPI đề xuất:** tỷ lệ tái mua 60 ngày = người có mua mới / người đủ cửa sổ theo dõi',
        ])
        disclosed=[x.value for x in at.markdown]
        for source in original.SuggestedKPI:self.assertIn(source,disclosed)
        self.assertTrue(at.session_state['_verified_bundle'].strategies.equals(original))

    def test_customer_kpi_summary_omits_source_prefix(self):
        from streamlit.testing.v1 import AppTest
        from dashboard.data_loader import load_bundle
        d=load_bundle();person=d.customers.loc[d.customers.Cluster==0].iloc[0]
        at=AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
        at.switch_page('views/customers.py').run()
        at.selectbox(key='selected_customer_0').select(person.CustomerID).run()
        self.assertFalse(at.exception);self.assertFalse(at.error)
        summaries=[x.value for x in at.caption if x.value.startswith('KPI đề xuất, chưa đo: ')]
        self.assertEqual(summaries,[
            'KPI đề xuất, chưa đo: tỷ lệ mua lại 60 ngày = khách có mua mới / khách đủ cửa sổ theo dõi',
        ])

    def test_kpi_summary_removes_only_one_leading_prefix(self):
        from dashboard.presentation import suggested_kpi_summary
        for source,expected in [
            ('Đề xuất: tỷ lệ mua lại 60 ngày; so với đối chứng.','tỷ lệ mua lại 60 ngày'),
            ('tỷ lệ duy trì mua 60 ngày; giới hạn theo dõi.','tỷ lệ duy trì mua 60 ngày'),
            ('Đề xuất: Đề xuất: giữ nguyên nội dung','Đề xuất: giữ nguyên nội dung'),
            ('tỷ lệ mua lại; Đề xuất: không thuộc tóm tắt','tỷ lệ mua lại'),
            ('tỷ lệ Đề xuất: trong nội dung','tỷ lệ Đề xuất: trong nội dung'),
        ]:
            with self.subTest(source=source):self.assertEqual(suggested_kpi_summary(source),expected)

    def test_vietnamese_display_and_numeric_summary(self):
        from dashboard.formatting import number,percent,compact_money,numeric_summary
        from dashboard.data_loader import load_bundle
        self.assertEqual(number(4338),'4.338')
        self.assertEqual(number(Decimal('8911407.904000'),2),'8.911.407,90')
        self.assertEqual(number(.499031588574,4),'0,4990')
        self.assertEqual(percent(Decimal('.650889')),'65,09%')
        self.assertEqual(compact_money(Decimal('8911407.904000')),'8,91 triệu')
        d=load_bundle();original=d.tables['rfm_summary.csv'];frame=numeric_summary(original)
        self.assertEqual(frame.sort_values('mean').feature.tolist(),['Frequency','Recency','Monetary'])
        self.assertTrue(all(isinstance(v,str) for v in original['mean']))

    def test_rerun_does_not_grow_sys_path(self):
        from streamlit.testing.v1 import AppTest
        at=AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
        before=sys.path.count(str(ROOT));at.run();at.run()
        self.assertFalse(at.exception)
        self.assertEqual(sys.path.count(str(ROOT)),before)

    def test_grouped_integer_money_is_unambiguous(self):
        from dashboard.presentation import parse_money
        from streamlit.testing.v1 import AppTest
        self.assertEqual(parse_money('1.000'),Decimal('1000'))
        self.assertEqual(parse_money('1.234.567'),Decimal('1234567'))
        self.assertEqual(parse_money('1234.50'),Decimal('1234.50'))
        self.assertEqual(parse_money('1.000000'),Decimal('1.000000'))

    def test_reference_space_is_unambiguous(self):
        from streamlit.testing.v1 import AppTest
        at=AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
        at.switch_page('views/models.py').run()
        at.selectbox(key='model_space').select('standard').run()
        at.radio(key='score_space').set_value('Reference silhouette').run()
        self.assertFalse(at.exception)
        self.assertFalse(any(x.key=='model_space' for x in at.selectbox))
        self.assertTrue(any('Không gian tham chiếu' in x.value for x in at.caption))

    def test_all_views_hide_project_management_and_keep_display_types(self):
        from streamlit.testing.v1 import AppTest
        at=AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
        self.assertEqual(len(at.metric),4)
        for page in ['overview','quality','rfm','models','segments','customers']:
            at.switch_page('views/'+page+'.py').run()
            with self.subTest(page=page):
                self.assertFalse(at.exception);self.assertFalse(at.error)
                text=' '.join(str(x.value) for group in [at.markdown,at.caption,at.info,at.warning] for x in group)
                for forbidden in ['AC-01','AC-10','giảng viên','Codex','C:\\Users']:
                    self.assertNotIn(forbidden,text)
                self.assertFalse(at.sidebar.info);self.assertFalse(at.sidebar.success)
                if page=='rfm':
                    self.assertTrue(__import__('pandas').api.types.is_numeric_dtype(at.dataframe[0].value['Trung bình']))
                if page=='segments':self.assertTrue(at.toggle(key='segment_pairs_log').value)

    def test_vietnamese_money_range_preserves_exact_export(self):
        from streamlit.testing.v1 import AppTest
        from dashboard.data_loader import load_bundle
        from dashboard.formatting import number
        from dashboard.analytics import filter_customers,export_customers
        from dashboard.presentation import parse_money
        d=load_bundle();person=d.customers.iloc[0]
        at=AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
        at.switch_page('views/customers.py').run()
        at.text_input(key='customer_id_0').set_value(person.CustomerID)
        exact=number(person.Monetary,6)
        at.text_input(key='monetary_low_0').set_value(exact)
        at.text_input(key='monetary_high_0').set_value(exact).run()
        self.assertFalse(at.exception);self.assertEqual(len(at.dataframe[0].value),1)
        self.assertEqual(parse_money(exact),person.Monetary)
        original=export_customers(filter_customers(d.customers,customer_id=person.CustomerID))
        result=export_customers(filter_customers(d.customers,customer_id=person.CustomerID,monetary=(parse_money(exact),parse_money(exact))))
        self.assertEqual(result,original)
        at.text_input(key='monetary_low_0').set_value('abc').run()
        self.assertTrue(at.warning);self.assertEqual(len(at.metric),0)

if __name__=='__main__':unittest.main(verbosity=2)
