"""P7 trust, analytics and UI tests against the accepted bounded bundle."""
import csv
from decimal import Decimal
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
AVAILABLE=importlib.util.find_spec('streamlit') is not None

@unittest.skipUnless(AVAILABLE,'P7 dependencies required; run in .venv')
class DashboardData(unittest.TestCase):
    def test_trusted_load_offline_exact(self):
        from dashboard.data_loader import load_bundle,DEFAULT_BUNDLE
        with patch('socket.create_connection',side_effect=AssertionError('Network prohibited')),patch('subprocess.run',side_effect=AssertionError('Process prohibited')):
            d=load_bundle(DEFAULT_BUNDLE)
        q=json.loads((DEFAULT_BUNDLE/'validation.json').read_text())
        self.assertEqual(len(d.customers),q['profile_validation']['rfm_count'])
        self.assertEqual(sum(d.customers.Monetary),Decimal(q['profile_validation']['total_monetary']))
        self.assertTrue(all(isinstance(x,str) for x in d.customers.CustomerID))
        self.assertTrue(all(isinstance(x,Decimal) for x in d.customers.Monetary))
        self.assertNotIn('pyspark',sys.modules)

    def test_tamper_and_manifest_fail_closed(self):
        from dashboard.data_loader import load_bundle,DEFAULT_BUNDLE,BundleError
        for case in ['missing_manifest','missing_csv','incomplete','schema','model','provenance','fixture','csv_same_stat']:
            with self.subTest(case=case),tempfile.TemporaryDirectory() as temp:
                p=Path(temp)/'bundle';shutil.copytree(DEFAULT_BUNDLE,p)
                load_bundle(p) # Warm semantic cache first.
                m=json.loads((p/'manifest.json').read_text());f=p/'customer_segments.csv'
                if case=='missing_manifest':(p/'manifest.json').unlink()
                elif case=='missing_csv':f.unlink()
                elif case=='csv_same_stat':
                    stat=f.stat();b=f.read_bytes();f.write_bytes(b.replace(b'12346',b'92346',1));os.utime(f,ns=(stat.st_atime_ns,stat.st_mtime_ns))
                else:
                    if case=='incomplete':m['status']='validating'
                    elif case=='schema':m['schema_version']='other'
                    elif case=='model':m['selected_model_id']='other'
                    elif case=='fixture':m['dataset_kind']='synthetic'
                    else:m['sources']['P4']['run_id']='unrelated'
                    (p/'manifest.json').write_text(json.dumps(m))
                with self.assertRaises(BundleError):load_bundle(p)

    def test_filters_and_exact_export(self):
        import pandas as pd
        from dashboard.analytics import filter_customers,export_customers,kpis
        f=pd.DataFrame([dict(CustomerID='0007',Recency=1,Frequency=2,Monetary=Decimal('0.100001'),LastPurchaseDate='2020-01-01',AnalysisDate='2020-01-02',Cluster=0,SegmentName='Nhóm thử'),dict(CustomerID='08',Recency=4,Frequency=1,Monetary=Decimal('1.000001'),LastPurchaseDate='2019-12-29',AnalysisDate='2020-01-02',Cluster=1,SegmentName='Nhóm khác')])
        r=filter_customers(f,clusters=[0],customer_id='0007',recency=(1,3),frequency=(2,3),monetary=(Decimal('.100001'),Decimal('.100001')))
        self.assertEqual(r.CustomerID.tolist(),['0007']);self.assertEqual(kpis(r)['monetary'],Decimal('.100001'))
        rows=list(csv.DictReader(io.StringIO(export_customers(r).decode('utf-8-sig'))))
        self.assertEqual(rows[0]['CustomerID'],'0007');self.assertEqual(rows[0]['Monetary'],'0.100001');self.assertEqual(rows[0]['SegmentName'],'Nhóm thử')
        self.assertTrue(filter_customers(f,clusters=[]).empty)
        self.assertTrue(filter_customers(f,customer_id='absent').empty)
        self.assertEqual(len(filter_customers(f,clusters=[0,1])),2)
        with self.assertRaises(ValueError):filter_customers(f,monetary=(Decimal('NaN'),Decimal(1)))

    def test_global_reconciliation(self):
        from dashboard.data_loader import load_bundle,DEFAULT_BUNDLE
        from dashboard.analytics import global_kpis
        d=load_bundle(DEFAULT_BUNDLE);k=global_kpis(d)
        self.assertEqual(k['customers'],d.verified['customer_rows'])
        self.assertEqual(k['monetary'],sum(d.profiles.MonetaryTotal))
        self.assertEqual(k['frequency'],d.verified['total_frequency'])
        self.assertAlmostEqual(sum(d.profiles.CustomerShare),1)
        self.assertAlmostEqual(sum(d.profiles.MonetaryShare),1)

@unittest.skipUnless(AVAILABLE,'Streamlit AppTest requires .venv')
class DashboardUI(unittest.TestCase):
    def app(self):
        from streamlit.testing.v1 import AppTest
        return AppTest.from_file(str(ROOT/'dashboard/app.py'),default_timeout=45).run()
    def test_all_pages_and_widgets(self):
        at=self.app();self.assertFalse(at.exception);self.assertEqual(len(at.metric),4)
        for page in ['quality','rfm','models','segments','customers']:
            at.switch_page('views/'+page+'.py').run()
            with self.subTest(page=page):
                self.assertFalse(at.exception,page);self.assertFalse(at.error,page)
        at.text_input(key='customer_id_0').set_value('does-not-exist').run()
        self.assertFalse(at.exception);self.assertTrue(at.info)
        at.button(key='reset_filters').click().run()
        self.assertEqual(at.text_input(key='customer_id_1').value,'')
        at.multiselect(key='customer_clusters_1').set_value([]).run()
        self.assertTrue(at.info)
        at.button(key='reset_filters').click().run()
        self.assertTrue(at.multiselect(key='customer_clusters_2').value)
        from dashboard.data_loader import DEFAULT_BUNDLE
        with (DEFAULT_BUNDLE/'customer_segments.csv').open(encoding='utf-8',newline='') as f:person=next(csv.DictReader(f))
        at.text_input(key='customer_id_2').set_value(person['CustomerID']).run()
        self.assertFalse(at.exception)
        self.assertTrue(any(m.value=='1' for m in at.metric))

    def test_interactive_models_rfm_segments_and_combined_customer_filters(self):
        from dashboard.data_loader import load_bundle
        from dashboard.formatting import number
        d=load_bundle();at=self.app()
        at.switch_page('views/rfm.py').run()
        at.selectbox(key='rfm_feature').select('Monetary').run()
        at.toggle(key='rfm_log').set_value(True).run()
        self.assertFalse(at.exception);self.assertTrue(at.toggle(key='rfm_log').value)
        at.switch_page('views/models.py').run()
        at.multiselect(key='model_algorithms').set_value(['kmeans'])
        at.multiselect(key='model_variants').set_value(['log_standard'])
        at.multiselect(key='model_k').set_value([4]).run()
        self.assertFalse(at.exception);self.assertEqual(len(at.dataframe[0].value),1)
        at.radio(key='score_space').set_value('Reference silhouette').run()
        self.assertFalse(at.exception)
        at.multiselect(key='model_k').set_value([]).run()
        self.assertTrue(any('Không có ứng viên' in x.value for x in at.info))
        at.switch_page('views/segments.py').run()
        clusters=d.profiles.Cluster.tolist()[:2]
        at.multiselect(key='segment_clusters').set_value(clusters).run()
        self.assertEqual(len(at.dataframe[0].value),len(clusters));self.assertFalse(at.exception)
        at.multiselect(key='segment_clusters').set_value([]).run();self.assertTrue(at.info)
        at.switch_page('views/customers.py').run();p=d.customers.iloc[0]
        at.text_input(key='customer_id_0').set_value(p.CustomerID)
        at.multiselect(key='customer_clusters_0').set_value([int(p.Cluster)])
        at.slider(key='recency_range_0').set_value((int(p.Recency),int(p.Recency)))
        at.slider(key='frequency_range_0').set_value((int(p.Frequency),int(p.Frequency)))
        at.text_input(key='monetary_low_0').set_value(str(p.Monetary))
        at.text_input(key='monetary_high_0').set_value(str(p.Monetary)).run()
        self.assertFalse(at.exception);self.assertEqual(len(at.dataframe[0].value),1)
        self.assertEqual(at.dataframe[0].value.iloc[0].CustomerID,p.CustomerID)
        at.selectbox(key='selected_customer_0').select(p.CustomerID).run()
        self.assertTrue(any(p.CustomerID in x.value for x in at.subheader))
        at.button(key='reset_filters').click().run()
        self.assertEqual(at.text_input(key='customer_id_1').value,'')
        self.assertEqual(at.text_input(key='monetary_low_1').value,number(min(d.customers.Monetary),6))
        self.assertEqual(len(at.dataframe[0].value),len(d.customers))

    def test_in_session_changes_are_not_hidden(self):
        from dashboard.data_loader import DEFAULT_BUNDLE
        with tempfile.TemporaryDirectory() as temp:
            p=Path(temp)/'bundle';shutil.copytree(DEFAULT_BUNDLE,p)
            with patch.dict(os.environ,{'SEGMENT_BUNDLE_DIR':str(p)}):
                at=self.app();self.assertFalse(at.exception);self.assertEqual(len(at.metric),4)
                f=p/'segment_profiles.csv';original=f.read_bytes();f.write_bytes(original.replace(b'1164',b'9164',1))
                at.run();self.assertTrue(at.error);self.assertEqual(len(at.metric),0)
                f.write_bytes(original);at.run();self.assertFalse(at.error);self.assertEqual(len(at.metric),4)
                f=p/'manifest.json';m=json.loads(f.read_text());m['status']='validating';f.write_text(json.dumps(m))
                at.run();self.assertTrue(at.error);self.assertEqual(len(at.metric),0)

    def test_reset_recreates_browser_widgets(self):
        at=self.app();at.switch_page('views/customers.py').run()
        # Browser check reproduced stale visible inputs despite correct KPIs.
        # Recreating widget identity makes the reset observable by React too.
        before=at.text_input(key='customer_id_0').proto.id
        at.text_input(key='customer_id_0').set_value('absent').run()
        at.button(key='reset_filters').click().run()
        after=at.text_input(key='customer_id_1')
        self.assertNotEqual(before,after.proto.id)
        self.assertEqual(after.value,'')

if __name__=='__main__':unittest.main(verbosity=2)
