"""P5 exact input, features, evaluation, persistence and label-invariant tests."""
import importlib.util
import math
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
JOBS=ROOT/'jobs' if (ROOT/'jobs').exists() else Path('/opt/project/jobs')
sys.path.insert(0,str(JOBS))
sys.path.insert(0,str(Path(__file__).resolve().parent))

def implementation(test):
    test.assertTrue((JOBS/'clustering.py').exists(),'P5 implementation missing')
    import clustering
    return clustering

class PureTests(unittest.TestCase):
    def test_advanced_unavailable_requires_explicit_reason_and_preserves_core(self):
        m=implementation(self)
        core=dict(run_id='p5-unit',source_snapshot_after={'files':['accepted']},model_metrics=[{'model_id':'core'}])
        with self.assertRaises(ValueError):m.advanced_or_unavailable(core,None,None)
        unavailable=m.advanced_or_unavailable(core,None,'Recorded resource failure; Core retained')
        self.assertEqual(unavailable['model_metrics'],[])
        self.assertEqual(unavailable['status'],'advanced_unavailable')
        bad=dict(run_id='wrong',source_snapshot_after=core['source_snapshot_after'])
        with self.assertRaises(ValueError):m.advanced_or_unavailable(core,bad,None)

    def test_core_matrix_reuses_k4_and_selection_requires_measured_candidate(self):
        m=implementation(self)
        specs=m.core_specs()
        self.assertEqual(len(specs),15)
        self.assertEqual(len(set(specs)),15)
        self.assertEqual(sum(v=='raw' for v,k in specs),1)
        metrics=[dict(model_id='measured',status='ok',requested_k=3,actual_k=3)]
        for selection in ({'selected_model_id':'absent','reason':'because','contenders':['absent']},
                          {'selected_model_id':'measured','reason':'','contenders':['measured']}):
            with self.assertRaises(ValueError):m.validate_selection(selection,metrics)
        self.assertEqual(m.validate_selection(dict(selected_model_id='measured',reason='measured tradeoff',contenders=['measured']),metrics)['model_id'],'measured')

    def test_ari_label_permutation_crossed_and_degenerate(self):
        m=implementation(self)
        self.assertEqual(m.ari_from_counts([(0,5,2),(1,3,2)]),1.0)
        self.assertEqual(m.ari_from_counts([(0,0,1),(0,1,1),(1,0,1),(1,1,1)]),-.5)
        self.assertEqual(m.ari_from_counts([(9,2,4)]),1.0)

    def test_invalid_k_and_zero_distinct_are_rejected(self):
        m=implementation(self)
        for k,n,d in [(1,6,6),(7,6,6),(3,6,2),(2,6,1),(2,0,0)]:
            with self.assertRaises(ValueError): m.validate_k(k,n,d)
        m.validate_k(2,6,6)

    def test_real_p4_provenance_and_tampering(self):
        m=implementation(self)
        source=ROOT/'outputs/p4-20261208T064604'
        if not source.exists(): self.skipTest('historical bundle checked in host preflight')
        import json,shutil
        v=json.loads((source/'validation.json').read_text(encoding='utf-8'))
        h=v['source']['raw_source_sha256']
        p=m.load_p4_provenance(source,v['run_id'],h)
        self.assertEqual(len(p['accepted_parts']),8)
        with tempfile.TemporaryDirectory() as tmp:
            t=Path(tmp);(t/'logs').mkdir()
            for name in m.P4_FILES: shutil.copyfile(source/name,t/name)
            with self.assertRaises(ValueError): m.load_p4_provenance(t,'wrong-run',h)
            with self.assertRaises(ValueError): m.load_p4_provenance(t,v['run_id'],'0'*64)
            with (t/'rfm.csv').open('a') as f:f.write('tampered')
            with self.assertRaises(ValueError):m.load_p4_provenance(t,v['run_id'],h)

@unittest.skipUnless(importlib.util.find_spec('pyspark'),'Spark cases run in existing container')
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark=SparkSession.builder.master('local[2]').appName('P5ClusteringUnit').config('spark.ui.enabled','false').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
        from rfm import configure
        configure(cls.spark)
        from clustering_fixture import dataframe
        cls.df=dataframe(cls.spark)

    @classmethod
    def tearDownClass(cls): cls.spark.stop()

    def test_feature_order_excludes_ids_and_preserves_money(self):
        m=implementation(self);p=m.fit_preprocessor(self.df,'raw')
        r=p.transform(self.df).orderBy('CustomerID').first()
        self.assertEqual(list(r.features),[1.,10.,1000.])
        self.assertEqual(str(r.Monetary),'1000.000000')
        self.assertEqual(r.CustomerID,'000')

    def test_standard_and_log_formulas(self):
        m=implementation(self)
        from clustering_fixture import rows
        for variant in ('standard','log_standard'):
            p=m.fit_preprocessor(self.df,variant)
            got=p.transform(self.df).orderBy('CustomerID').first().features
            for j in range(3):
                vals=[float(r[j+1]) for r in rows()]
                if variant=='log_standard': vals=[math.log1p(x) for x in vals]
                mean=sum(vals)/len(vals);std=math.sqrt(sum((x-mean)**2 for x in vals)/(len(vals)-1))
                self.assertAlmostEqual(got[j],vals[0]/std,places=10)

    def test_shared_scaler_does_not_zero_center_bisecting_split(self):
        m=implementation(self)
        for variant in ('standard','log_standard'):
            p=m.fit_preprocessor(self.df,variant)
            self.assertFalse(p.stages[-1].getWithMean())
            f=p.transform(self.df)
            model=m.estimator('bisecting',2,42).fit(f)
            self.assertEqual(model.transform(f).select('Cluster').distinct().count(),2)

    def test_constant_feature_maps_to_zero(self):
        m=implementation(self)
        from pyspark.sql import functions as F
        df=self.df.withColumn('Frequency',F.lit(1).cast('long'))
        for v in ('standard','log_standard'):
            features=m.fit_preprocessor(df,v).transform(df)
            self.assertEqual(features.first().features[1],0.)
            m.validate_vectors(features)

    def test_nan_infinity_wrong_schema_empty_bad_dates(self):
        m=implementation(self)
        from pyspark.sql import functions as F
        from pyspark.ml.linalg import Vectors
        for value in (float('nan'),float('inf'),float('-inf')):
            bad=self.spark.createDataFrame([('a',Vectors.dense([1.,value,3.]))],['CustomerID','features'])
            with self.assertRaises(ValueError):m.validate_vectors(bad)
        for df in (self.df.limit(0),self.df.drop('AnalysisDate'),self.df.withColumn('Recency',F.lit(0))):
            with self.assertRaises(ValueError):m.validate_input(df)

    def test_per_customer_swap_rejected_when_totals_equal(self):
        m=implementation(self)
        from pyspark.sql import functions as F
        bad=self.df.withColumn('Monetary',F.when(F.col('CustomerID')=='000',F.lit(1100)).when(F.col('CustomerID')=='001',F.lit(1000)).otherwise(F.col('Monetary')).cast('decimal(38,6)'))
        with self.assertRaises(ValueError):m.require_same_rfm(self.df,bad)

    def test_reference_requires_exact_customer_set(self):
        m=implementation(self)
        from pyspark.sql import functions as F
        features=m.fit_preprocessor(self.df,'raw').transform(self.df)
        labels=features.select('CustomerID').withColumn('Cluster',F.lit(0))
        with self.assertRaises(ValueError):m.reference_join(features,labels.limit(5))
        with self.assertRaises(ValueError):m.reference_join(features,labels.union(labels.limit(1)))
        self.assertEqual(m.reference_join(features,labels.orderBy(F.desc('CustomerID'))).count(),6)

    def test_prediction_complete_no_null_duplicate_or_invalid_cluster(self):
        m=implementation(self)
        from pyspark.sql import functions as F
        pred=self.df.withColumn('Cluster',(F.col('Recency')>5).cast('int'))
        self.assertTrue(m.validate_predictions(self.df,pred,[0,1])['passed'])
        for bad in (pred.limit(5),pred.union(pred.limit(1)),pred.withColumn('Cluster',F.lit(-1))):
            with self.assertRaises(ValueError):m.validate_predictions(self.df,bad,[0,1])

    def test_save_load_preprocessing_model_prediction_readback_and_no_overwrite(self):
        m=implementation(self)
        from pyspark.ml import PipelineModel
        from pyspark.ml.clustering import KMeansModel
        with tempfile.TemporaryDirectory() as tmp:
            base=Path(tmp).as_uri()
            p=m.fit_preprocessor(self.df,'log_standard');f=p.transform(self.df).cache();f.count()
            model=m.estimator('kmeans',2,42).fit(f)
            p.write().save(base+'/pre');model.write().save(base+'/model')
            loaded=KMeansModel.load(base+'/model').transform(PipelineModel.load(base+'/pre').transform(self.df))
            expected=model.transform(f)
            self.assertEqual(expected.select('CustomerID','Cluster').exceptAll(loaded.select('CustomerID','Cluster')).count(),0)
            pred=loaded.select(*m.RFM_COLUMNS,'Cluster');pred.write.parquet(base+'/pred')
            self.assertTrue(m.validate_predictions(self.df,self.spark.read.parquet(base+'/pred'),[0,1])['passed'])
            with self.assertRaises(Exception):pred.write.mode('errorifexists').parquet(base+'/pred')
            from rfm import claim_run
            claim_run(self.spark,base+'/claim','unit')
            with self.assertRaises(FileExistsError):claim_run(self.spark,base+'/claim','unit')
            f.unpersist()

    def test_degenerate_silhouette_is_null_with_reason(self):
        m=implementation(self)
        from pyspark.sql import functions as F
        f=m.fit_preprocessor(self.df,'raw').transform(self.df).withColumn('Cluster',F.lit(0))
        score,reason=m.silhouette(f)
        self.assertIsNone(score);self.assertIn('degenerate',reason)

    def test_ari_joins_customer_ids_not_label_order(self):
        m=implementation(self)
        a=self.spark.createDataFrame([('a',0),('b',0),('c',1),('d',1)],['CustomerID','Cluster'])
        b=self.spark.createDataFrame([('d',7),('c',7),('b',4),('a',4)],['CustomerID','Cluster'])
        self.assertEqual(m.adjusted_rand(a,b),1.)

if __name__=='__main__':unittest.main(verbosity=2)
