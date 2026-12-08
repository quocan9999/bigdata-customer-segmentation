"""Small synthetic customer RFM; never mixed with Online Retail results."""
from datetime import date, timedelta
from decimal import Decimal

def rows():
    analysis=date(2020,1,20)
    values=[(1,10,'1000'),(2,11,'1100'),(3,12,'1200'),(15,1,'10'),(16,2,'20'),(17,3,'30')]
    return [('00'+str(i),r,f,Decimal(m),analysis-timedelta(days=r),analysis)
            for i,(r,f,m) in enumerate(values)]

def dataframe(spark):
    return spark.createDataFrame(rows(),'CustomerID string, Recency int, Frequency long, Monetary decimal(38,6), LastPurchaseDate date, AnalysisDate date')

def integration(uri):
    from pyspark.sql import SparkSession
    from pyspark.ml import PipelineModel
    from rfm import configure,claim_run
    from cleaning import assert_new_outputs
    from clustering import (candidate,fit_preprocessor,load_model,validate_predictions,vector_counts,
                            json_text,write_json,RFM_COLUMNS,validate_input)
    if not uri.startswith('hdfs://namenode:8020/bigdata/smoke/p5-'):raise ValueError('Separate synthetic P5 smoke namespace required')
    spark=SparkSession.builder.appName('P5SyntheticClusteringFixture').getOrCreate();configure(spark)
    spark.sparkContext.setLogLevel('WARN');frames={}
    try:
        assert_new_outputs(spark,[uri+'/input',uri+'/report'])
        claim_run(spark,uri+'/_CLAIM','synthetic')
        dataframe(spark).write.mode('errorifexists').parquet(uri+'/input')
        source=spark.read.parquet(uri+'/input');validate_input(source)
        for v in ('raw','standard','log_standard'):
            p=fit_preprocessor(source,v);p.write().save(uri+'/pre/'+v)
            frames[v]=PipelineModel.load(uri+'/pre/'+v).transform(source).cache();frames[v].count()
        metrics=[]
        for v in frames:
            for algorithm in ('kmeans','bisecting'):
                path=uri+'/models/'+algorithm+'-'+v
                metric,_=candidate(frames[v],frames['log_standard'],algorithm,v,2,42,path,vector_counts(frames[v]))
                if metric['status']!='ok':raise AssertionError(metric)
                pred=load_model(algorithm,path).transform(frames[v]).select(*RFM_COLUMNS,'Cluster')
                pred.write.mode('errorifexists').parquet(path+'-predictions')
                check=validate_predictions(source,spark.read.parquet(path+'-predictions'),[0,1])
                assert check['rfm_count']==6 and check['total_frequency']==39 and check['total_monetary']=='3360.000000'
                metrics.append(metric)
        try:claim_run(spark,uri+'/_CLAIM','synthetic')
        except FileExistsError:claim_rejected=True
        else:raise AssertionError('Claim allowed duplicate writer')
        result=dict(dataset_kind='synthetic_fixture',passed=True,application_id=spark.sparkContext.applicationId,
                    customer_count=6,metric_count=len(metrics),claim_rejected=claim_rejected,metrics=metrics)
        write_json(spark,uri+'/report',result);print('P5_FIXTURE_JSON='+json_text(result))
    finally:
        for f in frames.values():f.unpersist()
        spark.stop()

if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--integration-uri',required=True)
    integration(p.parse_args().integration_uri)
