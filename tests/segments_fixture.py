"""Bounded synthetic P6 standalone/HDFS fixture, excluded from research bundle."""
import argparse
from datetime import date
from decimal import Decimal
import json
from pyspark.sql import SparkSession
import segments as S

p=argparse.ArgumentParser();p.add_argument('--uri',required=True);a=p.parse_args()
S.require(a.uri.startswith('hdfs://namenode:8020/bigdata/smoke/p6-'),'Fixture must stay in smoke namespace')
spark=SparkSession.builder.appName('P6SyntheticProfilesFixture').getOrCreate();S.configure(spark)
try:
    S.require(spark.sparkContext.master=='spark://spark-master:7077','Standalone required')
    S.claim_run(spark,a.uri+'/_CLAIM','synthetic')
    rows=[('01',1,2,Decimal('0.100001'),date(2020,1,2),date(2020,1,3),0),('02',2,1,Decimal('0.200002'),date(2020,1,1),date(2020,1,3),0),('03',1,3,Decimal('1.000003'),date(2020,1,2),date(2020,1,3),1)]
    f=spark.createDataFrame(rows,S.PREDICTION_DDL);f.write.mode('errorifexists').parquet(a.uri+'/predictions')
    f=spark.read.parquet(a.uri+'/predictions');profiles=S.build_profiles(f);v=S.validate_profiles(f,profiles)
    S.require(v['total_monetary']=='1.300006' and v['rfm_count']==3 and v['total_frequency']==6,'Synthetic golden failed')
    profiles.write.mode('errorifexists').parquet(a.uri+'/profiles');S.same_frame(profiles,spark.read.parquet(a.uri+'/profiles'))
    S.write_csv(spark,profiles,a.uri+'/segment_profiles.csv')
    try:S.claim_run(spark,a.uri+'/_CLAIM','synthetic')
    except FileExistsError:claim_guard=True
    else:raise ValueError('Repeated claim accepted')
    result=dict(status='passed',dataset_kind='synthetic',application_id=spark.sparkContext.applicationId,master=spark.sparkContext.master,profile_validation=v,readback=True,claim_guard=claim_guard,model_fits=0)
    S.write_bytes(spark,a.uri+'/validation.json',S.json_text(result).encode('utf-8'));print('P6_FIXTURE_JSON='+S.json_text(result))
finally:spark.stop()
