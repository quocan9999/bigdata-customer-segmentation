"""P5 measured selection, seed stability, prediction persistence and reload validation."""
import json
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from rfm import configure
from clustering import (RFM_COLUMNS,adjusted_rand,advanced_or_unavailable,candidate,load_model,read_json,require_same_rfm,
                        stage_arguments,stage_open,stage_report,validate_predictions,validate_selection,
                        vector_counts,write_json,cluster_profiles,read_optional_advanced,optional_seed_result)

def main():
    args=stage_arguments('final')
    spark=SparkSession.builder.appName('P5SelectValidate').getOrCreate()
    configure(spark);spark.sparkContext.setLogLevel('WARN')
    context=None;features=None;reference=None;pred=None;readback=None
    try:
        context=stage_open(spark,args);core=context['core'];source=context['source']
        selection=json.loads(args.decision_file.read_text(encoding='utf-8'))
        advanced,advanced_error=read_optional_advanced(spark,context['metrics']+'/advanced/report',selection.get('advanced_unavailable_reason'))
        advanced=advanced_or_unavailable(core,advanced,advanced_error)
        metrics=core['model_metrics']+advanced['model_metrics']
        chosen=validate_selection(selection,metrics)
        selection=dict(selection,selected_metrics=chosen,reference_caveat='Shared log_standard favors structure in this chosen space; not absolute truth')
        write_json(spark,context['metrics']+'/final/model_selection',selection)
        v=chosen['feature_variant'];models=context['models'];pre=PipelineModel.load(models+'/preprocessing/'+v)
        model=load_model(chosen['algorithm'],chosen['model_uri'])
        features=pre.transform(source).cache();features.count()
        reference=PipelineModel.load(models+'/preprocessing/log_standard').transform(source).cache();reference.count()
        pred=model.transform(features).select(*RFM_COLUMNS,'Cluster').cache();pred.count()
        allowed=[int(x) for x in chosen['cluster_sizes']]
        before=validate_predictions(source,pred,allowed)
        # Save a complete raw-RFM -> prediction pipeline AND separate fitted components.
        selected_uri=models+'/selected/pipeline'
        pipeline=PipelineModel(stages=pre.stages+[model]);pipeline.write().save(selected_uri)
        pre.write().save(models+'/selected/preprocessing');model.write().save(models+'/selected/model')
        restored_pre=PipelineModel.load(models+'/selected/preprocessing')
        restored_model=load_model(chosen['algorithm'],models+'/selected/model')
        replay=restored_model.transform(restored_pre.transform(source)).select(*RFM_COLUMNS,'Cluster')
        combined=PipelineModel.load(selected_uri).transform(source).select(*RFM_COLUMNS,'Cluster')
        for other in (replay,combined):
            if pred.exceptAll(other).limit(1).count() or other.exceptAll(pred).limit(1).count():
                raise ValueError('Reloaded model prediction differs by customer')
        uri='hdfs://namenode:8020/bigdata/results/customer_segments/'+args.run_id
        pred.write.mode('errorifexists').parquet(uri)
        readback=spark.read.parquet(uri).cache();readback.count()
        check=validate_predictions(source,readback,allowed)
        if pred.exceptAll(readback).limit(1).count() or readback.exceptAll(pred).limit(1).count():raise ValueError('Prediction Parquet multiset mismatch')
        profiles=cluster_profiles(readback)
        # Optional A3 is isolated after selected artifacts/Parquet have been verified.
        counts=vector_counts(features);stability=[dict(seed=chosen['seed'],reused=True,model_id=chosen['model_id'],ari_vs_default=1.,metric=chosen,status='ok',failure_reason=None)]
        for seed in (123,2026):
            mid='{}-{}-k{}-s{}'.format(chosen['algorithm'],v,chosen['requested_k'],seed)
            metric,_=candidate(features,reference,chosen['algorithm'],v,chosen['requested_k'],seed,models+'/stability/'+mid,counts,chosen['max_iter'])
            stability.append(optional_seed_result(metric,pred.select('CustomerID','Cluster'),
                lambda:load_model(chosen['algorithm'],metric['model_uri']).transform(features).select('CustomerID','Cluster')))
        # HDFS is authoritative; host exports only the bounded customer table and summaries.
        if check['rfm_count']>10000:raise ValueError('Customer export limit exceeded')
        readback.orderBy('CustomerID').coalesce(1).write.mode('errorifexists').option('header',True).csv(context['exports']+'/customer_segments')
        write_json(spark,context['metrics']+'/final/all_metrics',metrics)
        write_json(spark,context['metrics']+'/final/cluster_profiles',profiles)
        write_json(spark,context['metrics']+'/final/stability',stability)
        stage_report(spark,args,context,status='complete',selected_model_id=chosen['model_id'],selected_metrics=chosen,
                     model_selection=selection,prediction_uri=uri,prediction_schema=readback.schema.jsonValue(),
                     prediction_validation=check,prediction_readback_multiset_equal=True,preprocessing_reload_passed=True,
                     model_reload_passed=True,combined_pipeline_reload_passed=True,stability=stability,
                     stability_passed=all(s['ari_vs_default'] is not None for s in stability),profiles=profiles,
                     model_metrics=metrics,advanced_report=advanced,selected_pipeline_uri=selected_uri)
    finally:
        for df in (features,reference,pred,readback):
            if df is not None:df.unpersist()
        if context:context['source'].unpersist()
        spark.stop()

if __name__=='__main__':main()
