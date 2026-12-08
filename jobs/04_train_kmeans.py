"""P5 core matrix, then optional A1 on a measured comparison feature space."""
import json
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from rfm import configure
from clustering import (VARIANTS,candidate,core_specs,fit_preprocessor,json_text,read_json,stage_arguments,
                        stage_open,stage_report,vector_counts,write_json)

def main():
    args=stage_arguments()
    spark=SparkSession.builder.appName('P5Train-'+args.stage).getOrCreate()
    configure(spark);spark.sparkContext.setLogLevel('WARN')
    frames={};context=None
    try:
        context=stage_open(spark,args);source=context['source'];models=context['models'];metrics=[];profiles=[];configs={}
        if args.stage=='core':
            specs=core_specs();variants=VARIANTS;algorithm='kmeans';decision=None
        else:
            decision=json.loads(args.decision_file.read_text(encoding='utf-8'))
            variant=decision['feature_variant']
            if variant not in ('standard','log_standard') or not decision.get('reason'):
                raise ValueError('Comparison needs an explicit measured feature-space reason')
            specs=[(variant,k) for k in range(2,9)];variants=list(dict.fromkeys([variant,'log_standard']));algorithm='bisecting'
            write_json(spark,context['metrics']+'/advanced/comparison_decision',decision)
        for v in variants:
            path=models+'/preprocessing/'+v
            if args.stage=='core':
                p=fit_preprocessor(source,v);p.write().save(path)
                configs[v]=dict(uri=path,stages=[{param.name:value for param,value in s.extractParamMap().items()} for s in p.stages])
                if v!='raw':configs[v].update(mean=list(p.stages[-1].mean),std=list(p.stages[-1].std))
            else:p=PipelineModel.load(path)
            frames[v]=p.transform(source).cache();frames[v].count()
        counts={v:vector_counts(f) for v,f in frames.items()}
        for v,k in specs:
            mid='{}-{}-k{}-s{}'.format(algorithm,v,k,args.seed)
            metric,profile=candidate(frames[v],frames['log_standard'],algorithm,v,k,args.seed,models+'/candidates/'+mid,counts[v],args.max_iter)
            metric['experiment_ids']=['B0'] if v=='raw' else [('K1' if v=='standard' else 'K2')]+(['B1' if v=='standard' else 'B2'] if k==4 else [])
            if algorithm=='bisecting':metric['experiment_ids']=['A1']
            metrics.append(metric);profiles.extend([dict(row,model_id=mid) for row in profile])
            write_json(spark,context['metrics']+'/'+args.stage+'/candidates/'+mid,dict(metric=metric,profiles=profile))
        successful=all(m['status']=='ok' for m in metrics)
        status=('core_experiments_complete' if successful else 'core_failed') if args.stage=='core' else ('advanced_experiments_complete' if successful else 'advanced_partial')
        stage_report(spark,args,context,status=status,model_metrics=metrics,profiles=profiles,preprocessing=configs,
                     comparison_decision=decision,distinct_vector_counts=counts,core_fit_reuse='B1/B2 reused at K=4; 15 unique fits')
        if args.stage=='core' and not successful:raise ValueError('Core candidates failed; preserve outputs and use a new run')
    finally:
        for f in frames.values():f.unpersist()
        if context:context['source'].unpersist()
        spark.stop()

if __name__=='__main__':main()
