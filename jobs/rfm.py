"""P4 exact RFM features and independent validation, without model transforms."""
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

CLEAN_TYPES = [('InvoiceNo','string'),('StockCode','string'),('Description','string'),('Quantity','long'),
               ('InvoiceDate','timestamp'),('UnitPrice','decimal(20,6)'),('CustomerID','string'),
               ('Country','string'),('LineAmount','decimal(38,6)')]
RFM_TYPES = [('CustomerID','string'),('Recency','int'),('Frequency','bigint'),('Monetary','decimal(38,6)'),
             ('LastPurchaseDate','date'),('AnalysisDate','date')]
SUMMARY_KEYS = ('clean_count','distinct_customers','distinct_invoices','distinct_customer_invoice_pairs',
                'clean_total_amount','date_min','date_max')


def schema_pairs(schema):
    # Spark JSON calls long "long", whereas simpleString calls it "bigint".
    return [(f['name'], {'long':'bigint','integer':'int'}.get(f['type'],f['type'])) for f in schema['fields']]


def load_p3_provenance(folder, expected_run=None, expected_raw_sha256=None):
    folder=Path(folder)
    try:
        manifest=json.loads((folder/'manifest.json').read_text(encoding='utf-8'))
        fsck_name='logs/31-hdfs-fsck.stdout.txt'
        for name in ('data_quality.json','validation.json',fsck_name):
            content=(folder/name).read_bytes()
            expected=manifest['files'][name]
            if hashlib.sha256(content).hexdigest()!=expected['sha256'] or len(content)!=expected['bytes']:
                raise ValueError('P3 metadata integrity/hash mismatch: '+name)
        q=json.loads((folder/'data_quality.json').read_text(encoding='utf-8'))
        v=json.loads((folder/'validation.json').read_text(encoding='utf-8'))
        if manifest['phase']!='P3' or manifest['status']!='complete' or q['status']!='complete' or v['status']!='passed':
            raise ValueError('P3 source is incomplete or failed')
        for key in ('run_id','source_run_id','source_sha256','source_uri','application_id','clean_uri','clean_count','raw_count','rejected_count','clean_total_amount','currency'):
            if manifest[key]!=q[key]:
                raise ValueError('P3 manifest/quality mismatch: '+key)
        if q['dataset_kind']!='research_candidate':
            raise ValueError('Research P4 cannot consume synthetic P3 metadata')
        if expected_run is not None and q['run_id']!=expected_run:
            raise ValueError('P3 source run differs from accepted identity')
        if expected_raw_sha256 is not None and q['source_sha256']!=expected_raw_sha256:
            raise ValueError('P3 raw hash differs from accepted source identity')
        preflight=q['source_preflight']
        if (preflight['sha256']!=q['source_sha256'] or preflight['file']!=q['source_uri'] or
                preflight['rows']!=q['raw_count'] or preflight['bytes']<=0 or
                q['source_uri']!='hdfs://namenode:8020/bigdata/raw/online_retail/'+q['source_run_id']+'/online_retail.csv'):
            raise ValueError('P3 source preflight provenance mismatch')
        if q['currency']!='GBP' or q['raw_count']!=q['clean_count']+q['rejected_count'] or q['clean_count']<=0:
            raise ValueError('P3 count/currency metadata invalid')
        expected_types=[(name,{'long':'bigint'}.get(kind,kind)) for name,kind in CLEAN_TYPES]
        if schema_pairs(q['clean_schema'])!=expected_types:
            raise ValueError('P3 clean schema mismatch')
        for readback in (q['readback'],v['parquet_readback']):
            if readback['passed'] is not True or readback['multiset_equal'] is not True or readback['violation_count']!=0:
                raise ValueError('P3 readback/invariants failed')
            if schema_pairs(readback['schema'])!=expected_types:
                raise ValueError('P3 readback schema mismatch')
            for key in SUMMARY_KEYS:
                if readback[key]!=q[key]:
                    raise ValueError('P3 readback metadata mismatch: '+key)
        if not all(flag is True for flag in (q['row_reconciliation_passed'],v['row_reconciliation'],v['hdfs_log_json_equal'],v['source_hash_after_matches'])):
            raise ValueError('P3 validation flags failed')
        uri=q['clean_uri'].rstrip('/')
        if uri!='hdfs://namenode:8020/bigdata/clean/transactions/'+q['run_id']:
            raise ValueError('P3 source run/clean URI mismatch')
        if len(q['source_sha256'])!=64 or any(c not in '0123456789abcdef' for c in q['source_sha256']):
            raise ValueError('Invalid P3 raw source SHA-256')
        parts=parse_fsck_parts((folder/fsck_name).read_text(encoding='utf-8'),urlsplit(uri).path)
        return dict(status='verified',source_run_id=q['run_id'],raw_source_run_id=q['source_run_id'],
                    raw_source_sha256=q['source_sha256'],clean_uri=uri,clean_schema=q['clean_schema'],
                    expected={key:q[key] for key in SUMMARY_KEYS},currency=q['currency'],accepted_parts=parts,
                    metadata_sha256={name:hashlib.sha256((folder/name).read_bytes()).hexdigest()
                                     for name in ('manifest.json','data_quality.json','validation.json',fsck_name)})
    except (KeyError,TypeError,OSError,json.JSONDecodeError) as exc:
        raise ValueError('Incomplete or invalid P3 provenance metadata') from exc


def parse_fsck_parts(text,source_path):
    if not re.search(r'(?m)^Status:\s+HEALTHY\s*$',text):
        raise ValueError('Accepted P3 FSCK is not HEALTHY')
    result=[]
    current=None
    for line in text.splitlines():
        file=re.match(r'^(/\S+\.parquet) (\d+) bytes,',line)
        if file:
            if not file.group(1).startswith(source_path.rstrip('/')+'/part-'):
                raise ValueError('Accepted FSCK contains a different source namespace')
            current=dict(path=file.group(1),bytes=int(file.group(2)),blocks=[])
            result.append(current)
        block=re.match(r'^\d+\. (BP-\S+:blk_\d+_\d+) len=(\d+)',line)
        if block and current is not None:
            current['blocks'].append(block.group(1))
    if not result or any(not item['blocks'] for item in result):
        raise ValueError('No complete accepted Parquet/block identity in P3 FSCK')
    return sorted(result,key=lambda item:item['path'])


def match_source_snapshot(snapshot,expected_parts):
    observed=[{key:item[key] for key in ('path','bytes','blocks')} for item in snapshot['files']]
    if sorted(observed,key=lambda item:item['path'])!=sorted(expected_parts,key=lambda item:item['path']):
        raise ValueError('Live clean part/block identity differs from accepted P3 snapshot')
    return True


def claim_run(spark,uri,run_id):
    path=spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs=path.getFileSystem(spark._jsc.hadoopConfiguration())
    try:
        stream=fs.create(path,False)
    except Exception as exc:
        if fs.exists(path):
            raise FileExistsError('Run already claimed; existing evidence preserved: '+uri) from exc
        raise
    try:
        stream.write(bytearray(json.dumps(dict(run_id=run_id,application_id=spark.sparkContext.applicationId)).encode('utf-8')))
    finally:
        stream.close()
    return uri


def configure(spark):
    from cleaning import configure as cleaning_configure
    cleaning_configure(spark)


def validate_clean(clean, expected=None):
    from cleaning import clean_summary, normalized_text
    from pyspark.sql import functions as F
    expected_types=[(n,{'long':'bigint'}.get(t,t)) for n,t in CLEAN_TYPES]
    if [(f.name,f.dataType.simpleString()) for f in clean.schema]!=expected_types:
        raise ValueError('P3 clean input schema mismatch')
    invalid=(F.col('CustomerID').isNull() | ~F.col('CustomerID').rlike(r'\A[0-9]+\z') |
             (F.col('CustomerID')!=normalized_text('CustomerID')) | normalized_text('InvoiceNo').isNull() |
             (F.col('InvoiceNo')!=normalized_text('InvoiceNo')) | F.lower('InvoiceNo').startswith('c') |
             F.col('InvoiceDate').isNull() | F.col('Quantity').isNull() | (F.col('Quantity')<=0) |
             F.col('UnitPrice').isNull() | (F.col('UnitPrice')<=0) | F.col('LineAmount').isNull() |
             (F.col('LineAmount')<=0) |
             ~F.col('LineAmount').eqNullSafe((F.col('Quantity').cast('decimal(19,0)')*F.col('UnitPrice')).cast('decimal(38,6)')))
    if clean.where(invalid).limit(1).count():
        raise ValueError('P3 clean input contains missing/invalid transactions; RFM will not filter them')
    summary=clean_summary(clean)
    for key,value in (expected or {}).items():
        if key not in summary or summary[key]!=value:
            raise ValueError('Live clean source/metadata mismatch: '+key)
    return summary


def analysis_date(clean):
    from pyspark.sql import functions as F
    value=clean.agg(F.date_add(F.max(F.to_date('InvoiceDate')),1).alias('analysis')).first()['analysis']
    if value is None:
        raise ValueError('Cannot derive analysis date from empty/invalid data')
    return value


def build_rfm(clean, expected=None):
    from pyspark.sql import functions as F
    validate_clean(clean,expected)
    reference=analysis_date(clean)
    features=(clean.groupBy('CustomerID').agg(F.max(F.to_date('InvoiceDate')).alias('LastPurchaseDate'),
              F.countDistinct('InvoiceNo').cast('long').alias('Frequency'),F.sum('LineAmount').alias('Monetary'))
              .withColumn('AnalysisDate',F.lit(reference).cast('date'))
              .withColumn('Recency',F.datediff('AnalysisDate','LastPurchaseDate'))
              .select(*[name for name,kind in RFM_TYPES]))
    if features.where(F.col('Monetary').isNull() | (F.col('Monetary')<=0)).limit(1).count():
        raise ValueError('Customer Monetary overflow/null/nonpositive value')
    return features


def validate_rfm(clean, features, expected=None):
    from pyspark.sql import functions as F
    if [(f.name,f.dataType.simpleString()) for f in features.schema]!=RFM_TYPES:
        raise ValueError('RFM schema mismatch')
    source=validate_clean(clean,expected)
    reference=analysis_date(clean)
    invalid=(F.col('CustomerID').isNull() | ~F.col('CustomerID').rlike(r'\A[0-9]+\z') |
             F.col('Recency').isNull() | (F.col('Recency')<1) | F.col('Frequency').isNull() | (F.col('Frequency')<1) |
             F.col('Monetary').isNull() | (F.col('Monetary')<=0) | F.col('LastPurchaseDate').isNull() |
             F.col('AnalysisDate').isNull() | (F.col('AnalysisDate')!=F.lit(reference)) |
             (F.col('LastPurchaseDate')>=F.col('AnalysisDate')) |
             (F.col('Recency')!=F.datediff('AnalysisDate','LastPurchaseDate')))
    violations=features.where(invalid).count()
    if violations:
        raise ValueError('RFM null/range/date invariant violation')
    aggregate=features.agg(F.count('*').alias('rfm_count'),F.countDistinct('CustomerID').alias('distinct_customers'),
                           F.sum(F.col('Frequency').cast('decimal(38,0)')).alias('total_frequency'),
                           F.sum('Monetary').alias('total_monetary'),F.countDistinct('AnalysisDate').alias('analysis_dates')).first().asDict()
    if aggregate['total_monetary'] is None or aggregate['total_frequency'] is None:
        raise ValueError('RFM aggregate monetary/frequency overflow')
    if aggregate['rfm_count']!=source['distinct_customers'] or aggregate['distinct_customers']!=aggregate['rfm_count']:
        raise ValueError('RFM customer count/uniqueness mismatch')
    ids=clean.select('CustomerID').distinct()
    if ids.exceptAll(features.select('CustomerID')).limit(1).count() or features.select('CustomerID').exceptAll(ids).limit(1).count():
        raise ValueError('RFM customer ID sets differ from clean')
    if aggregate['total_frequency']!=source['distinct_customer_invoice_pairs'] or aggregate['total_monetary']!=Decimal(source['clean_total_amount']):
        raise ValueError('RFM frequency/monetary source reconciliation failed')
    # Independent route: aggregate purchase lines per (customer, invoice), then per customer.
    pairs=clean.groupBy('CustomerID','InvoiceNo').agg(F.sum('LineAmount').alias('_invoice_money'),
                                                   F.max(F.to_date('InvoiceDate')).alias('_invoice_last'))
    check=pairs.groupBy('CustomerID').agg(F.count('*').cast('long').alias('_expected_f'),
                                         F.sum('_invoice_money').alias('_expected_m'),
                                         F.max('_invoice_last').alias('_expected_last'))
    joined=check.join(features,'CustomerID','full')
    bad=(~F.col('Frequency').eqNullSafe(F.col('_expected_f')) |
         ~F.col('Monetary').eqNullSafe(F.col('_expected_m')) |
         ~F.col('LastPurchaseDate').eqNullSafe(F.col('_expected_last')) |
         ~F.col('Recency').eqNullSafe(F.datediff(F.lit(reference),F.col('_expected_last'))))
    mismatch=joined.where(bad).count()
    if mismatch:
        raise ValueError('RFM per-customer validation mismatch')
    return dict(rfm_count=aggregate['rfm_count'],distinct_customers=aggregate['distinct_customers'],
                total_frequency=int(aggregate['total_frequency']),total_monetary=format(aggregate['total_monetary'],'f'),
                analysis_date=reference.isoformat(),analysis_date_count=aggregate['analysis_dates'],violation_count=violations,
                per_customer_mismatch_count=mismatch,per_customer_equal=True,customer_id_sets_equal=True,
                unique_customer_ids=True,source_summary=source,schema=features.schema.jsonValue(),passed=True)


def write_and_verify(clean, features, uri, expected=None):
    before=validate_rfm(clean,features,expected)
    features.write.mode('errorifexists').parquet(uri)
    readback=clean.sparkSession.read.parquet(uri)
    observed=validate_rfm(clean,readback,expected)
    if features.exceptAll(readback).limit(1).count() or readback.exceptAll(features).limit(1).count():
        raise ValueError('RFM Parquet multiset readback mismatch')
    for key in ('rfm_count','total_frequency','total_monetary','analysis_date'):
        if observed[key]!=before[key]:
            raise ValueError('RFM readback aggregate mismatch: '+key)
    return dict(observed,multiset_equal=True)


def hash_binary(item):
    uri,content=item
    if hasattr(content,'read'):
        content=content.read()
    return dict(path=urlsplit(uri).path,bytes=len(content),sha256=hashlib.sha256(content).hexdigest())


def snapshot_files(spark, uri):
    path=spark._jvm.org.apache.hadoop.fs.Path(uri)
    fs=path.getFileSystem(spark._jsc.hadoopConfiguration())
    success=spark._jvm.org.apache.hadoop.fs.Path(uri.rstrip('/')+'/_SUCCESS')
    if not fs.exists(path) or not fs.exists(success) or not fs.getFileStatus(success).isFile():
        raise ValueError('Input snapshot missing _SUCCESS')
    if fs.getFileStatus(success).getLen()!=0:
        raise ValueError('Unexpected _SUCCESS marker content')
    entries=[]
    for status in fs.listStatus(path):
        name=status.getPath().getName()
        if name.startswith('.') or name=='_SUCCESS':
            continue
        if not status.isFile() or not name.startswith('part-') or not name.endswith('.parquet'):
            raise ValueError('Unexpected file/directory in clean snapshot: '+name)
        blocks=[]
        if urlsplit(uri).scheme=='hdfs':
            for location in fs.getFileBlockLocations(status,0,status.getLen()):
                block=location.getLocatedBlock().getBlock()
                blocks.append('{}:blk_{}_{}'.format(block.getBlockPoolId(),block.getBlockId(),block.getGenerationStamp()))
        entries.append(dict(path=status.getPath().toUri().getPath(),bytes=status.getLen(),blocks=blocks))
    if not entries or len(entries)>10000:
        raise ValueError('Empty or unbounded source part-file snapshot')
    hashed=spark.sparkContext.binaryFiles(uri.rstrip('/')+'/part-*.parquet').map(hash_binary).take(len(entries)+1)
    if {(p['path'],p['bytes']) for p in entries}!={(p['path'],p['bytes']) for p in hashed} or len(hashed)!=len(entries):
        raise ValueError('Source snapshot file listing/read hash mismatch')
    block_lookup={item['path']:item['blocks'] for item in entries}
    for item in hashed:
        item['blocks']=block_lookup[item['path']]
    return dict(uri=uri.rstrip('/'),success_marker=True,files=sorted(hashed,key=lambda p:p['path']),
                total_bytes=sum(p['bytes'] for p in hashed),file_count=len(hashed))


def summarize(features):
    from pyspark.sql import functions as F
    result=[]
    for feature,unit in [('Recency','days'),('Frequency','distinct invoices/customer'),('Monetary','GBP valid purchases/customer')]:
        value=F.col(feature).cast('double')
        agg=features.agg(F.count(feature).alias('count'),F.min(feature).alias('min'),F.max(feature).alias('max'),
                         F.avg(value).alias('mean'),F.stddev_samp(value).alias('stddev'),F.skewness(value).alias('skewness')).first().asDict()
        quantiles=features.approxQuantile(feature,[.25,.5,.75,.95,.99],.001)
        if len(quantiles)!=5:
            raise ValueError('Missing RFM quantiles')
        low,high=quantiles[0]-1.5*(quantiles[2]-quantiles[0]),quantiles[2]+1.5*(quantiles[2]-quantiles[0])
        outliers=features.where((value<low)|(value>high)).count()
        result.append(dict(agg,feature=feature,p25=quantiles[0],median=quantiles[1],p75=quantiles[2],
                           p95=quantiles[3],p99=quantiles[4],unit=unit,iqr_lower=low,iqr_upper=high,iqr_outlier_customers=outliers))
    return result
