"""P3 exact-money validation and Spark DataFrame cleaning. No RFM or modelling."""
import csv
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import io
import re

COLUMNS = ('InvoiceNo', 'StockCode', 'Description', 'Quantity', 'InvoiceDate',
           'UnitPrice', 'CustomerID', 'Country')
REASONS = ('csv_structure_invalid', 'customer_id_invalid', 'invoice_or_date_invalid',
           'cancelled_invoice', 'quantity_invalid', 'unit_price_invalid', 'line_amount_invalid')


def parse_price(text):
    """Return an exact decimal(20,6), or a reason before Spark can round it."""
    if text is None or not text.strip():
        return None, 'missing'
    text = text.strip()
    if not re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', text):
        return None, 'invalid'
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None, 'invalid'
    if not value.is_finite():
        return None, 'invalid'
    if value.is_zero():
        return Decimal('0.000000'), None
    # as_tuple is exact and independent of the process Decimal context.
    digits = value.as_tuple().digits
    exponent = value.as_tuple().exponent
    last = len(digits)
    while last > 0 and digits[last - 1] == 0:
        last -= 1
        exponent += 1
    if exponent < -6:
        return None, 'precision'
    if value.adjusted() >= 14:
        return None, 'overflow'
    with localcontext() as context:
        context.prec = 40
        return value.quantize(Decimal('0.000001')), None


def inspect_csv(item):
    """Spark-worker structural preflight; return only one small record per file."""
    name, content = item
    if hasattr(content, 'read'):
        content = content.read()
    try:
        reader = csv.reader(io.StringIO(content.decode('utf-8'), newline=''), strict=True)
        if tuple(next(reader, ())) != COLUMNS:
            raise ValueError('CSV header must match the 8-column contract')
        count = 0
        for row in reader:
            count += 1
            if len(row) != len(COLUMNS):
                raise ValueError('CSV record {} has {} fields, expected 8'.format(count, len(row)))
    except (UnicodeError, csv.Error) as exc:
        raise ValueError('Malformed UTF-8 CSV; stopping without partial cleaning') from exc
    return dict(file=name, rows=count, bytes=len(content), sha256=hashlib.sha256(content).hexdigest())


def configure(spark):
    for key, value in {
        'spark.sql.session.timeZone': 'UTC', 'spark.sql.ansi.enabled': 'false',
        'spark.sql.decimalOperations.allowPrecisionLoss': 'false',
        'spark.sql.legacy.timeParserPolicy': 'CORRECTED', 'spark.sql.caseSensitive': 'true',
        'spark.sql.csv.parser.columnPruning.enabled': 'false', 'spark.sql.shuffle.partitions': '8',
    }.items():
        spark.conf.set(key, value)


def read_raw(spark, uri):
    from pyspark.sql import types as T
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in COLUMNS])
    return (spark.read.schema(schema).option('header', True).option('enforceSchema', False)
            .option('mode', 'FAILFAST').option('multiLine', True).option('quote', '"')
            .option('escape', '"').option('encoding', 'UTF-8')
            .option('unescapedQuoteHandling', 'RAISE_ERROR').csv(uri))


def count_if(condition):
    from pyspark.sql import functions as F
    return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0))


def normalized_text(name):
    from pyspark.sql import functions as F
    text = F.regexp_replace(F.col(name), r'(?U)\A\s+|\s+\z', '')
    return F.when(text == '', F.lit(None)).otherwise(text)


def duplicates(frame):
    from pyspark.sql import functions as F
    grouped = frame.groupBy(*frame.columns).count()
    row = grouped.agg(count_if(F.col('count') > 1).alias('groups'),
                      F.coalesce(F.sum(F.when(F.col('count') > 1, F.col('count')).otherwise(0)), F.lit(0)).alias('rows_in_groups'),
                      F.coalesce(F.sum(F.col('count') - 1), F.lit(0)).alias('extra_rows')).first()
    return row.asDict()


def clean_summary(clean):
    from pyspark.sql import functions as F
    row = clean.agg(F.count('*').alias('clean_count'),
                    F.countDistinct('CustomerID').alias('distinct_customers'),
                    F.countDistinct('InvoiceNo').alias('distinct_invoices'),
                    F.countDistinct('CustomerID', 'InvoiceNo').alias('distinct_customer_invoice_pairs'),
                    F.min('InvoiceDate').alias('date_min'), F.max('InvoiceDate').alias('date_max'),
                    F.sum('LineAmount').alias('clean_total_amount')).first().asDict()
    if row['clean_count'] == 0:
        raise ValueError('empty clean dataset: no valid purchase rows')
    if row['clean_total_amount'] is None or row['clean_total_amount'] <= 0:
        raise ValueError('clean total money overflow or invalid total')
    row['clean_total_amount'] = format(row['clean_total_amount'], 'f')
    for field in ('date_min', 'date_max'):
        row[field] = row[field].strftime('%Y-%m-%d %H:%M:%S')
    return row


def clean_frames(raw):
    from pyspark import StorageLevel
    from pyspark.sql import functions as F, types as T
    if raw.columns != list(COLUMNS) or any(not isinstance(f.dataType, T.StringType) for f in raw.schema):
        raise ValueError('raw schema must be exactly 8 string columns')
    normalized = raw.select(*[
        normalized_text(c).alias(c)
        for c in COLUMNS])
    price_udf = F.udf(parse_price, T.StructType([
        T.StructField('value', T.DecimalType(20, 6)), T.StructField('error', T.StringType())]))
    parsed = (normalized.withColumn('_price_parse', price_udf('UnitPrice'))
              .withColumn('_price', F.col('_price_parse.value'))
              .withColumn('_quantity', F.when(F.col('Quantity').rlike(r'\A[+-]?[0-9]+\z'), F.col('Quantity').cast('long')))
              .withColumn('_date', F.to_timestamp('InvoiceDate', 'yyyy-MM-dd HH:mm:ss')))
    amount = (F.col('_quantity').cast('decimal(19,0)') * F.col('_price')).cast('decimal(38,6)')
    parsed = parsed.withColumn('_amount', amount)
    conditions = {
        'csv_structure_invalid': F.lit(False),  # structural preflight or Spark parser aborts the entire run
        'customer_id_invalid': F.col('CustomerID').isNull() | ~F.col('CustomerID').rlike(r'\A[0-9]+\z'),
        'invoice_or_date_invalid': F.col('InvoiceNo').isNull() | F.col('InvoiceDate').isNull() |
            F.col('_date').isNull() | (F.date_format('_date', 'yyyy-MM-dd HH:mm:ss') != F.col('InvoiceDate')),
        'cancelled_invoice': F.lower(F.col('InvoiceNo')).startswith('c'),
        'quantity_invalid': F.col('_quantity').isNull() | (F.col('_quantity') <= 0),
        'unit_price_invalid': F.col('_price').isNull() | (F.col('_price') <= 0),
        'line_amount_invalid': F.col('_amount').isNull(),
    }
    reason = F.lit(None).cast('string')
    for name in reversed(REASONS):
        reason = F.when(conditions[name], F.lit(name)).otherwise(reason)
    annotated = parsed.withColumn('_reject_reason', reason).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        metrics = [F.count('*').alias('raw_count')]
        metrics += [count_if(cond).alias(name) for name, cond in conditions.items()]
        metrics += [count_if(F.col('_price_parse.error') == 'precision').alias('price_precision_errors'),
                    count_if(F.col('_price_parse.error') == 'overflow').alias('price_overflow_errors')]
        metrics += [count_if(F.col(c).isNull()).alias('missing_' + c) for c in COLUMNS]
        aggregates = annotated.agg(*metrics).first().asDict()
        if aggregates['raw_count'] == 0:
            raise ValueError('empty raw dataset')
        if aggregates['price_precision_errors'] or aggregates['price_overflow_errors']:
            raise ValueError('UnitPrice source precision/overflow exceeds decimal(20,6); refusing rounding: {}'.format(
                {k: aggregates[k] for k in ('price_precision_errors', 'price_overflow_errors')}))
        clean = annotated.where(F.col('_reject_reason').isNull()).select(
            'InvoiceNo', 'StockCode', 'Description', F.col('_quantity').alias('Quantity'),
            F.col('_date').alias('InvoiceDate'), F.col('_price').alias('UnitPrice'),
            'CustomerID', 'Country', F.col('_amount').alias('LineAmount'))
        summary = clean_summary(clean)
        by_reason = annotated.agg(*[count_if(F.col('_reject_reason') == name).alias(name) for name in REASONS]).first().asDict()
        rejected = sum(by_reason.values())
        if aggregates['raw_count'] != summary['clean_count'] + rejected:
            raise ValueError('raw/clean/rejected reconciliation failed')
        canonical = annotated.select(*[
            F.coalesce(F.col({'Quantity':'_quantity','UnitPrice':'_price','InvoiceDate':'_date'}[c]).cast('string'), F.col(c)).alias(c)
            if c in ('Quantity', 'UnitPrice', 'InvoiceDate') else F.col(c) for c in COLUMNS])
        dup = duplicates(canonical)
        clean_dup = duplicates(clean.select(*COLUMNS))
        quality = dict(summary, raw_count=aggregates['raw_count'], rejected_count=rejected,
                       rejected_count_by_reason=by_reason,
                       rejection_order=list(REASONS), diagnostic_counts={name:aggregates[name] for name in REASONS},
                       diagnostics_overlap=True, missing_by_column={c:aggregates['missing_'+c] for c in COLUMNS},
                       source_decimal_checks={k:aggregates[k] for k in ('price_precision_errors','price_overflow_errors')},
                       duplicate_normalized_raw=dup, duplicate_extra_rows=dup['extra_rows'], duplicate_clean=clean_dup,
                       duplicate_policy='keep all duplicate rows; 8 normalized columns; extra=sum(group_count-1)',
                       outlier_policy='keep positive valid values; no spending/quantity threshold',
                       currency='GBP', money_meaning='valid purchase value, not net revenue',
                       retained_fraction=str(Decimal(summary['clean_count'])/Decimal(aggregates['raw_count'])),
                       rejected_fraction=str(Decimal(rejected)/Decimal(aggregates['raw_count'])),
                       raw_schema=raw.schema.jsonValue(), clean_schema=clean.schema.jsonValue(),
                       row_reconciliation_passed=True)
        return annotated, clean, quality
    except Exception:
        annotated.unpersist()
        raise


def assert_new_outputs(spark, paths):
    for path in paths:
        hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
        if hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(hadoop_path):
            raise FileExistsError('Existing output preserved: ' + path)


def write_and_verify(clean, path, quality):
    from pyspark.sql import functions as F
    clean.write.mode('errorifexists').parquet(path)
    reread = clean.sparkSession.read.parquet(path)
    before = [(f.name, f.dataType.simpleString()) for f in clean.schema]
    after = [(f.name, f.dataType.simpleString()) for f in reread.schema]
    if before != after:
        raise ValueError('Parquet schema mismatch')
    observed = clean_summary(reread)
    for key, value in observed.items():
        if quality[key] != value:
            raise ValueError('Parquet readback mismatch: ' + key)
    invalid = (F.col('CustomerID').isNull() | ~F.col('CustomerID').rlike(r'\A[0-9]+\z') |
               normalized_text('InvoiceNo').isNull() |
               (F.col('CustomerID') != normalized_text('CustomerID')) |
               (F.col('InvoiceNo') != normalized_text('InvoiceNo')) |
               F.lower('InvoiceNo').startswith('c') | F.col('InvoiceDate').isNull() |
               F.col('Quantity').isNull() | (F.col('Quantity') <= 0) |
               F.col('UnitPrice').isNull() | (F.col('UnitPrice') <= 0) | F.col('LineAmount').isNull() |
               (F.col('LineAmount') != (F.col('Quantity').cast('decimal(19,0)') * F.col('UnitPrice')).cast('decimal(38,6)')))
    violations = reread.where(invalid).count()
    if violations or clean.exceptAll(reread).limit(1).count() or reread.exceptAll(clean).limit(1).count():
        raise ValueError('Parquet content/clean invariant mismatch')
    quality['readback'] = dict(observed, schema=reread.schema.jsonValue(),
                               violation_count=violations, multiset_equal=True, passed=True)
