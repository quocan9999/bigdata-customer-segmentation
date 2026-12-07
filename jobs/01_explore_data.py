"""P2 diagnostics on HDFS raw CSV. No row filtering, imputation or ETL outputs."""
import argparse
from datetime import datetime, timezone
import json
import re
import sys
import time
from urllib.parse import urlsplit

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, types as T

COLUMNS = ("InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
           "UnitPrice", "CustomerID", "Country")


def missing(name):
    return F.col(name).isNull() | (F.trim(F.col(name)) == "")


def count_condition(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


def duplicate_summary(frame):
    groups = frame.groupBy(*frame.columns).count()
    result = groups.agg(
        count_condition(F.col("count") > 1).alias("groups"),
        F.sum(F.when(F.col("count") > 1, F.col("count")).otherwise(0)).alias("rows_in_groups"),
        F.sum(F.when(F.col("count") > 1, F.col("count") - 1).otherwise(0)).alias("extra_rows"),
    ).first().asDict()
    return {key: int(value or 0) for key, value in result.items()}


def explore(spark, uri, expected_rows, run_id, source_sha256, dataset_kind):
    started = time.perf_counter()
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in COLUMNS])
    raw = (spark.read.schema(schema).option("header", True).option("enforceSchema", False)
           .option("mode", "FAILFAST").option("multiLine", True)
           .option("quote", '"').option("escape", '"').option("encoding", "UTF-8")
           .csv(uri).persist(StorageLevel.MEMORY_AND_DISK))
    parsed = None
    try:
        row_count = raw.count()
        if row_count != expected_rows or row_count <= 0:
            raise ValueError("Spark/CSV row count mismatch: {} != {}".format(row_count, expected_rows))
        quantity = F.when(F.trim(F.col("Quantity")).rlike(r"^[+-]?[0-9]+$"),
                          F.trim(F.col("Quantity")).cast("long"))
        parsed = (raw.withColumn("_quantity", quantity)
                  .withColumn("_unit_price", F.trim(F.col("UnitPrice")).cast("decimal(20,6)"))
                  .withColumn("_date", F.to_timestamp(F.col("InvoiceDate"), "yyyy-MM-dd HH:mm:ss"))
                  .persist(StorageLevel.MEMORY_AND_DISK))
        quantity_bad = missing("Quantity") | F.col("_quantity").isNull()
        price_bad = missing("UnitPrice") | F.col("_unit_price").isNull()
        date_bad = (~missing("InvoiceDate")) & (
            F.col("_date").isNull() |
            (F.date_format(F.col("_date"), "yyyy-MM-dd HH:mm:ss") != F.col("InvoiceDate")))
        conditions = {
            "cancellation_rows": F.lower(F.trim(F.col("InvoiceNo"))).startswith("c"),
            "quantity_parse_errors_nonmissing": (~missing("Quantity")) & F.col("_quantity").isNull(),
            "quantity_nonpositive": F.col("_quantity") <= 0,
            "quantity_invalid_or_nonpositive": quantity_bad | (F.col("_quantity") <= 0),
            "unit_price_parse_errors_nonmissing": (~missing("UnitPrice")) & F.col("_unit_price").isNull(),
            "unit_price_nonpositive": F.col("_unit_price") <= 0,
            "unit_price_invalid_or_nonpositive": price_bad | (F.col("_unit_price") <= 0),
            "invoice_date_parse_errors_nonmissing": date_bad,
            "customer_id_invalid_nonmissing": (~missing("CustomerID")) & (~F.trim(F.col("CustomerID")).rlike(r"^[0-9]+$")),
            "unit_price_precision_changed_at_scale_6": (
                F.trim(F.col("UnitPrice")).cast("decimal(38,18)") !=
                F.col("_unit_price").cast("decimal(38,18)")),
        }
        metrics = [count_condition(missing(name)).alias("missing_" + name) for name in COLUMNS]
        metrics += [count_condition(condition).alias(name) for name, condition in conditions.items()]
        metrics += [F.countDistinct(F.when(~missing("CustomerID"), F.trim(F.col("CustomerID")))).alias("distinct_customers"),
                    F.countDistinct(F.when(~missing("InvoiceNo"), F.trim(F.col("InvoiceNo")))).alias("distinct_invoices"),
                    F.min("_date").alias("date_min"), F.max("_date").alias("date_max")]
        aggregates = parsed.agg(*metrics).first().asDict()
        normalized = []
        for name in COLUMNS:
            value = F.when(missing(name), F.lit(None)).otherwise(F.trim(F.col(name)))
            typed = {"Quantity": "_quantity", "UnitPrice": "_unit_price", "InvoiceDate": "_date"}.get(name)
            if typed:
                # Keep invalid strings as strings: don't collapse distinct parse failures to one null.
                value = F.when(F.col(typed).isNotNull(), F.col(typed).cast("string")).otherwise(value)
            normalized.append(value.alias(name))
        duplicates_raw = duplicate_summary(raw)
        duplicates_normalized = duplicate_summary(parsed.select(*normalized))
        numeric = {}
        for source, typed in (("Quantity", "_quantity"), ("UnitPrice", "_unit_price")):
            values = parsed.agg(F.count(typed).alias("count"), F.min(typed).alias("min"),
                                F.max(typed).alias("max"), F.avg(typed).alias("mean"),
                                F.stddev(typed).alias("stddev")).first().asDict()
            quantiles = parsed.approxQuantile(typed, [0.0, .25, .5, .75, .95, .99, 1.0], .001)
            values["quantile_probabilities"] = [0.0, .25, .5, .75, .95, .99, 1.0]
            values["quantiles"] = quantiles
            values["quantile_relative_error"] = .001
            if len(quantiles) == 7:
                q1, q3 = quantiles[1], quantiles[3]
                low, high = q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)
                values["iqr_lower_bound"] = low
                values["iqr_upper_bound"] = high
                values["iqr_outlier_rows"] = parsed.agg(count_condition(
                    (F.col(typed) < low) | (F.col(typed) > high)).alias("n")).first()["n"]
            numeric[source] = values
        # Only bounded samples and one-row aggregates reach the driver.
        sample = [row.asDict() for row in raw.limit(5).collect()]
        extremes = {}
        for name, typed in (("Quantity", "_quantity"), ("UnitPrice", "_unit_price")):
            extremes[name] = [row.asDict() for row in parsed.orderBy(F.col(typed).desc_nulls_last())
                              .select(*COLUMNS).limit(5).collect()]
        return {"run_id": run_id, "status": "complete", "dataset_kind": dataset_kind,
                "instructor_approval": "pending", "source_uri": uri, "source_csv_sha256": source_sha256,
                "application_id": spark.sparkContext.applicationId, "master": spark.sparkContext.master,
                "spark_version": spark.version, "session_timezone": "UTC", "raw_count": row_count,
                "expected_csv_rows": expected_rows, "raw_schema": raw.schema.jsonValue(),
                "cast_schema": parsed.select("_quantity", "_unit_price", "_date").schema.jsonValue(),
                "missing_by_column": {name: aggregates["missing_" + name] for name in COLUMNS},
                "diagnostic_counts": {name: aggregates[name] for name in conditions},
                "distinct_customers_nonmissing_trimmed": aggregates["distinct_customers"],
                "distinct_invoices_nonmissing_trimmed": aggregates["distinct_invoices"],
                "distinct_scope": "all raw rows including cancellations; trim identifiers; exclude null/blank IDs",
                "date_min": aggregates["date_min"], "date_max": aggregates["date_max"],
                "duplicate_raw_8_columns": duplicates_raw,
                "duplicate_normalized_8_columns": duplicates_normalized,
                "duplicate_definition": "8 columns; normalized = trimmed text, canonical parsed long/decimal(20,6)/timestamp; invalid strings retained; extra_rows=sum(group_count-1)",
                "numeric_distributions_all_parseable_rows": numeric,
                "sample_rows_limit_5": sample, "largest_value_samples_limit_5": extremes,
                "diagnostics_overlap": True, "rows_removed": 0, "cleaning_applied": False,
                "csv_parse_mode": "FAILFAST; explicit header; multiLine; quotes doubled",
                "analysis_seconds_before_write": time.perf_counter() - started,
                "observed_at": datetime.now(timezone.utc).isoformat()}
    finally:
        if parsed is not None:
            parsed.unpersist()
        raw.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-uri", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected-rows", type=int, required=True)
    parser.add_argument("--source-sha256", required=True)
    parser.add_argument("--dataset-kind", choices=("research_candidate", "synthetic_fixture"),
                        default="research_candidate")
    args = parser.parse_args()
    uri = urlsplit(args.input_uri)
    if uri.scheme != "hdfs" or not uri.netloc or uri.query or uri.fragment:
        parser.error("input must be an explicit HDFS URI")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}", args.run_id):
        parser.error("unsafe run-id")
    if not re.fullmatch(r"[0-9a-fA-F]{64}", args.source_sha256) or args.expected_rows <= 0:
        parser.error("positive expected-rows and a SHA-256 are required")
    spark = (SparkSession.builder.appName("P2ExploreOnlineRetail")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.caseSensitive", "true").config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.csv.parser.columnPruning.enabled", "false").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        if not spark.sparkContext.master.startswith("spark://"):
            raise ValueError("P2 integration requires a standalone Spark master")
        result = explore(spark, args.input_uri, args.expected_rows, args.run_id,
                         args.source_sha256, args.dataset_kind)
        output = "hdfs://namenode:8020/bigdata/results/metrics/{}/exploration".format(args.run_id)
        payload = json.dumps(result, ensure_ascii=False, default=str, sort_keys=True)
        spark.createDataFrame([(payload,)], ["value"]).coalesce(1).write.mode("errorifexists").text(output)
        print("EXPLORATION_OUTPUT:", output, flush=True)
        print("EXPLORATION_RESULT_JSON:", payload, flush=True)
        print("EXPLORATION_STATUS: PASS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print("EXPLORATION_STATUS: FAIL", file=sys.stderr, flush=True)
        raise
