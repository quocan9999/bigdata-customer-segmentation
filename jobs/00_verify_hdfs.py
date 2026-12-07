"""Verify cluster Spark -> HDFS -> Spark with a tiny probe, NOT research data.

Writes only a new Parquet directory under /bigdata/smoke/<run_id>/.
Never deletes or overwrites an existing HDFS path.
"""
import argparse
from datetime import datetime, timezone
import json
import re
import sys
from urllib.parse import urlsplit
from uuid import uuid4


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-uri", default="hdfs://namenode:8020/bigdata/smoke/probe.txt"
    )
    parser.add_argument(
        "--run-id",
        default="p1-{}-{}".format(
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), uuid4().hex[:8]
        ),
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}", args.run_id):
        parser.error("run-id must be a safe, single path component (1..96 characters)")
    source = urlsplit(args.input_uri)
    if source.scheme != "hdfs" or not source.netloc or source.query or source.fragment:
        parser.error("input-uri must be an explicit hdfs://host:port/path URI")
    output_uri = "hdfs://namenode:8020/bigdata/smoke/{}/roundtrip".format(args.run_id)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("VerifySparkHDFSRoundTrip").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        master = spark.sparkContext.master
        print("SMOKE_TEST_RUN_ID:", args.run_id, flush=True)
        print("SMOKE_TEST_MASTER:", master, flush=True)
        print("SMOKE_TEST_APPLICATION_ID:", spark.sparkContext.applicationId, flush=True)
        print("SMOKE_TEST_SPARK_VERSION:", spark.version, flush=True)
        print("SMOKE_TEST_SOURCE:", args.input_uri, flush=True)
        if not master.startswith("spark://"):
            raise RuntimeError("P1 requires a standalone cluster master, not local mode")

        frame = spark.read.text(args.input_uri)
        row_count = frame.count()
        print("SMOKE_TEST_ROW_COUNT:", row_count, flush=True)
        # Bounded collection is only for this one-line synthetic environment probe.
        # No raw/clean research dataset is collected by this job.
        values = [row["value"] for row in frame.take(2)]
        if row_count != 1 or values != ["hdfs_and_spark_ok"]:
            raise RuntimeError("Probe must contain exactly one line: hdfs_and_spark_ok")
        frame.show(2, truncate=False)

        print("SMOKE_TEST_OUTPUT:", output_uri, flush=True)
        frame.write.mode("errorifexists").parquet(output_uri)
        reloaded = spark.read.parquet(output_uri)
        readback_count = reloaded.count()
        readback_values = [row["value"] for row in reloaded.take(2)]
        if readback_count != row_count or readback_values != values:
            raise RuntimeError("HDFS Parquet readback differs from the input probe")
        reloaded.show(2, truncate=False)
        result = {
            "run_id": args.run_id,
            "application_id": spark.sparkContext.applicationId,
            "master": master,
            "spark_version": spark.version,
            "input_uri": args.input_uri,
            "output_uri": output_uri,
            "input_row_count": row_count,
            "readback_row_count": readback_count,
            "content_matches": readback_values == values,
            "synthetic_probe": True,
            "status": "PASS",
        }
        print("SMOKE_TEST_READBACK_ROW_COUNT:", readback_count, flush=True)
        print("SMOKE_TEST_RESULT_JSON:", json.dumps(result, sort_keys=True), flush=True)
        print("SMOKE_TEST_STATUS: PASS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print("SMOKE_TEST_STATUS: FAIL", file=sys.stderr, flush=True)
        raise
