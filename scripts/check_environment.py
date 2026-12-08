"""Validate the pinned P8 runtime, optionally on real standalone executors.

Run with spark-submit --master spark://spark-master:7077 and --spark to
prove distributed imports. This probe reads no dataset and writes no HDFS.
"""
import argparse
import json
from pathlib import Path


def runtime_record():
    import platform
    import socket
    import sys

    import numpy
    import pyspark
    import scipy
    from scipy.linalg import norm

    versions = {
        "python": platform.python_version(),
        "spark": pyspark.__version__,
        "numpy": numpy.__version__,
        "scipy": scipy.__version__,
    }
    if sys.version_info[:2] != (3, 8):
        raise RuntimeError("P8 requires Python 3.8: " + str(versions))
    expected = {"spark": "3.5.7", "numpy": "1.24.4", "scipy": "1.10.1"}
    if any(versions[name] != value for name, value in expected.items()):
        raise RuntimeError("Pinned P8 package mismatch: " + str(versions))
    paths = {"numpy": numpy.__file__, "scipy": scipy.__file__}
    if any(path.startswith("/tmp/") for path in paths.values()):
        raise RuntimeError("Dependencies must be installed in the image: " + str(paths))
    if norm(numpy.array([3.0, 4.0])) != 5.0:
        raise RuntimeError("NumPy/SciPy binary operation failed")
    return {
        "hostname": socket.gethostname(),
        "python_executable": sys.executable,
        "versions": versions,
        "module_paths": paths,
        "binary_operation": "norm([3,4]) == 5",
    }


def check_partition(rows):
    # Consume only the tiny probe input; no data is read from the pipeline.
    for _ in rows:
        pass
    yield runtime_record()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark", action="store_true", help="Require real standalone executors")
    parser.add_argument("--output", type=Path, help="Create a new JSON evidence file exclusively")
    args = parser.parse_args()
    result = {"driver": runtime_record(), "mode": "driver_only"}
    if args.spark:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("p8-environment-probe").getOrCreate()
        try:
            context = spark.sparkContext
            if not context.master.startswith("spark://"):
                raise RuntimeError("Distributed probe requires standalone master: " + context.master)
            executors = context.parallelize([0, 1], 2).mapPartitions(check_partition).collect()
            if len(executors) != 2:
                raise RuntimeError("Expected one bounded import record per probe partition")
            if any(record["hostname"] == result["driver"]["hostname"] for record in executors):
                raise RuntimeError("Executor probe unexpectedly ran on the driver host")
            result.update(
                mode="standalone_driver_and_executors",
                master=context.master,
                application_id=context.applicationId,
                default_filesystem=context._jsc.hadoopConfiguration().get("fs.defaultFS"),
                executors=executors,
            )
        finally:
            spark.stop()
    result["status"] = "verified"
    content = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as destination:
            destination.write(content)
    print(content, end="")


if __name__ == "__main__":
    main()
