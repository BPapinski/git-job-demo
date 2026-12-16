import argparse
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import SparkSession


def main() -> int:
    parser = argparse.ArgumentParser(description="Demo Lakeflow Job task sourced from Git")
    parser.add_argument("--greeting", default="Hello from a Git-based Lakeflow Job")
    parser.add_argument("--n", type=int, default=10, help="How many rows to compute")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    rows = spark.range(args.n).withColumn("is_even", F.col("id") % 2 == 0)
    even_count = rows.filter(F.col("is_even")).count()
    odd_count = args.n - even_count

    print(json.dumps({
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "greeting": args.greeting,
        "python": sys.version,
        "spark": spark.version,
        "job_id": os.environ.get("DATABRICKS_JOB_ID"),
        "job_run_id": os.environ.get("DATABRICKS_JOB_RUN_ID"),
        "task_run_id": os.environ.get("DATABRICKS_JOB_TASK_RUN_ID"),
        "trigger_type": os.environ.get("DATABRICKS_JOB_TRIGGER_TYPE"),
        "input_rows": args.n,
        "even_rows": even_count,
        "odd_rows": odd_count,
    }, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
