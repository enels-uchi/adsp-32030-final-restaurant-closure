"""
run_q1_spark.py: run Q1 (Spark SQL) on the gold tables and check it against gold/model_table.

    spark-submit queries/run_q1_spark.py --gold <path/gold> [--states IL,WI,IN,MI,OH]

On Dataproc (copy the two files to gs://<bucket>/code/queries/ first):
    gcloud dataproc jobs submit pyspark gs://<bucket>/code/queries/run_q1_spark.py --cluster <c> --region us-central1 \
        --files gs://<bucket>/code/queries/q1_rolling_windows.sql -- --gold gs://<bucket>/gold

Registers the input views business_month and restaurant_summary, runs q1_rolling_windows.sql, then compares the result
with gold/model_table built by jobs/gold_model_table.py: same (gmap_id, month) rows, and the largest absolute
difference in a few features (should be 0 up to floating point). Prints rows per state.
"""

import argparse
import os

from pyspark.sql import SparkSession, functions as F

CHECK = ["reviews_6m", "avg_rating_3m", "share_low_6m", "resp_rate_6m", "volume_trend_6m", "rel_log_reviews_6m"]


def sql_text():
    here = os.path.dirname(os.path.abspath(__file__))
    for path in (os.path.join(here, "q1_rolling_windows.sql"), "q1_rolling_windows.sql"):   # repo, or --files on Dataproc
        if os.path.exists(path):
            return open(path).read()
    raise FileNotFoundError("q1_rolling_windows.sql")


def q1(spark, bm, rs):
    bm.createOrReplaceTempView("business_month")
    rs.createOrReplaceTempView("restaurant_summary")
    return spark.sql(sql_text())


def compare(out, mt):
    keys = ["gmap_id", "month"]
    a, b = out.select(*keys, *CHECK), mt.select(*keys, *CHECK)
    diffs = (a.alias("q").join(b.alias("m"), keys)
             .agg(*[F.max(F.abs(F.col(f"q.{c}") - F.col(f"m.{c}"))).alias(c) for c in CHECK]).first().asDict())
    return {"rows_q1": out.count(), "rows_model_table": mt.count(),
            "rows_only_in_q1": a.join(b, keys, "left_anti").count(),
            "rows_only_in_model_table": b.join(a, keys, "left_anti").count(),
            "max_abs_diff": diffs}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--states", default="IL,WI,IN,MI,OH")
    a = p.parse_args()
    spark = (SparkSession.builder.appName("q1_rolling_windows").config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    states = [s.strip() for s in a.states.split(",")]
    bm = spark.read.parquet(f"{a.gold}/business_month").where(F.col("state").isin(states))
    rs = spark.read.parquet(f"{a.gold}/restaurant_summary").where(F.col("state").isin(states))
    out = q1(spark, bm, rs).cache()
    print("rows per state:", {r["state"]: r["count"] for r in out.groupBy("state").count().collect()})
    mt = spark.read.parquet(f"{a.gold}/model_table").where(F.col("state").isin(states))
    print("check vs gold/model_table:", compare(out, mt))
    spark.stop()


if __name__ == "__main__":
    main()
