"""
gold_inspections.py: Chicago inspection features per restaurant-month, and the Google vs city closure check.

    spark-submit jobs/gold_inspections.py --silver <path/silver> --gold <path/gold> \
        [--report-out <path/validation>] [--city chicago]

Reads   <silver>/food_inspections/city=<c>/    <silver>/inspection_estab/city=<c>/
        <silver>/establishments/city=<c>/      <silver>/restaurant_link/city=<c>/   (credible links only)
        <gold>/restaurant_summary/             (Google snapshot date, review counts)
Writes  <gold>/inspection_month/city=<c>/      one row per linked restaurant x month, Jan 2010 .. Apr 2021
        <gold>/closure_validation/city=<c>/    one row per linked restaurant: Google label vs city "Out of Business"
        <report-out>/gold_inspections_<c>/     JSON report + checks (default <gold>/_reports)

Feature rules (notebook 03, section 1.5 and 4)
- A restaurant's inspections = all inspections of all its credible linked establishments (ownership changes keep
  the same restaurant across licenses).
- Fail rate uses Canvass + complaint-driven graded inspections only (stable across the July 2018 change);
  re-inspections, license and administrative visits excluded. Pass w/ Conditions and violation counts not used.
- Complaint-driven = Complaint, Short Form Complaint, Suspected Food Poisoning (from silver inspection_kind).
- No Entry / Not Ready only recorded from 2012: the 12-month count is null before 2013-01.
- "Out of Business" is never a feature (it is the closure cross-check).
- Within-period comparison: fail rate minus the citywide restaurant fail rate over the same 12 months.
"""

import argparse
import json

from pyspark.sql import SparkSession, DataFrame, Window, functions as F

SPINE_START, EFFECTIVE_END = "2010-01-01", "2021-04-01"
NO_ENTRY_FROM = "2013-01-01"          # first month with a full 12 months of No Entry / Not Ready recording
WINDOW_BEFORE, WINDOW_AFTER = 6, 24   # closure validation window around the last review (months)


def restaurant_inspections(insp: DataFrame, keys: DataFrame, links: DataFrame) -> DataFrame:
    """gmap_id x inspection (deduplicated) for credible links."""
    li = links.where("credible").select("gmap_id", "estab_key").distinct()
    return (insp.join(keys.select("inspection_id", "estab_key"), "inspection_id")
            .join(li, "estab_key")
            .dropDuplicates(["gmap_id", "inspection_id"]))


def monthly_counts(ri: DataFrame) -> DataFrame:
    kind, res = F.col("inspection_kind"), F.col("results")
    cc = kind.isin("canvass", "complaint_driven")
    counted = ~F.col("is_oob") & (kind != "administrative")
    return (ri.withColumn("month", F.trunc("inspection_date", "month"))
            .groupBy("gmap_id", "month").agg(
                F.sum(counted.cast("int")).alias("n_insp"),
                F.sum((F.col("is_graded") & cc).cast("int")).alias("n_graded_cc"),
                F.sum(((res == "Fail") & cc).cast("int")).alias("n_fail_cc"),
                F.sum((kind == "complaint_driven").cast("int")).alias("n_complaint"),
                F.sum(res.isin("No Entry", "Not Ready").cast("int")).alias("n_no_entry")))


def city_fail_rate(insp: DataFrame) -> DataFrame:
    """Citywide restaurant fail rate (Canvass + complaint-driven), rolling 12 months, per month."""
    cc = F.col("inspection_kind").isin("canvass", "complaint_driven")
    m = (insp.where((F.col("facility_group") == "restaurant") & F.col("is_graded") & cc)
         .withColumn("month", F.trunc("inspection_date", "month"))
         .groupBy("month").agg(F.count(F.lit(1)).alias("g"), F.sum((F.col("results") == "Fail").cast("int")).alias("f")))
    spark = insp.sparkSession
    months = spark.sql(f"SELECT explode(sequence(DATE'{SPINE_START}', DATE'{EFFECTIVE_END}', interval 1 month)) AS month")
    m = months.join(m, "month", "left").fillna(0, subset=["g", "f"])       # every calendar month, so 12 rows = 12 months
    w = Window.orderBy("month").rowsBetween(-11, 0)
    return (m.withColumn("_g", F.sum("g").over(w)).withColumn("_f", F.sum("f").over(w))
            .select("month", F.when(F.col("_g") > 0, F.col("_f") / F.col("_g")).alias("city_fail_rate_12m")))


def build_inspection_month(insp, keys, links, est) -> DataFrame:
    ri = restaurant_inspections(insp, keys, links)
    mc = monthly_counts(ri)
    gm = links.where("credible").select("gmap_id").distinct()
    spine = gm.select("gmap_id", F.explode(F.expr(
        f"sequence(DATE'{SPINE_START}', DATE'{EFFECTIVE_END}', interval 1 month)")).alias("month"))
    cols = ["n_insp", "n_graded_cc", "n_fail_cc", "n_complaint", "n_no_entry"]
    df = spine.join(mc, ["gmap_id", "month"], "left").fillna(0, subset=cols)
    w = Window.partitionBy("gmap_id").orderBy("month")
    r12, prev12, upto = w.rowsBetween(-11, 0), w.rowsBetween(-23, -12), w.rowsBetween(Window.unboundedPreceding, 0)
    df = (df
        .withColumn("insp_12m", F.sum("n_insp").over(r12))
        .withColumn("graded_cc_12m", F.sum("n_graded_cc").over(r12))
        .withColumn("fail_cc_12m", F.sum("n_fail_cc").over(r12))
        .withColumn("fail_rate_12m", F.when(F.col("graded_cc_12m") > 0, F.col("fail_cc_12m") / F.col("graded_cc_12m")))
        .withColumn("complaints_12m", F.sum("n_complaint").over(r12))
        .withColumn("complaints_prev12m", F.sum("n_complaint").over(prev12))
        .withColumn("complaint_trend", F.col("complaints_12m") - F.coalesce("complaints_prev12m", F.lit(0)))
        .withColumn("no_entry_12m", F.when(F.col("month") >= F.lit(NO_ENTRY_FROM).cast("date"),
                                           F.sum("n_no_entry").over(r12)))
        .withColumn("_last", F.max(F.when(F.col("n_insp") > 0, F.col("month"))).over(upto))
        .withColumn("months_since_last_insp", F.months_between("month", "_last").cast("int"))
        .withColumn("ever_inspected", F.col("_last").isNotNull())
        .drop("_last"))
    df = (df.join(F.broadcast(city_fail_rate(insp)), "month", "left")
          .withColumn("fail_rate_rel_12m", F.col("fail_rate_12m") - F.col("city_fail_rate_12m")))
    # risk level of the latest linked license (1 = high, 3 = low)
    latest = links.where("is_latest").select("gmap_id", "estab_key")
    risk = (latest.join(est.select("estab_key", "risk"), "estab_key", "left")
            .select("gmap_id", F.regexp_extract("risk", r"Risk (\d)", 1).cast("int").alias("risk_level")))
    return df.join(risk, "gmap_id", "left")


def build_closure_validation(links, est, rs) -> DataFrame:
    snapshot = rs.agg(F.max("last_any_review_month")).first()[0]
    latest = links.where("is_latest").select("gmap_id", "estab_key", "closed", "first_review_month", "last_rev")
    e = est.select("estab_key", "final_oob_date", "first_oob_date", "last_active_insp", "reopened_after_oob")
    v = (latest.join(e, "estab_key", "left")
         .join(rs.select("gmap_id", "total_reviews", "meets_min_10", "closure_period"), "gmap_id", "left"))
    oob, last = F.col("final_oob_date"), F.col("last_rev")
    status = (F.when(F.col("closed") == 1,
                     F.when(oob.isNull(), "no city closure")
                      .when(oob < F.add_months(last, -WINDOW_BEFORE), "city closure before window")
                      .when(oob > F.add_months(last, WINDOW_AFTER), "city closure after window")
                      .otherwise("city closure in window"))
              .otherwise(F.when(oob.isNull(), "no city closure")
                          .when(oob <= F.lit(snapshot), "city closure before snapshot")
                          .otherwise("city closure after snapshot")))
    return (v.withColumn("city_status", status)
            .withColumn("lag_months", F.months_between(oob, last).cast("int"))
            .withColumn("google_snapshot", F.lit(snapshot).cast("date")))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--silver", required=True)
    p.add_argument("--gold", required=True)
    p.add_argument("--report-out")
    p.add_argument("--city", default="chicago")
    p.add_argument("--state", default="IL")
    p.add_argument("--partitions", type=int, default=16)
    a = p.parse_args()
    spark = (SparkSession.builder.appName(f"gold_inspections_{a.city}")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.partitions)
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    rd = lambda t: spark.read.parquet(f"{a.silver}/{t}/city={a.city}")
    insp, keys, est, links = rd("food_inspections"), rd("inspection_estab"), rd("establishments"), rd("restaurant_link")
    rs = spark.read.parquet(f"{a.gold}/restaurant_summary").where(F.col("state") == a.state)

    im = build_inspection_month(insp, keys, links, est).withColumn("city", F.lit(a.city))
    im.write.mode("overwrite").partitionBy("city").parquet(f"{a.gold}/inspection_month")
    cv = build_closure_validation(links, est, rs).withColumn("city", F.lit(a.city))
    cv.write.mode("overwrite").partitionBy("city").parquet(f"{a.gold}/closure_validation")

    im = spark.read.parquet(f"{a.gold}/inspection_month/city={a.city}")
    cv = spark.read.parquet(f"{a.gold}/closure_validation/city={a.city}")
    n_rest, n_rows = im.select("gmap_id").distinct().count(), im.count()
    months = im.select("month").distinct().count()
    v10 = cv.where("meets_min_10")
    tab = {f"{r['closed']}|{r['city_status']}": r["count"] for r in v10.groupBy("closed", "city_status").count().collect()}
    closed_n = v10.where("closed = 1").count()
    open_n = v10.where("closed = 0").count()
    report = {
        "city": a.city, "restaurants": n_rest, "months": months, "rows": n_rows,
        "share_rows_inspected_12m": im.where("insp_12m > 0").count() / max(n_rows, 1),
        "mean_fail_rate_12m": im.agg(F.avg("fail_rate_12m")).first()[0],
        "validation_10plus_reviews": tab,
        "closed_confirmed_in_window": tab.get("1|city closure in window", 0) / max(closed_n, 1),
        "open_contradicted_before_snapshot": tab.get("0|city closure before snapshot", 0) / max(open_n, 1),
        "median_lag_months_in_window": cv.where("closed = 1 AND city_status = 'city closure in window'")
                                         .approxQuantile("lag_months", [0.5], 0.001),
    }
    checks = {
        "gmap_month_unique": im.select("gmap_id", "month").distinct().count() == n_rows,
        "full_spine": n_rows == n_rest * months,
        "fail_rate_in_0_1": im.where("fail_rate_12m < 0 OR fail_rate_12m > 1").count() == 0,
        "no_month_after_end": im.where(F.col("month") > F.lit(EFFECTIVE_END).cast("date")).count() == 0,
        "one_row_per_restaurant_validation": cv.select("gmap_id").distinct().count() == cv.count(),
    }
    report["checks"], report["checks_passed"] = checks, all(checks.values())
    text = json.dumps(report, indent=2, default=str, sort_keys=True)
    print(text)
    spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
        .text(f"{a.report_out or a.gold + '/_reports'}/gold_inspections_{a.city}")
    spark.stop()
    if not report["checks_passed"]:
        raise SystemExit(f"Hard checks failed: {[k for k, v in checks.items() if not v]}")


if __name__ == "__main__":
    main()
