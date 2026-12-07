"""
gold_model_table.py: the staged training table. One row per restaurant x scoring month, features from data up to that
month only, the closure label, and a fixed train / valid / test split. Every model reads this same table.

    spark-submit jobs/gold_model_table.py --gold <path/gold> --silver <path/silver> \
        [--report-out <path/validation>] [--state IL] [--city chicago]

Reads   <gold>/business_month/state=<S>/        monthly review counts (business_month.py)
        <gold>/restaurant_summary/state=<S>/     closed flag, closure period, review totals, category, price
        <gold>/inspection_month/city=<c>/        Chicago inspection features (gold_inspections.py)
        <silver>/restaurant_link/city=<c>/       which restaurants are linked to inspections (credible)
Writes  <gold>/model_table/state=<S>/            features + label + split
        <report-out>/model_table_<S>/            JSON report + checks

Label (option B): at scoring month t, label = 1 if the restaurant closes (last review month C) in t+13 .. t+24, i.e.
"closes 1-2 years from now". Months with C <= t+12 are too close to the closure: split = 'near_closure' (scored for the
dashboard, never trained or evaluated on). Labels are only defined for t <= 2017-12 so the 24-month window ends before
COVID (closures before Dec 2019).
Split by scoring month: train <= 2015, valid 2016, test 2017; later months = 'score' (no label). Google reviews are
sparse before 2016, so an earlier cut-off would leave too few closing restaurants to train on.
The last training label is a closure in Dec 2017 and the first test label a closure in Feb 2018: no closure is a
positive in both train and test (checked).
Scope: restaurants with 10+ reviews; open restaurants silent for 12+ months before Apr 2021 excluded (likely closed but
not marked). Scoring months are quarterly (Jan / Apr / Jul / Oct) with at least 6 months of history.
"""

import argparse
import json

from pyspark.sql import SparkSession, DataFrame, Window, functions as F

LABEL_END = "2017-12-01"          # last scoring month with a label (t + 24 <= Dec 2019)
SCORE_END = "2021-04-01"          # effective end of the review data
SCORE_START = "2008-01-01"
INSP_START = "2011-01-01"         # first month with a full 12 months of inspection history (data starts Jan 2010)
MIN_HISTORY = 6
TRAIN_END_YEAR = 2015            # train: scoring months <= this year
VALID_YEAR = 2016                # valid: this year; test: the rest up to LABEL_END
CATEGORY_MIN = 50                 # primary categories with fewer restaurants are grouped as "Other"

INSPECTION_COLS = ["insp_12m", "fail_rate_12m", "fail_rate_rel_12m", "complaints_12m", "complaint_trend",
                   "no_entry_12m", "months_since_last_insp", "ever_inspected", "risk_level"]


def review_features(bm: DataFrame) -> DataFrame:
    w = Window.partitionBy("gmap_id").orderBy("month")
    def s(col, a, b):
        return F.sum(col).over(w.rowsBetween(a, b))
    def ratio(num, den):
        return F.when(den > 0, num / den)
    df = bm.select("gmap_id", "month", "n_reviews", "n_rated", "sum_rating", "n_low", "n_resp", "n_text", "n_photo",
                   "first_review_month")
    for n in (3, 6, 12):
        df = (df.withColumn(f"reviews_{n}m", s("n_reviews", -(n - 1), 0))
                .withColumn(f"avg_reviews_{n}m", F.col(f"reviews_{n}m") / F.lit(float(n)))
                .withColumn(f"avg_rating_{n}m", ratio(s("sum_rating", -(n - 1), 0), s("n_rated", -(n - 1), 0))))
    df = (df
        .withColumn("reviews_prev6m", s("n_reviews", -11, -6))
        .withColumn("avg_rating_prev6m", ratio(s("sum_rating", -11, -6), s("n_rated", -11, -6)))
        .withColumn("share_low_6m", ratio(s("n_low", -5, 0), s("n_rated", -5, 0)))
        .withColumn("resp_rate_6m", ratio(s("n_resp", -5, 0), s("n_reviews", -5, 0)))
        .withColumn("resp_rate_prev6m", ratio(s("n_resp", -11, -6), s("n_reviews", -11, -6)))
        .withColumn("photo_rate_6m", ratio(s("n_photo", -5, 0), s("n_reviews", -5, 0)))
        .withColumn("text_rate_6m", ratio(s("n_text", -5, 0), s("n_reviews", -5, 0)))
        .withColumn("reviews_to_date", F.sum("n_reviews").over(w.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("_last", F.max(F.when(F.col("n_reviews") > 0, F.col("month"))).over(
            w.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("months_since_last_review", F.months_between("month", "_last").cast("int"))
        .withColumn("age_months", F.months_between("month", "first_review_month").cast("int"))
        .withColumn("volume_trend_6m", F.log((F.col("reviews_6m") + 1) / (F.coalesce("reviews_prev6m", F.lit(0)) + 1)))
        .withColumn("rating_change_6m", F.col("avg_rating_6m") - F.col("avg_rating_prev6m"))
        .withColumn("resp_change_6m", F.col("resp_rate_6m") - F.col("resp_rate_prev6m"))
        .withColumn("log_reviews_to_date", F.log1p("reviews_to_date"))
        .drop("_last", "n_rated", "sum_rating", "n_low", "n_resp", "n_text", "n_photo", "reviews_prev6m",
              "avg_rating_prev6m", "resp_rate_prev6m"))
    return df


def restaurants(rs: DataFrame) -> DataFrame:
    keep = rs.where(F.col("meets_min_10") & ~((F.col("closed") == 0) & F.col("silent_12m")))
    big = (keep.groupBy("primary_category").count().where(F.col("count") >= CATEGORY_MIN)
           .select("primary_category", F.lit(True).alias("_big")))
    return (keep.join(F.broadcast(big), "primary_category", "left")
            .withColumn("category_group", F.when(F.col("_big"), F.col("primary_category")).otherwise("Other"))
            .select("gmap_id", "state", "closed", "closure_period", "category_group", "price_level",
                    F.when(F.col("closed") == 1, F.col("last_review_month")).alias("closure_month")))


def build(bm: DataFrame, rs: DataFrame, im: DataFrame, links: DataFrame) -> DataFrame:
    r = restaurants(rs)
    f = review_features(bm.join(r.select("gmap_id"), "gmap_id"))
    t = F.col("month")
    rows = (f.where((F.month(t) % 3 == 1) & (t >= F.lit(SCORE_START).cast("date")) &
                    (t <= F.lit(SCORE_END).cast("date")) & (F.col("age_months") >= MIN_HISTORY))
            .join(F.broadcast(r), "gmap_id"))
    # peer-relative: same category group, same month
    peer = Window.partitionBy("category_group", "month")
    for n in (3, 6, 12):
        rows = rows.withColumn(f"rel_log_reviews_{n}m",
                               F.log1p(f"reviews_{n}m") - F.avg(F.log1p(f"reviews_{n}m")).over(peer))
    rows = rows.withColumn("rel_rating_6m", F.col("avg_rating_6m") - F.avg("avg_rating_6m").over(peer))
    # label (option B) and split
    lead = F.months_between("closure_month", t)
    labeled = t <= F.lit(LABEL_END).cast("date")
    rows = (rows
        .withColumn("months_to_closure", lead.cast("int"))
        .withColumn("split", F.when(F.col("closed").eqNullSafe(1) & (lead <= 12), "near_closure")
                              .when(~labeled, "score")
                              .when(F.year(t) <= TRAIN_END_YEAR, "train").when(F.year(t) == VALID_YEAR, "valid")
                              .otherwise("test"))
        .withColumn("label", F.when(F.col("split").isin("train", "valid", "test"),
                                    (F.col("closed").eqNullSafe(1) & (lead >= 13) & (lead <= 24)).cast("int"))))
    # Chicago inspection features
    linked = links.where("credible").select("gmap_id").distinct().withColumn("chicago_linked", F.lit(True))
    rows = (rows.join(F.broadcast(linked), "gmap_id", "left")
            .withColumn("chicago_linked", F.coalesce("chicago_linked", F.lit(False)))
            .join(im.select("gmap_id", "month", *INSPECTION_COLS), ["gmap_id", "month"], "left")
            .withColumn("insp_features_ok", F.col("chicago_linked") & (t >= F.lit(INSP_START).cast("date"))))
    return rows


def _closures_disjoint(mt: DataFrame) -> bool:
    """Every closure that is a training positive happens before every closure that is a test positive."""
    c = (mt.where("label = 1").withColumn("closure", F.add_months("month", F.col("months_to_closure")))
           .groupBy("split").agg(F.min("closure").alias("lo"), F.max("closure").alias("hi")))
    d = {r["split"]: r for r in c.collect()}
    return "train" not in d or "test" not in d or d["train"]["hi"] < d["test"]["lo"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--silver", required=True)
    p.add_argument("--report-out")
    p.add_argument("--state", default="IL", help="one state or a comma list, e.g. WI,IN,MI,OH")
    p.add_argument("--city", default="chicago")
    p.add_argument("--partitions", type=int, default=32)
    a = p.parse_args()
    spark = (SparkSession.builder.appName(f"gold_model_table_{a.state.replace(',', '_')}")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.partitions)
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    failed = {}
    for state in [x.strip() for x in a.state.split(",")]:          # one state at a time, same session
        bm = spark.read.parquet(f"{a.gold}/business_month").where(F.col("state") == state)
        rs = spark.read.parquet(f"{a.gold}/restaurant_summary").where(F.col("state") == state)
        im = spark.read.parquet(f"{a.gold}/inspection_month/city={a.city}")
        links = spark.read.parquet(f"{a.silver}/restaurant_link/city={a.city}")
        (build(bm, rs, im, links).repartition("state").write.mode("overwrite").partitionBy("state")
            .parquet(f"{a.gold}/model_table"))

        mt = spark.read.parquet(f"{a.gold}/model_table/state={state}")
        n = mt.count()
        by = {f"{r['split']}|{r['label']}": r["count"] for r in mt.groupBy("split", "label").count().collect()}
        chi = mt.where("insp_features_ok")
        by_chi = {f"{r['split']}|{r['label']}": r["count"] for r in chi.groupBy("split", "label").count().collect()}
        report = {"state": state, "rows": n, "restaurants": mt.select("gmap_id").distinct().count(),
                  "rows_by_split_label": by, "chicago_rows_by_split_label": by_chi,
                  "chicago_restaurants": chi.select("gmap_id").distinct().count(),
                  "positive_rate_train": mt.where("split = 'train'").agg(F.avg("label")).first()[0]}
        checks = {
            "gmap_month_unique": mt.select("gmap_id", "month").distinct().count() == n,
            "labels_only_in_labeled_splits": mt.where("label IS NOT NULL AND split NOT IN ('train','valid','test')").count() == 0,
            "positives_have_12_month_lead": mt.where("label = 1 AND (months_to_closure < 13 OR months_to_closure > 24)").count() == 0,
            "no_labels_after_2017": mt.where(f"label IS NOT NULL AND month > DATE'{LABEL_END}'").count() == 0,
            "train_test_closures_disjoint": _closures_disjoint(mt),
            "no_rows_after_end": mt.where(f"month > DATE'{SCORE_END}'").count() == 0,
        }
        report["checks"], report["checks_passed"] = checks, all(checks.values())
        text = json.dumps(report, indent=2, default=str, sort_keys=True)
        print(text)
        spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
            .text(f"{a.report_out or a.gold + '/_reports'}/model_table_{state}")
        if not report["checks_passed"]:
            failed[state] = [k for k, v in checks.items() if not v]
    spark.stop()
    if failed:
        raise SystemExit(f"Hard checks failed: {failed}")


if __name__ == "__main__":
    main()
