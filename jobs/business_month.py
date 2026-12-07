"""
business_month.py: silver reviews + business -> gold restaurant x month signals.

    spark-submit jobs/business_month.py --silver <path/silver> --gold <path/gold> \
        [--report-out <path/validation>] [--states IL,OH,...]

On Dataproc:
    gcloud dataproc jobs submit pyspark gs://<bucket>/code/business_month.py --cluster <c> --region us-central1 \
        -- --silver gs://<bucket>/silver --gold gs://<bucket>/gold --report-out gs://<bucket>/validation

Reads   <silver>/business/state=*/   and   <silver>/reviews/state=*/year=*/
Writes  (zstd Parquet, partitioned by state)
    <gold>/business_month/              one row per (gmap_id, month); months with no reviews filled with 0
    <gold>/restaurant_summary/          one row per restaurant, with the analysis flags
    <report-out>/business_month/        JSON counts + conservation check (default <gold>/_reports)

Rules (from notebooks/01_eda_reviews_illinois.ipynb)
- Scope: is_restaurant, status open or permanently_closed (temporarily_closed / unknown excluded).
- Reviews from 2005-01-01 through the effective end of the data, April 2021 (5.2, 2.3).
  Unrated reviews count toward volume, not rating averages.
- Unparsed state -> the file's state; unparsed city / zip -> "Unknown" (5.5).
- closure_period for closed restaurants, from the last review month (6.3):
  pre_covid < 2019-12, boundary 2019-12..2020-02, covid >= 2020-03. Null for open restaurants.
- Flags, not filters, so the analysis can apply and vary them:
  meets_min_10 / meets_min_20 (6.4), silent_12m = open with no review from May 2020 on, counting
  reviews after the effective end too (a later review proves the restaurant was operating) (6.2).
- months_before_last_review: 0 = last month with a review. The calendar-matched comparison (6.1)
  is built in the analysis notebook from business_month + restaurant_summary.
"""

import argparse
import json

from pyspark.sql import SparkSession, DataFrame, Window, functions as F

MIN_DATE = "2005-01-01"
EFFECTIVE_END = "2021-04-01"          # last complete month (month start)
BOUNDARY_START = "2019-12-01"
COVID_START = "2020-03-01"
KEEP_STATUS = ("open", "permanently_closed")
SILENT_MONTHS = 12


# ---------------------------------------------------------------------------
# Transforms (pure DataFrame functions, called directly by the tests)
# ---------------------------------------------------------------------------
def select_restaurants(business: DataFrame) -> DataFrame:
    return (business
        .where(F.col("is_restaurant") & F.col("status").isin(*KEEP_STATUS))
        .select("gmap_id", "state", "name",
                F.coalesce("addr_state", "state").alias("addr_state"),
                F.coalesce("city", F.lit("Unknown")).alias("city"),
                F.coalesce("zip", F.lit("Unknown")).alias("zip"),
                "latitude", "longitude", "primary_category", "price_level",
                F.col("avg_rating").alias("google_avg_rating"), "num_of_reviews", "status",
                (F.col("status") == "permanently_closed").cast("int").alias("closed")))


def clean_reviews(reviews: DataFrame) -> DataFrame:
    return (reviews
        .where((F.col("review_ts") >= F.lit(MIN_DATE).cast("timestamp"))
               & (F.col("review_month") <= F.lit(EFFECTIVE_END).cast("date")))
        .select("gmap_id", "review_month", "rating", "text_len", "n_pics", "has_resp"))


def monthly(rev: DataFrame, restaurants: DataFrame) -> DataFrame:
    """Join (broadcast the small restaurant table) and aggregate to gmap_id x month."""
    joined = rev.join(F.broadcast(restaurants.select("gmap_id")), "gmap_id")
    rated = F.col("rating").isNotNull()
    return (joined.groupBy("gmap_id", F.col("review_month").alias("month")).agg(
        F.count(F.lit(1)).alias("n_reviews"),
        F.sum(rated.cast("int")).alias("n_rated"),
        F.sum(F.when(rated, F.col("rating"))).alias("sum_rating"),
        F.sum(F.when(rated, (F.col("rating") <= 2).cast("int"))).alias("n_low"),
        F.sum(F.when(rated, (F.col("rating") == 5).cast("int"))).alias("n_5star"),
        F.sum(F.col("has_resp").cast("int")).alias("n_resp"),
        F.sum((F.col("text_len") > 0).cast("int")).alias("n_text"),
        F.sum("text_len").alias("sum_text_len"),
        F.sum((F.col("n_pics") > 0).cast("int")).alias("n_photo"),
    ))


COUNTS = ["n_reviews", "n_rated", "sum_rating", "n_low", "n_5star", "n_resp", "n_text", "sum_text_len", "n_photo"]


def fill_months(agg: DataFrame) -> DataFrame:
    """One row for every month between each restaurant's first and last review; gaps get 0."""
    span = agg.groupBy("gmap_id").agg(F.min("month").alias("first_review_month"),
                                      F.max("month").alias("last_review_month"))
    spine = span.select(
        "gmap_id", "first_review_month", "last_review_month",
        F.explode(F.expr("sequence(first_review_month, last_review_month, interval 1 month)")).alias("month"))
    return spine.join(agg, ["gmap_id", "month"], "left").fillna(0, subset=COUNTS)


def add_windows(df: DataFrame) -> DataFrame:
    """Per-month ratios, 6- and 12-month rolling windows, alignment columns."""
    w = Window.partitionBy("gmap_id").orderBy("month")

    def roll(n):
        return w.rowsBetween(-(n - 1), 0)      # the spine has no gaps, so n rows = n months

    def ratio(num, den):
        return F.when(den > 0, num / den)

    out = df
    for n in (6, 12):
        r = roll(n)
        out = (out
            .withColumn(f"reviews_{n}m", F.sum("n_reviews").over(r))
            .withColumn(f"avg_rating_{n}m", ratio(F.sum("sum_rating").over(r), F.sum("n_rated").over(r)))
            .withColumn(f"share_low_{n}m", ratio(F.sum("n_low").over(r), F.sum("n_rated").over(r)))
            .withColumn(f"resp_rate_{n}m", ratio(F.sum("n_resp").over(r), F.sum("n_reviews").over(r))))

    return (out
        .withColumn("avg_rating", ratio(F.col("sum_rating"), F.col("n_rated")))
        .withColumn("share_low", ratio(F.col("n_low"), F.col("n_rated")))
        .withColumn("share_5star", ratio(F.col("n_5star"), F.col("n_rated")))
        .withColumn("resp_rate", ratio(F.col("n_resp"), F.col("n_reviews")))
        .withColumn("text_rate", ratio(F.col("n_text"), F.col("n_reviews")))
        .withColumn("avg_text_len", ratio(F.col("sum_text_len"), F.col("n_text")))
        .withColumn("photo_rate", ratio(F.col("n_photo"), F.col("n_reviews")))
        .withColumn("reviews_mom_change", F.col("n_reviews") - F.lag("n_reviews").over(w))
        .withColumn("months_since_first_review", F.months_between("month", "first_review_month").cast("int"))
        .withColumn("months_before_last_review", F.months_between("last_review_month", "month").cast("int")))


def last_any_review(reviews: DataFrame) -> DataFrame:
    """Last review month using ALL reviews from 2005 on, including after the effective end.
    Used only for silence: a review after April 2021 proves the restaurant was still operating."""
    return (reviews.where(F.col("review_ts") >= F.lit(MIN_DATE).cast("timestamp"))
            .groupBy("gmap_id").agg(F.max("review_month").alias("last_any_review_month")))


def restaurant_flags(df: DataFrame) -> DataFrame:
    """Columns that depend only on the restaurant: closure period, gap to the effective end, silence.
    Expects last_review_month (within the analysis window) and last_any_review_month (all reviews)."""
    end = F.lit(EFFECTIVE_END).cast("date")
    gap = F.months_between(end, "last_review_month").cast("int")
    gap_any = F.months_between(end, "last_any_review_month").cast("int")      # negative if reviewed after the end
    last = F.col("last_review_month")
    period = (F.when(F.col("closed") == 0, F.lit(None).cast("string"))
               .when(last >= F.lit(COVID_START).cast("date"), "covid")
               .when(last >= F.lit(BOUNDARY_START).cast("date"), "boundary")
               .otherwise("pre_covid"))
    return (df
        .withColumn("gap_to_effective_end", gap)
        .withColumn("closure_period", period)
        .withColumn("silent_12m", (F.col("closed") == 0) & (gap_any >= SILENT_MONTHS)))


def build(business: DataFrame, reviews: DataFrame):
    """Returns (business_month, restaurant_summary, monthly_agg)."""
    restaurants = select_restaurants(business)
    agg = monthly(clean_reviews(reviews), restaurants)

    labels = (restaurants.select("gmap_id", "state", "closed", "primary_category", "city")
              .join(last_any_review(reviews), "gmap_id", "left"))
    bm = restaurant_flags(add_windows(fill_months(agg)).join(F.broadcast(labels), "gmap_id"))

    totals = bm.groupBy("gmap_id").agg(
        F.sum("n_reviews").alias("total_reviews"),
        F.count(F.lit(1)).alias("active_months"),
        F.sum((F.col("n_reviews") == 0).cast("int")).alias("zero_months"),
        (F.sum("sum_rating") / F.sum("n_rated")).alias("lifetime_avg_rating"))
    per_rest = bm.select("gmap_id", "first_review_month", "last_review_month", "last_any_review_month",
                         "gap_to_effective_end", "closure_period", "silent_12m").dropDuplicates(["gmap_id"])
    summary = (totals.join(per_rest, "gmap_id").join(restaurants, "gmap_id")
               .withColumn("meets_min_10", F.col("total_reviews") >= 10)
               .withColumn("meets_min_20", F.col("total_reviews") >= 20))
    bm = bm.join(summary.select("gmap_id", "total_reviews", "meets_min_10", "meets_min_20"), "gmap_id")
    return bm, summary, agg


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--silver", required=True, help="silver base path holding business/ and reviews/")
    p.add_argument("--gold", required=True, help="gold base path; business_month/ and restaurant_summary/ go here")
    p.add_argument("--report-out", help="base path for the JSON report (default: <gold>/_reports)")
    p.add_argument("--states", default=None, help="comma list to restrict, e.g. IL,OH (default: all)")
    p.add_argument("--partitions", type=int, default=64)
    args = p.parse_args()

    spark = (SparkSession.builder.appName("business_month")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")   # replace only the states written
             .config("spark.sql.shuffle.partitions", args.partitions)
             .getOrCreate())

    business = spark.read.parquet(f"{args.silver}/business")
    reviews = spark.read.parquet(f"{args.silver}/reviews")
    if args.states:
        states = [s.strip() for s in args.states.split(",")]
        business = business.where(F.col("state").isin(states))
        reviews = reviews.where(F.col("state").isin(states))      # partition pruning

    bm, summary, agg = build(business, reviews)
    bm = bm.persist()            # small (restaurant x month); reused by the report and the write
    summary = summary.persist()

    joined_reviews = agg.agg(F.sum("n_reviews")).first()[0]
    bm_reviews = bm.agg(F.sum("n_reviews")).first()[0]

    def counts(df, *cols):
        return {"_".join(str(r[c]) for c in cols): r["count"] for r in df.groupBy(*cols).count().collect()}

    report = {
        "effective_end": EFFECTIVE_END,
        "restaurants_in_scope": select_restaurants(business).count(),
        "restaurants_with_reviews": summary.count(),
        "by_closed": counts(summary, "closed"),
        "closed_by_period": counts(summary.where("closed = 1"), "closure_period"),
        "open_silent_12m": summary.where("silent_12m").count(),
        "meets_min_10_by_closed": counts(summary.where("meets_min_10"), "closed"),
        "meets_min_20_by_closed": counts(summary.where("meets_min_20"), "closed"),
        "business_month_rows": bm.count(),
        "zero_review_months": bm.where("n_reviews = 0").count(),
        "max_month": str(bm.agg(F.max("month")).first()[0]),
        "joined_reviews": joined_reviews,
        "business_month_reviews": bm_reviews,
        "conservation_ok": joined_reviews == bm_reviews,
    }

    (bm.repartition("state").write.mode("overwrite").partitionBy("state")
        .parquet(f"{args.gold}/business_month"))
    (summary.repartition("state").write.mode("overwrite").partitionBy("state")
        .parquet(f"{args.gold}/restaurant_summary"))

    text = json.dumps(report, indent=2, default=str, sort_keys=True)
    print(text)
    spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
        .text(f"{args.report_out or args.gold + '/_reports'}/business_month")
    if not report["conservation_ok"]:
        raise SystemExit("Conservation check failed: review counts changed between join and output.")
    spark.stop()


if __name__ == "__main__":
    main()
