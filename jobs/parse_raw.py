"""
parse_raw.py: Google Local bronze JSON (.json.gz) -> silver Parquet.

One state per run.

    spark-submit jobs/parse_raw.py \
        --reviews <path/review-Illinois.json.gz> \
        --meta    <path/meta-Illinois.json.gz> \
        --state   IL \
        --out     <path/silver> \
        [--report-out <path/validation>]

Paths can be local files or gs:// (GCS connector needed for gs://; built into Dataproc).

On Dataproc:
    gcloud dataproc jobs submit pyspark gs://<bucket>/code/parse_raw.py --cluster <c> --region us-central1 \
        -- --reviews gs://<bucket>/bronze/google/review/review-Illinois.json.gz \
           --meta gs://<bucket>/bronze/google/meta/meta-Illinois.json.gz --state IL \
           --out gs://<bucket>/silver --report-out gs://<bucket>/validation \
           --salt-file gs://<bucket>/secrets/reviewer_salt

Outputs (zstd Parquet):
    <out>/business/state=IL/                 one row per gmap_id
    <out>/reviews/state=IL/year=YYYY/        one row per review_key
    <report-out>/parse_IL/                   JSON report: counts, nulls and status breakdown
                                             (default <out>/_reports/parse_IL/)

Design notes
- gzip can't be split, so Spark reads each .json.gz in a single task. We read it as
  plain text (cheap: just decompression), repartition, and only then parse the JSON,
  so parsing runs in parallel across executors.
- An explicit schema skips Spark's schema-inference pass (a second full read of 7 GB)
  and makes malformed lines visible via _corrupt_record.
- Memory does not grow with data size: nothing is cached. Raw line counts are collected
  during the write itself (DataFrame.observe), and every other report figure is computed
  afterwards from the Parquet just written (columnar, so those reads are small). The raw
  file is read once. (The first Illinois run cached the full parsed reviews and lost
  executors to memory pressure on 8 GB workers.)
- Reviewer privacy: `name` is dropped and `user_id` is replaced by a salted SHA-256 hash
  before anything is written. Set REVIEWER_SALT in the environment (never commit it).
"""

import argparse
import json
import os

from pyspark.sql import Observation, SparkSession, DataFrame, Window, functions as F, types as T

# ---------------------------------------------------------------------------
# Schemas (field names checked against the first records of review-/meta-Illinois)
# ---------------------------------------------------------------------------
REVIEW_SCHEMA = T.StructType([
    T.StructField("user_id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("time", T.LongType()),             # ms since epoch
    T.StructField("rating", T.DoubleType()),         # read as double, cast to int below
    T.StructField("text", T.StringType()),
    T.StructField("pics", T.ArrayType(T.StructType([
        T.StructField("url", T.ArrayType(T.StringType()))]))),
    T.StructField("resp", T.StructType([
        T.StructField("time", T.LongType()),
        T.StructField("text", T.StringType())])),
    T.StructField("gmap_id", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])

META_SCHEMA = T.StructType([
    T.StructField("name", T.StringType()),
    T.StructField("address", T.StringType()),
    T.StructField("gmap_id", T.StringType()),
    T.StructField("description", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("category", T.ArrayType(T.StringType())),
    T.StructField("avg_rating", T.DoubleType()),
    T.StructField("num_of_reviews", T.LongType()),
    T.StructField("price", T.StringType()),
    T.StructField("state", T.StringType()),          # raw status text, NOT the US state
    T.StructField("_corrupt_record", T.StringType()),
])

# Food-service categories (from the category EDA in notebook 01).
RESTAURANT_RE = (
    r"(restaurant|\bcaf[eé]\b|coffee shop|\bbar\b|\bpub\b|brewpub|gastropub|bakery|"
    r"fast food|pizza|diner|\bgrill\b|bistro|eatery|steak ?house|sushi|taco|taqueria|"
    r"burger|hamburger|sandwich|\bdeli\b|food truck|chicken wings|bagel|donut|doughnut|"
    r"ice cream|juice|tea house|bubble tea|brunch|buffet|barbecue|bbq|noodle|\bramen\b|\bpho\b)"
)
# Categories that match the pattern above but are not places that serve food.
NOT_RESTAURANT_RE = r"(supply|supplier|equipment|wholesale|consultant|furniture|stool|association)"


# ---------------------------------------------------------------------------
# Transforms (pure functions on DataFrames so tests can call them directly)
# ---------------------------------------------------------------------------
def parse_status(col):
    """Raw `state` text -> open / permanently_closed / temporarily_closed / unknown.

    The raw field mixes closure status with live hours at scrape time, e.g.
    "Permanently closed", "Open ⋅ Closes 10PM", "Closed ⋅ Opens 4PM",
    "Closes soon ⋅ 6PM ⋅ Opens 9AM Mon". "Closed ⋅ Opens…" is closed for the DAY,
    i.e. an operating business, so only the two explicit prefixes count as closures.
    """
    s = F.trim(col)
    return (F.when(s.isNull() | (s == ""), "unknown")
             .when(s.rlike(r"(?i)^permanently closed"), "permanently_closed")
             .when(s.rlike(r"(?i)^temporarily closed"), "temporarily_closed")
             .otherwise("open"))


def transform_business(raw: DataFrame, state: str) -> DataFrame:
    # "Name, 10 E Main St #105, East Dundee, IL 60118" -> city / state / zip from the tail
    addr_re = r",\s*([^,]+),\s*([A-Z]{2})\s+(\d{5})(?:-\d{4})?\s*$"
    def food(c):
        return c.rlike(RESTAURANT_RE) & ~c.rlike(NOT_RESTAURANT_RE)

    cats_lower = F.transform("category", lambda c: F.lower(c))
    # is_restaurant: PRIMARY category is food service (excludes e.g. a grocery store whose
    # secondary category is "Deli"). serves_food: ANY category matches (broader, kept for reference).
    is_food = food(F.lower(F.col("category")[0]))
    serves_food = F.exists(cats_lower, food)

    # Duplicate gmap_ids: keep the most complete row, deterministically
    # (most reviews, then most non-null fields), instead of dropDuplicates' arbitrary pick.
    completeness = sum(F.col(c).isNotNull().cast("int")
                       for c in ["address", "latitude", "category", "avg_rating", "price", "state"])
    w = Window.partitionBy("gmap_id").orderBy(F.col("num_of_reviews").desc_nulls_last(),
                                              completeness.desc(), F.col("name"))

    return (raw
        .where(F.col("_corrupt_record").isNull() & F.col("gmap_id").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .select(
            "gmap_id",
            "name",
            "address",
            F.when(F.regexp_extract("address", addr_re, 1) != "", F.regexp_extract("address", addr_re, 1)).alias("city"),
            F.when(F.regexp_extract("address", addr_re, 2) != "", F.regexp_extract("address", addr_re, 2)).alias("addr_state"),
            F.when(F.regexp_extract("address", addr_re, 3) != "", F.regexp_extract("address", addr_re, 3)).alias("zip"),
            "latitude",
            "longitude",
            "category",
            F.col("category")[0].alias("primary_category"),
            F.coalesce(is_food, F.lit(False)).alias("is_restaurant"),
            F.coalesce(serves_food, F.lit(False)).alias("serves_food"),
            "price",
            F.when(F.col("price").rlike(r"^\$+$"), F.length("price")).cast("int").alias("price_level"),
            "avg_rating",
            "num_of_reviews",
            F.col("state").alias("status_raw"),
            parse_status(F.col("state")).alias("status"),
            "description",
            F.lit(state).alias("state"),
        ))


def transform_reviews(raw: DataFrame, state: str, salt: str) -> DataFrame:
    ts = F.expr("timestamp_millis(time)")
    return (raw
        .where(F.col("_corrupt_record").isNull() & F.col("gmap_id").isNotNull() & F.col("time").isNotNull())
        .select(
            F.substring(F.sha2(F.concat_ws("|", F.coalesce("user_id", F.lit("")), "gmap_id",
                                           F.col("time").cast("string")), 256), 1, 32).alias("review_key"),
            "gmap_id",
            F.substring(F.sha2(F.concat(F.lit(salt), F.coalesce("user_id", F.lit(""))), 256), 1, 16).alias("user_hash"),
            ts.alias("review_ts"),
            F.date_trunc("month", ts).cast("date").alias("review_month"),
            F.col("rating").cast("int").alias("rating"),
            "text",
            F.coalesce(F.length("text"), F.lit(0)).alias("text_len"),
            F.coalesce(F.size("pics"), F.lit(0)).alias("n_pics"),     # size(null) = -1 -> handled below
            F.col("resp.text").isNotNull().alias("has_resp"),
            F.col("resp.text").alias("resp_text"),
            F.expr("timestamp_millis(resp.time)").alias("resp_ts"),
            F.lit(state).alias("state"),
            F.year(ts).alias("year"),
        )
        .withColumn("n_pics", F.greatest("n_pics", F.lit(0)))
        .dropDuplicates(["review_key"]))


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------
def read_json_parallel(spark, path, schema, partitions):
    """Read .json.gz as text (1 task), spread lines across partitions, then parse."""
    lines = spark.read.text(path).repartition(partitions)
    parsed = lines.select(
        F.from_json("value", schema, {"mode": "PERMISSIVE",
                                      "columnNameOfCorruptRecord": "_corrupt_record"}).alias("j"),
        F.col("value"))
    # from_json leaves _corrupt_record null; flag lines that failed to parse entirely
    return parsed.select(
        *[F.col(f"j.{f.name}") for f in schema.fields if f.name != "_corrupt_record"],
        F.when(F.col("j").isNull() | F.col("j.gmap_id").isNull(), F.col("value")).alias("_corrupt_record"))


def null_counts(df: DataFrame) -> dict:
    row = df.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in df.columns]).first()
    return row.asDict()


def observe_raw(raw: DataFrame, name: str):
    """Attach line / corrupt-line counters that are filled in by the next action (the write),
    so the raw file doesn't need a separate pass or a cache to be counted."""
    obs = Observation(name)
    observed = raw.observe(obs,
                           F.count(F.lit(1)).alias("lines"),
                           F.sum(F.col("_corrupt_record").isNotNull().cast("long")).alias("corrupt"))
    return observed, obs


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--reviews", required=True)
    p.add_argument("--meta", required=True)
    p.add_argument("--state", required=True, help="two-letter code used as the partition value, e.g. IL")
    p.add_argument("--out", required=True, help="silver base path (business/ and reviews/ are written under it)")
    p.add_argument("--report-out", help="base path for the JSON report (default: <out>/_reports)")
    p.add_argument("--partitions", type=int, default=64, help="parse parallelism for the reviews file")
    p.add_argument("--max-records-per-file", type=int, default=1_500_000)
    p.add_argument("--salt-file", help="path (local or gs://) to a one-line file holding the reviewer salt; "
                                       "used when REVIEWER_SALT isn't set (e.g. on Dataproc)")
    args = p.parse_args()

    spark = (SparkSession.builder.appName(f"parse_raw_{args.state}")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")   # replace only the states written
             .config("spark.sql.shuffle.partitions", args.partitions)
             .getOrCreate())

    salt = os.environ.get("REVIEWER_SALT")
    if not salt and args.salt_file:
        salt = spark.read.text(args.salt_file).first()["value"].strip()
    if not salt:
        raise SystemExit("Set REVIEWER_SALT or pass --salt-file (secret string, keep it out of git).")

    report = {"state": args.state}
    business_path = f"{args.out}/business/state={args.state}"
    reviews_path = f"{args.out}/reviews/state={args.state}"

    # ---- business: write first (raw lines counted during the write), then report from Parquet ----
    meta_raw, meta_obs = observe_raw(read_json_parallel(spark, args.meta, META_SCHEMA, 8), "meta_raw")
    (transform_business(meta_raw, args.state).repartition(1).write.mode("overwrite")
        .partitionBy("state").parquet(f"{args.out}/business"))
    m = meta_obs.get
    report["meta_lines"], report["meta_corrupt"] = int(m["lines"]), int(m["corrupt"] or 0)

    business = spark.read.option("basePath", f"{args.out}/business").parquet(business_path)  # this state only
    report["business_rows"] = business.count()
    report["business_duplicates_dropped"] = report["meta_lines"] - report["meta_corrupt"] - report["business_rows"]
    report["status_counts"] = {r["status"]: r["count"] for r in business.groupBy("status").count().collect()}
    report["restaurants"] = business.where("is_restaurant").count()
    report["restaurant_status_counts"] = {
        r["status"]: r["count"] for r in business.where("is_restaurant").groupBy("status").count().collect()}
    report["business_nulls"] = null_counts(business.drop("category"))

    # ---- reviews: one read of the raw file; nothing cached ----
    rev_raw, rev_obs = observe_raw(read_json_parallel(spark, args.reviews, REVIEW_SCHEMA, args.partitions),
                                   "review_raw")
    (transform_reviews(rev_raw, args.state, salt).repartition("state", "year").write.mode("overwrite")
        .option("maxRecordsPerFile", args.max_records_per_file)
        .partitionBy("state", "year").parquet(f"{args.out}/reviews"))
    r = rev_obs.get
    report["review_lines"], report["review_corrupt"] = int(r["lines"]), int(r["corrupt"] or 0)

    reviews = spark.read.option("basePath", f"{args.out}/reviews").parquet(reviews_path)  # columnar reads
    report["review_rows"] = reviews.count()
    report["review_duplicates_dropped"] = (report["review_lines"] - report["review_corrupt"]
                                           - report["review_rows"])
    report["review_nulls"] = null_counts(reviews.select("rating", "text", "resp_text", "review_ts"))
    report["reviews_by_year"] = {r["year"]: r["count"] for r in reviews.groupBy("year").count().collect()}
    report["orphan_reviews"] = reviews.select("gmap_id").join(business.select("gmap_id"), "gmap_id",
                                                              "left_anti").count()

    # ---- report ----
    text = json.dumps(report, indent=2, default=str, sort_keys=True)
    print(text)
    report_base = args.report_out or f"{args.out}/_reports"
    spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
        .text(f"{report_base}/parse_{args.state}")

    spark.stop()


if __name__ == "__main__":
    main()
