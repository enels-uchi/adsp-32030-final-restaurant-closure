"""
model_common.py: shared by every training script, so all models read the same rows, use the same feature lists and
are scored by the same ROC-AUC code. Shipped to Dataproc with --py-files.

Populations
- chicago: restaurants linked to inspections, scoring months from 2011 (a full year of inspection history). Used for
  the 2 x 2 comparison, so "reviews only" and "reviews + inspections" are trained and tested on the same rows.
- il: every Illinois restaurant in the model table (reviews only).
- all: every restaurant in every state of the model table (IL, IN, MI, OH, WI; reviews only). The production
  reviews-only model: about 4x the closing restaurants of IL alone. Also scored on the Chicago rows so it can be
  compared directly with the Chicago-only reviews model.
"""

import json

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F

REVIEW_FEATURES = [
    "avg_reviews_3m", "avg_reviews_6m", "avg_reviews_12m",            # rolling average monthly review count
    "rel_log_reviews_3m", "rel_log_reviews_6m", "rel_log_reviews_12m",  # volume vs same category, same month
    "volume_trend_6m",                                                 # last 6 months vs the 6 before
    "avg_rating_3m", "avg_rating_6m", "avg_rating_12m", "rating_change_6m", "rel_rating_6m",
    "share_low_6m", "resp_rate_6m", "resp_change_6m", "photo_rate_6m", "text_rate_6m",
    "log_reviews_to_date", "months_since_last_review", "age_months", "price_level",
]
INSPECTION_FEATURES = [
    "insp_12m", "fail_rate_12m", "fail_rate_rel_12m", "complaints_12m", "complaint_trend",
    "no_entry_12m", "months_since_last_insp", "ever_inspected", "risk_level",
]
CATEGORICAL = ["category_group"]
# non-negative, skewed counts: log1p for logistic regression (trees don't need it)
LOG_FOR_LR = {"avg_reviews_3m", "avg_reviews_6m", "avg_reviews_12m", "months_since_last_review", "age_months",
              "insp_12m", "complaints_12m", "no_entry_12m", "months_since_last_insp"}
LABELED = ("train", "valid", "test")
POPULATIONS = ["chicago", "il", "all"]
FEATURE_SETS = {"reviews": REVIEW_FEATURES, "reviews_insp": REVIEW_FEATURES + INSPECTION_FEATURES}


def model_name(kind: str, features: str, population: str) -> str:
    return f"{kind}_{features}_{population}"


def load_table(spark, gold: str, state: str, population: str) -> DataFrame:
    """All rows of the population (every split, incl. near_closure / score rows that get scored but never trained),
    with the validation year purged (see purge_valid)."""
    if population == "all":
        df = spark.read.parquet(f"{gold}/model_table")                       # every state partition
    else:
        df = spark.read.option("basePath", f"{gold}/model_table").parquet(f"{gold}/model_table/state={state}")
        if population == "chicago":
            df = df.where("insp_features_ok")
        elif population != "il":
            raise ValueError(population)
    return purge_valid(df)


def purge_valid(df: DataFrame) -> DataFrame:
    """Purging: a restaurant that is a positive in train (it closes 13-24 months after a training month) is also a
    positive in early validation months - the same closure. Keeping those rows lets validation reward models that
    memorise training restaurants. Their validation rows become split = 'valid_purged': still scored, never used for
    tuning, validation AUC or tier cut-offs. Test needs no purge (its closures all come after every training
    closure; checked in gold_model_table)."""
    train_pos = (df.where("split = 'train' AND label = 1").select("gmap_id").distinct()
                   .withColumn("_train_pos", F.lit(True)))
    return (df.join(F.broadcast(train_pos), "gmap_id", "left")
              .withColumn("split", F.when((F.col("split") == "valid") & F.col("_train_pos").isNotNull(),
                                          F.lit("valid_purged")).otherwise(F.col("split")))
              .drop("_train_pos"))


def numeric(df: DataFrame, cols) -> DataFrame:
    """Booleans and ints to double; nulls stay null (each model handles missing values its own way)."""
    for c in cols:
        df = df.withColumn(c, F.col(c).cast("double"))
    return df


def class_weight(train: DataFrame) -> float:
    """Weight for positives = negatives / positives in train, so both classes count equally."""
    r = train.agg(F.sum("label").alias("p"), F.count(F.lit(1)).alias("n")).first()
    return float((r["n"] - r["p"]) / max(r["p"], 1))


def with_prob(pred: DataFrame) -> DataFrame:
    return pred.withColumn("prob", vector_to_array("probability")[1])


def auc(pred: DataFrame) -> float:
    """ROC-AUC on rows with a label (the metric used for every model)."""
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="prob", metricName="areaUnderROC")
    return float(ev.evaluate(pred.where("label IS NOT NULL").withColumn("label", F.col("label").cast("double"))))


def save_results(spark, gold: str, name: str, pred: DataFrame, metrics: dict, report_out: str = None):
    """gold/models/<name>/predictions (every row of the population) + metrics.json; copy of metrics in validation."""
    base = f"{gold}/models/{name}"
    (pred.select("gmap_id", "month", "split", "label", "prob", "state")
         .write.mode("overwrite").parquet(f"{base}/predictions"))
    text = json.dumps(metrics, indent=2, default=str, sort_keys=True)
    spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite").text(f"{base}/metrics")
    if report_out:
        spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
            .text(f"{report_out}/models/{name}")
    print(text)


def split_counts(df: DataFrame) -> dict:
    return {f"{r['split']}|{r['label']}": r["count"]
            for r in df.where(F.col("split").isin(*LABELED)).groupBy("split", "label").count().collect()}


def class_balance(df: DataFrame) -> dict:
    """Per split: rows, positives, positive rate, restaurants, and restaurants with at least one positive row
    (= restaurants that close 13-24 months after some scoring month in that split). Unlabeled splits
    (near_closure, score) show rows and restaurants only."""
    rows = (df.groupBy("split")
              .agg(F.count(F.lit(1)).alias("rows"), F.sum("label").alias("positives"),
                   F.countDistinct("gmap_id").alias("restaurants"),
                   F.countDistinct(F.when(F.col("label") == 1, F.col("gmap_id"))).alias("closing_restaurants"))
              .collect())
    out = {}
    for r in rows:
        d = {"rows": r["rows"], "restaurants": r["restaurants"]}
        if r["split"] in LABELED:
            pos = int(r["positives"] or 0)
            d.update(positives=pos, negatives=r["rows"] - pos, positive_rate=pos / r["rows"] if r["rows"] else None,
                     closing_restaurants=r["closing_restaurants"])
        out[r["split"]] = d
    return out


def subgroup_metrics(pred: DataFrame, population: str) -> dict:
    """For models trained beyond Chicago: test ROC-AUC per state, and on the Chicago rows (the same rows as the
    chicago population, so it compares directly with the Chicago-only models); class balance per state."""
    if population == "chicago":
        return {}
    test = pred.where("split = 'test'")
    states = sorted(r["state"] for r in pred.select("state").distinct().collect())
    out = {"test_auc_by_state": {s: auc(test.where(F.col("state") == s)) for s in states},
           "test_auc_chicago_rows": auc(test.where("insp_features_ok"))}
    if len(states) > 1:
        out["class_balance_by_state"] = {s: class_balance(pred.where(F.col("state") == s)) for s in states}
    return out

