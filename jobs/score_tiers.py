"""
score_tiers.py: risk tiers from a trained model's predicted probability, the back-test, and
gold/restaurant_risk/model=<name>/state=<S>/ (all states for population 'all'; one row per restaurant-month: probability, tier, up to 3 reasons).

    spark-submit --py-files jobs/model_common.py jobs/score_tiers.py --gold <path/gold> --model <name> \
        [--method rank_month|rank|precision] [--cuts 0.20,0.60] [--target-precision 0.10] \
        [--report-out <path/validation>]

Tiers are derived from the probability; the target stays "closes 13-24 months later".
- rank_month (default): each restaurant-month is ranked against every restaurant scored in the SAME month (same
  model population): At risk = riskiest 20%, OK = next 40%, Successful = the remaining 40% (--cuts = cumulative
  shares). Why per month: review volume on the platform grows over the years and shifts the whole score
  distribution (the 5-state model's median score went from about 0.85 in 2016 to 0.99 in 2017), so a fixed
  probability cut-off would label most later restaurants "At risk". A within-month rank keeps the tiers comparable
  over time. The 20 / 40 / 40 shares come from the validation-year deciles (score_distribution.py): At risk = deciles
  with closures well above average (lift >= ~1.75), Successful = deciles at about half the average or less.
- rank: fixed probability cut-offs taken from the validation-year scores and applied to every row.
- precision: At risk cut-off = lowest probability at which at least --target-precision of validation rows above it
  closed; OK / Successful split at the --cuts second value as a share.
Back-test: on the TEST years, the share of each tier that actually closed 13-24 months later (and lift vs average).
Reasons: up to 3 plain-language warning signals per restaurant-month (rule-based on the features, ordered by
importance), so the dashboard and Claude can explain a tier without the model internals.
"""

import argparse
import json

from pyspark.sql import SparkSession, Window, functions as F

import model_common as mc

TIERS = ["At risk", "OK", "Successful"]
# (feature, SQL condition, plain-language reason) in order of importance for the explanation
SIGNALS = [
    ("rel_log_reviews_6m", "rel_log_reviews_6m < -0.5", "review volume well below similar restaurants"),
    ("volume_trend_6m", "volume_trend_6m < -0.4", "reviews falling over the last 6 months"),
    ("rating_change_6m", "rating_change_6m < -0.3", "rating dropping"),
    ("avg_rating_3m", "avg_rating_3m < 3.5", "low recent rating"),
    ("share_low_6m", "share_low_6m > 0.3", "many 1-2 star reviews"),
    ("resp_change_6m", "resp_change_6m < -0.2", "owner responding less"),
    ("months_since_last_review", "months_since_last_review >= 3", "no recent reviews"),
    ("fail_rate_rel_12m", "fail_rate_rel_12m > 0.15", "failing inspections more than the city average"),
    ("complaints_12m", "complaints_12m >= 2", "repeated complaint inspections"),
    ("no_entry_12m", "no_entry_12m >= 1", "inspector unable to get in"),
]


def cutoffs(valid, method, cuts, target_precision):
    q_risk, q_ok = cuts
    if method == "rank":
        hi, lo = valid.approxQuantile("prob", [1 - q_risk, 1 - q_ok], 0.0005)
        return hi, lo
    # precision: smallest threshold whose rows above have >= target precision
    rows = valid.select("prob", "label").orderBy(F.desc("prob")).collect()
    pos, hi = 0, None
    for i, r in enumerate(rows, 1):
        pos += r["label"]
        if i >= 20 and pos / i >= target_precision:
            hi = r["prob"]
    hi = hi if hi is not None else rows[max(int(len(rows) * q_risk) - 1, 0)]["prob"]
    lo = valid.approxQuantile("prob", [1 - q_ok], 0.0005)[0]
    return hi, min(lo, hi)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--model", required=True, help="e.g. gbt_reviews_insp_chicago")
    p.add_argument("--state", default="IL")
    p.add_argument("--method", choices=["rank_month", "rank", "precision"], default="rank_month")
    p.add_argument("--cuts", default="0.20,0.60", help="cumulative shares: At risk, At risk + OK")
    p.add_argument("--target-precision", type=float, default=0.10)
    p.add_argument("--report-out")
    a = p.parse_args()
    cuts = tuple(float(x) for x in a.cuts.split(","))
    spark = SparkSession.builder.appName(f"score_tiers_{a.model}").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    pred = spark.read.parquet(f"{a.gold}/models/{a.model}/predictions")
    metrics = json.loads(spark.read.text(f"{a.gold}/models/{a.model}/metrics", wholetext=True).first().value)
    if a.method == "rank_month":
        hi = lo = None                                          # no fixed probability cut-off
        pred = pred.withColumn("risk_pct", F.percent_rank().over(Window.partitionBy("month").orderBy(F.desc("prob"))))
        tier = (F.when(F.col("risk_pct") < cuts[0], TIERS[0]).when(F.col("risk_pct") < cuts[1], TIERS[1])
                 .otherwise(TIERS[2]))
    else:
        hi, lo = cutoffs(pred.where("split = 'valid'"), a.method, cuts, a.target_precision)
        pred = pred.withColumn("risk_pct", F.percent_rank().over(Window.partitionBy("month").orderBy(F.desc("prob"))))
        tier = F.when(F.col("prob") >= hi, TIERS[0]).when(F.col("prob") >= lo, TIERS[1]).otherwise(TIERS[2])

    population = metrics["population"]
    feats = (spark.read.parquet(f"{a.gold}/model_table") if population == "all"      # every state
             else spark.read.option("basePath", f"{a.gold}/model_table").parquet(f"{a.gold}/model_table/state={a.state}"))
    sig_cols = [s[0] for s in SIGNALS]
    have = [s for s in SIGNALS if s[0] in feats.columns]
    reasons = F.filter(F.array(*[F.when(F.expr(cond), F.lit(text)) for _, cond, text in have]), lambda x: x.isNotNull())
    risk = (pred.withColumn("tier", tier)
            .join(feats.select("gmap_id", "month", *[c for c in sig_cols if c in feats.columns]), ["gmap_id", "month"], "left")
            .withColumn("reasons", F.slice(reasons, 1, 3))
            .select("gmap_id", "month", "split", "label", "prob", "risk_pct", "tier", "reasons",
                    F.lit(a.model).alias("model"), F.lit(population).alias("population"), "state"))
    out = f"{a.gold}/restaurant_risk/model={a.model}"          # one folder per scored model
    risk.drop("model").write.mode("overwrite").partitionBy("state").parquet(out)

    risk = spark.read.parquet(out) if population == "all" else spark.read.parquet(f"{out}/state={a.state}")
    def table(split):
        t = risk.where(f"split = '{split}'")
        base = t.agg(F.avg("label")).first()[0] or 0.0
        rows = (t.groupBy("tier").agg(F.count(F.lit(1)).alias("rows"), F.avg("label").alias("closed_rate"))
                .collect())
        pos = t.agg(F.sum("label")).first()[0] or 0
        caught = {r["tier"]: r["p"] for r in t.groupBy("tier").agg(F.sum("label").alias("p")).collect()}
        n = sum(r["rows"] for r in rows)
        return {"overall_closed_rate": base,
                "tiers": {r["tier"]: {"rows": r["rows"], "share_of_rows": r["rows"] / n if n else None,
                                      "closed_rate": r["closed_rate"],
                                      "lift": (r["closed_rate"] / base) if base else None,
                                      "share_of_closures": (caught.get(r["tier"]) or 0) / pos if pos else None}
                          for r in rows}}
    report = {"model": a.model, "population": population, "method": a.method, "cuts": cuts,
              "cutoff_at_risk": hi, "cutoff_ok": lo, "test_auc": metrics["test_auc"],
              "validation": table("valid"), "backtest_test": table("test"),
              "rows_by_tier_all": {r["tier"]: r["count"] for r in risk.groupBy("tier").count().collect()}}
    text = json.dumps(report, indent=2, default=str, sort_keys=True)
    print(text)
    if a.report_out:
        spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
            .text(f"{a.report_out}/tiers/{a.model}")
    spark.stop()


if __name__ == "__main__":
    main()
