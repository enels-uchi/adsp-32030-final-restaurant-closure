"""
score_distribution.py: how predicted risk is distributed and how the actual closure rate rises with it, to choose
tier cut-offs from evidence (and for the deck).

    spark-submit jobs/score_distribution.py --gold <path/gold> --model <name> [--model <name> ...] \
        [--report-out <path/validation>]

For each model and each labeled split (valid, test):
- bands: top 1% / 2% / 5%, then deciles of the score (cut points from that split), with rows, closures, closure rate,
  lift (rate / split average) and cumulative share of all closures captured;
- histogram: 20 equal-width probability bins, counts for restaurants that close (label 1) and that don't (label 0).
Probabilities come from class-weighted models, so their level is inflated; the ranking and the closure rate per
band are what matter.
"""

import argparse
import json

from pyspark.sql import SparkSession, functions as F

TOP = [0.01, 0.02, 0.05]
DECILES = [i / 10 for i in range(1, 10)]


def bands(df):
    """Closure rate in the top 1/2/5% and in each score decile (decile 1 = highest scores)."""
    n, pos = df.count(), df.agg(F.sum("label")).first()[0] or 0
    base = pos / n if n else 0.0
    qs = df.approxQuantile("prob", [1 - q for q in TOP] + [1 - d for d in DECILES], 0.0005)
    top_cuts, dec_cuts = qs[:len(TOP)], qs[len(TOP):]
    out = {"rows": n, "closures": pos, "closure_rate": base, "top": {}, "deciles": []}
    for q, c in zip(TOP, top_cuts):
        r = df.where(F.col("prob") >= c).agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("p")).first()
        out["top"][f"top_{int(q * 100)}pct"] = {"min_prob": c, "rows": r["n"], "closures": r["p"],
                                                 "closure_rate": r["p"] / r["n"] if r["n"] else None,
                                                 "lift": (r["p"] / r["n"]) / base if r["n"] and base else None,
                                                 "share_of_closures": r["p"] / pos if pos else None}
    edges = [float("inf")] + dec_cuts + [float("-inf")]
    cum = 0
    for i in range(10):
        hi, lo = edges[i], edges[i + 1]
        r = (df.where((F.col("prob") < hi) & (F.col("prob") >= lo))
               .agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("p"),
                    F.min("prob").alias("lo"), F.max("prob").alias("hi")).first())
        cum += r["p"] or 0
        out["deciles"].append({"decile": i + 1, "prob_range": [r["lo"], r["hi"]], "rows": r["n"], "closures": r["p"],
                               "closure_rate": (r["p"] or 0) / r["n"] if r["n"] else None,
                               "lift": ((r["p"] or 0) / r["n"]) / base if r["n"] and base else None,
                               "cum_share_of_closures": cum / pos if pos else None})
    return out


def histogram(df, bins=20):
    h = (df.withColumn("bin", F.least(F.floor(F.col("prob") * bins), F.lit(bins - 1)).cast("int"))
           .groupBy("bin").agg(F.sum(F.when(F.col("label") == 1, 1).otherwise(0)).alias("closes"),
                               F.sum(F.when(F.col("label") == 0, 1).otherwise(0)).alias("stays_open"))
           .orderBy("bin").collect())
    return [{"prob_bin": [r["bin"] / bins, (r["bin"] + 1) / bins], "closes": r["closes"],
             "stays_open": r["stays_open"]} for r in h]


def print_table(name, split, b):
    print(f"\n{name} | {split} | rows {b['rows']:,} | closures {b['closures']:,} | rate {100 * b['closure_rate']:.2f}%")
    for k, v in b["top"].items():
        print(f"  {k:9s} prob >= {v['min_prob']:.3f}  rate {100 * v['closure_rate']:6.2f}%  lift {v['lift']:.2f}  "
              f"captures {100 * v['share_of_closures']:5.1f}% of closures")
    print("  decile  prob range        rows   rate     lift  cum. share of closures")
    for d in b["deciles"]:
        print(f"  {d['decile']:>6d}  {d['prob_range'][0]:.3f}-{d['prob_range'][1]:.3f}  {d['rows']:>7,d}  "
              f"{100 * d['closure_rate']:6.2f}%  {d['lift']:5.2f}  {100 * d['cum_share_of_closures']:5.1f}%")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--model", action="append", required=True)
    p.add_argument("--report-out")
    a = p.parse_args()
    spark = SparkSession.builder.appName("score_distribution").getOrCreate()
    for name in a.model:
        pred = (spark.read.parquet(f"{a.gold}/models/{name}/predictions")
                     .where("label IS NOT NULL").select("split", "label", "prob").cache())
        res = {"model": name}
        for split in ("valid", "test"):
            df = pred.where(F.col("split") == split)
            res[split] = {"bands": bands(df), "histogram": histogram(df)}
            print_table(name, split, res[split]["bands"])
        text = json.dumps(res, indent=2, default=str)
        if a.report_out:
            spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
                .text(f"{a.report_out}/score_distribution/{name}")
        pred.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
