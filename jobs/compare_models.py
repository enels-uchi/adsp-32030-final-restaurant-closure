"""
compare_models.py: one table comparing every trained model (ROC-AUC on train / valid / test).

    spark-submit jobs/compare_models.py --gold <path/gold> [--report-out <path/validation>]

Reads gold/models/*/metrics, writes <report-out>/models/comparison (JSON) and prints the table. The test column is
the honest number; valid was used for tuning. The 2 x 2 comparison is on the chicago population.
"""

import argparse
import json

from pyspark.sql import SparkSession


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--report-out")
    a = p.parse_args()
    spark = SparkSession.builder.appName("compare_models").getOrCreate()
    rows = [json.loads(r.value) for r in spark.read.text(f"{a.gold}/models/*/metrics", wholetext=True).collect()]
    rows.sort(key=lambda m: (m["population"], m["features"], m["kind"]))
    table = [{k: m.get(k) for k in ["model", "kind", "features", "population", "n_features",
                                    "train_auc", "valid_auc", "test_auc"]} for m in rows]
    for t, m in zip(table, rows):                       # class balance per model population
        cb = m.get("class_balance", {})
        for sp in ("train", "valid", "test"):
            t[f"pos_rate_{sp}"] = cb.get(sp, {}).get("positive_rate")
            t[f"positives_{sp}"] = cb.get(sp, {}).get("positives")
    by = {(m["population"], m["kind"].replace("mllib_gbt", "gbt").replace("xgboost", "gbt"), m["features"]): m["test_auc"] for m in rows}
    summary = {"models": table}
    for kind in ("logistic_regression", "gbt"):          # gbt = MLlib GBT or XGBoost
        r, ri = by.get(("chicago", kind, "reviews")), by.get(("chicago", kind, "reviews_insp"))
        if r is not None and ri is not None:
            summary[f"chicago_{kind}_inspection_gain_test_auc"] = ri - r
    for m in rows:                                       # pooled reviews-only model vs Chicago-only, same Chicago rows
        if m["population"] == "all" and m["features"] == "reviews" and m.get("test_auc_chicago_rows") is not None:
            kind = m["kind"].replace("mllib_gbt", "gbt").replace("xgboost", "gbt")
            chi_only = by.get(("chicago", kind, "reviews"))
            summary[f"{kind}_reviews_all_states_on_chicago_test"] = m["test_auc_chicago_rows"]
            if chi_only is not None:
                summary[f"{kind}_reviews_pooling_gain_on_chicago_test"] = m["test_auc_chicago_rows"] - chi_only
            summary[f"{kind}_reviews_all_states_test_auc_by_state"] = m.get("test_auc_by_state")
    chi = [m for m in rows if m["population"] == "chicago"]
    if chi:
        summary["best_chicago_by_valid"] = max(chi, key=lambda m: m["valid_auc"])["model"]
    pct = lambda x: f"{100 * x:6.2f}%" if x is not None else "    n/a"
    print(f"{'model':28s} {'AUC train':>9s} {'valid':>7s} {'test':>7s}   {'pos% train':>10s} {'valid':>7s} {'test':>7s}")
    for t in table:
        print(f"{t['model']:28s} {t['train_auc']:9.4f} {t['valid_auc']:7.4f} {t['test_auc']:7.4f}   "
              f"{pct(t['pos_rate_train']):>10s} {pct(t['pos_rate_valid']):>7s} {pct(t['pos_rate_test']):>7s}")
    text = json.dumps(summary, indent=2, sort_keys=True)
    print(text)
    if a.report_out:
        spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
            .text(f"{a.report_out}/models/comparison")
    spark.stop()


if __name__ == "__main__":
    main()
