"""
train_gbt.py: gradient-boosted trees on the staged model table. Default engine = Spark MLlib GBTClassifier (built
into Spark, as in the course kit); optional engine = xgboost.spark (needs the xgboost package on the cluster).

    spark-submit --py-files jobs/model_common.py jobs/train_gbt.py --gold <path/gold> \
        --features reviews|reviews_insp --population chicago|il|all [--report-out <path/validation>] \
        [--engine mllib_gbt|xgboost] [--grid full|quick]

- Missing values: MLlib trees need numbers, so missing = -999 (sorts below every real value, so a split can send
  missing rows their own way); XGBoost keeps NaN. Category group one-hot; no scaling.
- Class imbalance: --class-weight balanced (positives weighted by negatives / positives in train) or none.
- MLlib: the number of trees is tuned like any other setting, by validation ROC-AUC (grid depth {3,5} x trees
  {50,150}, step 0.1, row subsampling 0.8, sqrt feature subsets). Spark's own early stopping (--early-stopping)
  watches validation LOG LOSS, which the class weights and the higher closure rate in the validation year push up
  after a few trees even while ranking still improves (in practice it stopped after 1-4 trees), so it is off.
- XGBoost: early stopping on validation AUC (30 rounds); grid depth x learning rate x min child weight (3 x 2 x 2).
- Best combination by validation ROC-AUC. The test set is scored once.
- Writes gold/models/gbt_<features>_<population>/ (xgb_... for the XGBoost engine): model, predictions for every
  row, metrics incl. feature importance and trees used.
"""

import argparse
import itertools

from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

import model_common as mc

GRID = {"max_depth": [3, 5, 7], "learning_rate": [0.05, 0.1], "min_child_weight": [1, 5]}
GBT_GRID = {"maxDepth": [3, 5], "maxIter": [50, 150]}
GBT_MAX_TREES = 200
QUICK = {"xgboost": {"max_depth": [3], "learning_rate": [0.1], "min_child_weight": [1]},
         "mllib_gbt": {"maxDepth": [3], "maxIter": [50]}}


def base_stages(feats):
    idx = StringIndexer(inputCol="category_group", outputCol="cat_idx", handleInvalid="keep", stringOrderType="alphabetAsc")
    ohe = OneHotEncoder(inputCols=["cat_idx"], outputCols=["cat_vec"], handleInvalid="keep")
    vec = VectorAssembler(inputCols=feats + ["cat_vec"], outputCol="features", handleInvalid="keep")   # NaN kept
    return [idx, ohe, vec]


def fit_xgboost(train_valid, feats, params, workers, seed):
    from xgboost.spark import SparkXGBClassifier
    clf = SparkXGBClassifier(features_col="features", label_col="label_d", weight_col="w",
                             validation_indicator_col="is_valid", eval_metric="auc", early_stopping_rounds=30,
                             n_estimators=600, subsample=0.8, colsample_bytree=0.8, missing=float("nan"),
                             num_workers=workers, random_state=seed, **params)
    return Pipeline(stages=base_stages(feats) + [clf]).fit(train_valid)


def fit_gbt(train_valid, feats, params, seed, early_stopping=False, tol=1e-4):
    """Default: fit on train rows only, with params['maxIter'] trees. With early_stopping, is_valid rows decide when
    to stop (Spark: first tree whose validation log-loss improvement is below tol x loss)."""
    from pyspark.ml.classification import GBTClassifier
    extra = dict(validationIndicatorCol="is_valid", validationTol=tol) if early_stopping else {}
    data = train_valid if early_stopping else train_valid.where("NOT is_valid")
    clf = GBTClassifier(featuresCol="features", labelCol="label_d", weightCol="w", stepSize=0.1, subsamplingRate=0.8,
                        featureSubsetStrategy="sqrt", seed=seed, **extra, **params)
    return Pipeline(stages=base_stages(feats) + [clf]).fit(data)


def importances(model, feats, engine):
    cats = model.stages[0].labels
    names = feats + [f"category={c}" for c in cats]
    if engine == "xgboost":
        booster = model.stages[-1].get_booster()
        gain = booster.get_score(importance_type="gain")              # keys f0, f1, ...
        imp = {names[int(k[1:])]: float(v) for k, v in gain.items() if int(k[1:]) < len(names)}
    else:
        imp = {n: float(v) for n, v in zip(names, model.stages[-1].featureImportances.toArray())}
    tot = sum(imp.values()) or 1.0
    return dict(sorted(((k, v / tot) for k, v in imp.items()), key=lambda kv: -kv[1])[:20])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--state", default="IL")
    p.add_argument("--features", choices=sorted(mc.FEATURE_SETS), required=True)
    p.add_argument("--population", choices=mc.POPULATIONS, required=True)
    p.add_argument("--engine", choices=["mllib_gbt", "xgboost"], default="mllib_gbt")
    p.add_argument("--max-trees", type=int, default=GBT_MAX_TREES, help="MLlib: cap on trees in any combination")
    p.add_argument("--class-weight", choices=["balanced", "none"], default="balanced")
    p.add_argument("--early-stopping", action="store_true", help="MLlib: Spark's validation-loss early stopping")
    p.add_argument("--validation-tol", type=float, default=1e-4, help="MLlib early stopping tolerance (relative)")
    p.add_argument("--num-workers", type=int, default=2)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--grid", choices=["full", "quick"], default="full", help="quick = one combination (tests)")
    p.add_argument("--report-out")
    p.add_argument("--partitions", type=int, default=32)
    a = p.parse_args()
    engine = a.engine
    if engine == "xgboost":
        try:
            import xgboost.spark  # noqa: F401
        except ImportError:
            print("xgboost not installed on the cluster -> falling back to Spark MLlib GBTClassifier")
            engine = "mllib_gbt"
    name = mc.model_name("xgb" if engine == "xgboost" else "gbt", a.features, a.population)
    spark = (SparkSession.builder.appName(f"train_{name}").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.partitions).getOrCreate())
    feats = mc.FEATURE_SETS[a.features]
    df = mc.numeric(mc.load_table(spark, a.gold, a.state, a.population), feats)
    if engine == "mllib_gbt":                     # MLlib trees reject NaN; a sentinel value becomes its own branch
        df = df.fillna(-999.0, subset=feats)
    df = df.withColumn("label_d", F.coalesce(F.col("label"), F.lit(0)).cast("double")).localCheckpoint()
    pw = mc.class_weight(df.where("split = 'train'"))
    if a.class_weight == "none":
        pw = 1.0
    df = df.withColumn("w", F.when(F.col("label") == 1, F.lit(pw)).otherwise(F.lit(1.0)))
    valid = df.where("split = 'valid'")
    train_valid = df.where("split IN ('train', 'valid')").withColumn("is_valid", F.col("split") == "valid")

    g = QUICK[engine] if a.grid == "quick" else (GRID if engine == "xgboost" else GBT_GRID)
    grid, combos = [], [dict(zip(g, v)) for v in itertools.product(*g.values())]
    if engine == "mllib_gbt":
        for c in combos:
            c["maxIter"] = a.max_trees if a.early_stopping else min(c["maxIter"], a.max_trees)
        combos = [dict(t) for t in dict.fromkeys(tuple(sorted(c.items())) for c in combos)]   # drop duplicates
    for params in combos:
        model = (fit_xgboost(train_valid, feats, params, a.num_workers, a.seed) if engine == "xgboost"
                 else fit_gbt(train_valid, feats, params, a.seed, a.early_stopping, a.validation_tol))
        v = mc.auc(mc.with_prob(model.transform(valid)))
        extra = {}
        if engine == "xgboost":
            extra["best_iteration"] = int(model.stages[-1].get_booster().best_iteration)
        else:
            extra["trees_used"] = int(model.stages[-1].getNumTrees)
        grid.append({"params": params, "valid_auc": v, "model": model, **extra})
        print(f"params={params} {extra}: valid ROC-AUC {v:.4f}")
    best = max(grid, key=lambda g: g["valid_auc"])
    pred = mc.with_prob(best["model"].transform(df))
    metrics = {
        "model": name, "kind": engine, "features": a.features, "population": a.population, "n_features": len(feats),
        "feature_list": feats, "positive_weight": pw, "class_weight": a.class_weight, "early_stopping": a.early_stopping if engine == "mllib_gbt" else True, "rows": mc.split_counts(df), "class_balance": mc.class_balance(df),
        "tuning": [{k: v for k, v in g.items() if k != "model"} for g in grid],
        "chosen": {**best["params"], **{k: best[k] for k in ("best_iteration", "trees_used") if k in best}},
        "train_auc": mc.auc(pred.where("split = 'train'")),
        "valid_auc": best["valid_auc"],
        "test_auc": mc.auc(pred.where("split = 'test'")),
        "feature_importance": importances(best["model"], feats, engine),
    }
    metrics.update(mc.subgroup_metrics(pred, a.population))
    best["model"].write().overwrite().save(f"{a.gold}/models/{name}/model")
    mc.save_results(spark, a.gold, name, pred.drop("is_valid"), metrics, a.report_out)
    spark.stop()


if __name__ == "__main__":
    main()
