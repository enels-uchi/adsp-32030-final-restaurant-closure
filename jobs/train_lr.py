"""
train_lr.py: logistic regression (Spark MLlib) on the staged model table.

    spark-submit --py-files jobs/model_common.py jobs/train_lr.py --gold <path/gold> \
        --features reviews|reviews_insp --population chicago|il|all [--report-out <path/validation>] \
        [--reg-grid 0,0.001,0.01,0.1]

- Preparation: missing-value flags, median imputation (fit on train), log1p for skewed counts, standard scaling,
  one-hot category group.
- Class imbalance: positives weighted by negatives / positives in train.
- Tuning: regularization strength chosen by validation ROC-AUC; the test set is scored once with the chosen model.
- Writes gold/models/lr_<features>_<population>/ (model, predictions for every row, metrics incl. coefficients).
"""

import argparse

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

import model_common as mc


def prepare(df, feats):
    df = mc.numeric(df, feats)
    for c in feats:
        df = df.withColumn(f"{c}__missing", F.col(c).isNull().cast("double"))
        if c in mc.LOG_FOR_LR:
            df = df.withColumn(c, F.when(F.col(c) >= 0, F.log1p(c)))
    return df


def pipeline(feats, reg, weight_col="w"):
    imp = Imputer(inputCols=feats, outputCols=[f"{c}__imp" for c in feats], strategy="median")
    flags = [f"{c}__missing" for c in feats]
    num = VectorAssembler(inputCols=[f"{c}__imp" for c in feats] + flags, outputCol="num_vec")
    scale = StandardScaler(inputCol="num_vec", outputCol="num_scaled", withMean=True, withStd=True)
    idx = StringIndexer(inputCol="category_group", outputCol="cat_idx", handleInvalid="keep", stringOrderType="alphabetAsc")
    ohe = OneHotEncoder(inputCols=["cat_idx"], outputCols=["cat_vec"], handleInvalid="keep")
    feat = VectorAssembler(inputCols=["num_scaled", "cat_vec"], outputCol="features")
    lr = LogisticRegression(featuresCol="features", labelCol="label_d", weightCol=weight_col, regParam=reg,
                            elasticNetParam=0.0, maxIter=200, standardization=False)
    return Pipeline(stages=[imp, num, scale, idx, ohe, feat, lr])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--state", default="IL")
    p.add_argument("--features", choices=sorted(mc.FEATURE_SETS), required=True)
    p.add_argument("--population", choices=mc.POPULATIONS, required=True)
    p.add_argument("--reg-grid", default="0,0.001,0.01,0.1")
    p.add_argument("--report-out")
    p.add_argument("--partitions", type=int, default=32)
    a = p.parse_args()
    name = mc.model_name("lr", a.features, a.population)
    spark = (SparkSession.builder.appName(f"train_{name}").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.partitions).getOrCreate())
    feats = mc.FEATURE_SETS[a.features]
    df = prepare(mc.load_table(spark, a.gold, a.state, a.population), feats)
    df = df.withColumn("label_d", F.coalesce(F.col("label"), F.lit(0)).cast("double")).localCheckpoint()
    train, valid = df.where("split = 'train'"), df.where("split = 'valid'")
    pw = mc.class_weight(train)
    train = train.withColumn("w", F.when(F.col("label") == 1, F.lit(pw)).otherwise(F.lit(1.0)))

    grid = []
    for reg in [float(x) for x in a.reg_grid.split(",")]:
        model = pipeline(feats, reg).fit(train)
        grid.append({"reg": reg, "valid_auc": mc.auc(mc.with_prob(model.transform(valid))), "model": model})
        print(f"regParam={reg}: valid ROC-AUC {grid[-1]['valid_auc']:.4f}")
    best = max(grid, key=lambda g: (g["valid_auc"], -g["reg"]))
    pred = mc.with_prob(best["model"].transform(df))
    lr_model = best["model"].stages[-1]
    names = [f"{c}" for c in feats] + [f"{c}__missing" for c in feats]
    cats = best["model"].stages[3].labels
    coefs = dict(zip(names + [f"category={c}" for c in cats], [float(x) for x in lr_model.coefficients]))
    metrics = {
        "model": name, "kind": "logistic_regression", "features": a.features, "population": a.population,
        "n_features": len(feats), "feature_list": feats, "positive_weight": pw,
        "rows": mc.split_counts(df), "class_balance": mc.class_balance(df), "tuning": [{"reg": g["reg"], "valid_auc": g["valid_auc"]} for g in grid],
        "chosen": {"reg": best["reg"]},
        "train_auc": mc.auc(pred.where("split = 'train'")),
        "valid_auc": best["valid_auc"],
        "test_auc": mc.auc(pred.where("split = 'test'")),
        "top_coefficients": dict(sorted(coefs.items(), key=lambda kv: -abs(kv[1]))[:20]),
    }
    metrics.update(mc.subgroup_metrics(pred, a.population))
    best["model"].write().overwrite().save(f"{a.gold}/models/{name}/model")
    mc.save_results(spark, a.gold, name, pred, metrics, a.report_out)
    spark.stop()


if __name__ == "__main__":
    main()
