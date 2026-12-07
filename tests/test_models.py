"""End-to-end test of the model scripts on a synthetic model table with a planted signal:
train_lr / train_gbt (both feature sets) -> compare_models -> score_tiers.

    pytest -q tests/test_models.py
"""
import datetime as dt
import json
import math
import os
import random
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession

HERE = os.path.dirname(__file__)
# Default engine = MLlib GBT. TEST_TREE_ENGINE=xgboost needs the xgboost package and a real network interface.
ENGINE = os.environ.get("TEST_TREE_ENGINE", "mllib_gbt")
TREE = "xgb" if ENGINE == "xgboost" else "gbt"
JOBS = os.path.join(HERE, "..", "jobs")
sys.path.insert(0, JOBS)
import model_common as mc  # noqa: E402


@pytest.fixture(scope="module")
def gold(tmp_path_factory):
    """Closure risk rises with low peer-relative volume (reviews) and a high relative fail rate (inspections)."""
    rnd = random.Random(11)
    rows = []
    for i in range(700):
        st = "IL" if i < 500 else "WI"                       # WI = reviews only (no inspections), like the real data
        cat = rnd.choice(["Pizza restaurant", "Bar", "Restaurant"])
        base_v, base_f = rnd.gauss(0, 1), rnd.gauss(0, 1)
        for y in range(2011, 2020):
            for m in (1, 4, 7, 10):
                t = dt.date(y, m, 1)
                v = base_v + rnd.gauss(0, 0.3)
                f = base_f + rnd.gauss(0, 0.3)
                p = 1 / (1 + math.exp(-(-3.0 - 1.2 * v + 1.0 * f)))
                split = ("train" if y <= 2015 else "valid" if y == 2016 else "test" if y <= 2017 else "score")
                label = (1 if rnd.random() < p else 0) if split != "score" else None
                r = {c: rnd.random() for c in mc.REVIEW_FEATURES + mc.INSPECTION_FEATURES}
                r.update(rel_log_reviews_6m=v, rel_log_reviews_3m=v + rnd.gauss(0, 0.2), fail_rate_rel_12m=f * 0.1,
                         ever_inspected=True, risk_level=1, price_level=None if rnd.random() < 0.2 else 2,
                         avg_rating_3m=None if rnd.random() < 0.1 else 4.0)
                r.update(gmap_id=f"g{i}", month=t, split=split, label=label, category_group=cat,
                         insp_features_ok=st == "IL", chicago_linked=st == "IL", state=st)
                rows.append(r)
    spark = (SparkSession.builder.master("local[2]").appName("mk").config("spark.ui.enabled", "false").getOrCreate())
    d = tmp_path_factory.mktemp("models")
    import pandas as pd
    pdf = pd.DataFrame(rows)
    pdf["ever_inspected"] = pdf["ever_inspected"].astype(bool)
    spark.createDataFrame(pdf).write.partitionBy("state").parquet(str(d / "gold" / "model_table"))
    spark.stop()
    return d


def run(script, *args):
    res = subprocess.run([sys.executable, os.path.join(JOBS, script), *args], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-4000:]
    return res.stdout


def report(out):
    """The JSON report is the last block printed that starts with '{' on its own line."""
    return json.loads(out[out.rindex("{\n"):] if out.startswith("{\n") or "\n{\n" not in out
                      else out[out.rindex("\n{\n") + 1:])


def test_pipeline(gold):
    g, val = str(gold / "gold"), str(gold / "validation")
    aucs = {}
    for feats in ("reviews", "reviews_insp"):
        out = run("train_lr.py", "--gold", g, "--features", feats, "--population", "chicago", "--reg-grid", "0,0.01",
                  "--report-out", val, "--partitions", "4")
        m = report(out)
        aucs[("lr", feats)] = m["test_auc"]
        assert m["chosen"]["reg"] in (0.0, 0.01) and len(m["tuning"]) == 2
        cb = m["class_balance"]
        assert set(cb) >= {"train", "valid", "valid_purged", "test", "score"} and "positive_rate" not in cb["score"]
        assert "positive_rate" not in cb["valid_purged"]                  # purged rows never count as validation
        assert cb["train"]["positives"] + cb["train"]["negatives"] == cb["train"]["rows"]
        assert 0 < cb["train"]["positive_rate"] < 1 and cb["train"]["closing_restaurants"] <= cb["train"]["restaurants"]
        out = run("train_gbt.py", "--gold", g, "--features", feats, "--population", "chicago", "--grid", "quick",
                  "--engine", ENGINE, "--num-workers", "1", "--report-out", val, "--partitions", "4")
        m = report(out)
        aucs[("trees", feats)] = m["test_auc"]
        assert m["kind"] == ENGINE and m["feature_importance"]
        assert ("best_iteration" if ENGINE == "xgboost" else "trees_used") in m["chosen"]
    for k, v in aucs.items():
        assert v > 0.70, (k, v)                                         # planted signal is found
    for kind in ("lr", "trees"):
        assert aucs[(kind, "reviews_insp")] > aucs[(kind, "reviews")]   # inspection signal adds information
    out = run("compare_models.py", "--gold", g, "--report-out", val)
    comp = report(out)
    assert len(comp["models"]) == 4 and comp["chicago_gbt_inspection_gain_test_auc"] > 0
    assert all(0 < t["pos_rate_train"] < 1 and t["positives_test"] > 0 for t in comp["models"])
    out = run("score_tiers.py", "--gold", g, "--model", f"{TREE}_reviews_insp_chicago", "--report-out", val)
    tiers = report(out)
    bt = tiers["backtest_test"]["tiers"]
    assert set(bt) == {"At risk", "OK", "Successful"}
    assert bt["At risk"]["closed_rate"] > bt["OK"]["closed_rate"] > bt["Successful"]["closed_rate"]
    assert tiers["method"] == "rank_month" and tiers["cutoff_at_risk"] is None
    shares = {k: v["share_of_rows"] for k, v in bt.items()}                  # 20 / 40 / 40 within each month
    assert abs(shares["At risk"] - 0.2) < 0.02 and abs(shares["OK"] - 0.4) < 0.02
    assert abs(sum(v["share_of_closures"] for v in bt.values()) - 1) < 1e-9
    out = run("score_tiers.py", "--gold", g, "--model", f"{TREE}_reviews_insp_chicago", "--method", "rank",
              "--cuts", "0.10,0.40")
    assert report(out)["cutoff_at_risk"] >= report(out)["cutoff_ok"]
    assert os.path.isdir(os.path.join(g, "restaurant_risk", f"model={TREE}_reviews_insp_chicago", "state=IL"))


def test_gbt_options(gold):
    """Default engine MLlib GBT: tree cap respected, unweighted option, and Spark's early stopping as an option."""
    g = str(gold / "gold")
    m = report(run("train_gbt.py", "--gold", g, "--features", "reviews", "--population", "chicago",
                   "--grid", "quick", "--max-trees", "15", "--class-weight", "none", "--partitions", "4"))
    assert m["kind"] == "mllib_gbt" and m["model"] == "gbt_reviews_chicago" and m["test_auc"] > 0.65
    assert m["chosen"]["trees_used"] == 15 and m["positive_weight"] == 1.0 and m["class_weight"] == "none"
    m = report(run("train_gbt.py", "--gold", g, "--features", "reviews", "--population", "chicago",
                   "--grid", "quick", "--max-trees", "15", "--early-stopping", "--partitions", "4"))
    assert m["early_stopping"] and 1 <= m["chosen"]["trees_used"] <= 15


def test_all_states(gold):
    """Reviews-only model pooled over every state: per-state test AUC, AUC on the Chicago rows, tiers for each state,
    and the pooled-vs-Chicago comparison in compare_models."""
    g, val = str(gold / "gold"), str(gold / "validation")
    m = report(run("train_lr.py", "--gold", g, "--features", "reviews", "--population", "all", "--reg-grid", "0.01",
                   "--report-out", val, "--partitions", "4"))
    assert m["model"] == "lr_reviews_all" and set(m["test_auc_by_state"]) == {"IL", "WI"}
    assert m["test_auc_chicago_rows"] > 0.70 and set(m["class_balance_by_state"]) == {"IL", "WI"}
    assert m["class_balance"]["train"]["rows"] == sum(v["train"]["rows"] for v in m["class_balance_by_state"].values())
    tiers = report(run("score_tiers.py", "--gold", g, "--model", "lr_reviews_all", "--report-out", val))
    assert tiers["population"] == "all"
    rr = SparkSession.builder.master("local[1]").appName("rr").config("spark.ui.enabled", "false").getOrCreate()
    risk = rr.read.parquet(os.path.join(g, "restaurant_risk", "model=lr_reviews_all"))
    by_month = risk.groupBy("month").agg((__import__("pyspark.sql.functions", fromlist=["avg"]).avg(
        (risk.tier == "At risk").cast("double"))).alias("s")).collect()
    assert all(abs(r["s"] - 0.2) < 0.02 for r in by_month)                    # every month: 20% At risk
    rr.stop()
    for st in ("IL", "WI"):
        assert os.path.isdir(os.path.join(g, "restaurant_risk", "model=lr_reviews_all", f"state={st}"))
    comp = report(run("compare_models.py", "--gold", g, "--report-out", val))
    assert "logistic_regression_reviews_all_states_on_chicago_test" in comp
    if "lr_reviews_chicago" in [t["model"] for t in comp["models"]]:          # trained in test_pipeline
        assert "logistic_regression_reviews_pooling_gain_on_chicago_test" in comp


def test_purge_valid():
    """Validation rows of restaurants that are positives in train become valid_purged; others and test stay."""
    spark = SparkSession.builder.master("local[1]").appName("purge").config("spark.ui.enabled", "false").getOrCreate()
    rows = [("a", "train", 1), ("a", "valid", 1), ("a", "test", 0),      # a: train positive -> its valid row purged
            ("b", "train", 0), ("b", "valid", 1), ("b", "test", 1),      # b: positive only later -> kept
            ("c", "valid", 0)]
    out = {(r.gmap_id, r.split) for r in mc.purge_valid(spark.createDataFrame(rows, "gmap_id string, split string, label int")).collect()}
    assert out == {("a", "train"), ("a", "valid_purged"), ("a", "test"), ("b", "train"), ("b", "valid"), ("b", "test"),
                   ("c", "valid")}

