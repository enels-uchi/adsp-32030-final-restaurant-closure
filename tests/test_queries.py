"""Tests for queries/: Q1 Spark SQL matches the DataFrame features in jobs/gold_model_table.py; the DuckDB queries
run on small synthetic tables and give the expected numbers; the MongoDB scripts are valid JavaScript.

    pytest -q tests/test_queries.py
"""
import datetime as dt
import os
import shutil
import subprocess
import sys

import duckdb
import pandas as pd
import pytest
from pyspark.sql import SparkSession

HERE = os.path.dirname(__file__)
Q = os.path.join(HERE, "..", "queries")
sys.path.insert(0, os.path.join(HERE, "..", "jobs"))
sys.path.insert(0, Q)
import gold_model_table as mt  # noqa: E402
import run_duckdb  # noqa: E402
import run_q1_spark  # noqa: E402
from test_gold_model_table import SPECS, months  # noqa: E402

D = dt.date


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test_queries").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", 4).config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def gold(spark):
    bm, rs = [], []
    for g, (a, b, closed, period, silent, min10, k) in SPECS.items():
        for i, m in enumerate(months(a, b)):
            n = k + (i % 3)                                                   # varying volume
            rating = 5 if (g != "X" or m < D(2015, 1, 1)) else 2
            bm.append((g, m, n, n, n * rating, n if rating <= 2 else 0, i % 2, n, 0, a, "IL"))
        rs.append((g, "IL", closed, period, "Pizza restaurant", 2, b, silent, min10))
    bm = spark.createDataFrame(bm, "gmap_id string, month date, n_reviews long, n_rated long, sum_rating long, "
                                   "n_low long, n_resp long, n_text long, n_photo long, first_review_month date, state string")
    rs = spark.createDataFrame(rs, "gmap_id string, state string, closed int, closure_period string, primary_category string, "
                                   "price_level int, last_review_month date, silent_12m boolean, meets_min_10 boolean")
    return bm, rs


def test_q1_sql_matches_dataframe_features(spark, gold):
    bm, rs = gold
    im = spark.createDataFrame([], "gmap_id string, month date, " + ", ".join(
        f"{c} double" for c in mt.INSPECTION_COLS))
    links = spark.createDataFrame([], "gmap_id string, estab_key string, credible boolean")
    ref = mt.build(bm, rs, im, links)
    out = run_q1_spark.q1(spark, bm, rs)
    res = run_q1_spark.compare(out, ref)
    assert res["rows_q1"] == res["rows_model_table"] > 0
    assert res["rows_only_in_q1"] == 0 and res["rows_only_in_model_table"] == 0
    assert all(v is None or v < 1e-9 for v in res["max_abs_diff"].values()), res["max_abs_diff"]
    a = {(r.gmap_id, str(r.month)): r for r in out.collect()}
    b = {(r.gmap_id, str(r.month)): r for r in ref.collect()}
    for c in ["reviews_12m", "avg_rating_12m", "rating_change_6m", "resp_change_6m", "months_since_last_review",
              "age_months", "rel_log_reviews_3m", "rel_log_reviews_12m", "rel_rating_6m", "category_group"]:
        for k in b:
            x, y = getattr(a[k], c), getattr(b[k], c)
            assert x == pytest.approx(y) if isinstance(y, float) else x == y, (c, k, x, y)


def _write(df, folder):
    os.makedirs(folder, exist_ok=True)
    df.to_parquet(os.path.join(folder, "part-0.parquet"), index=False)


@pytest.fixture(scope="module")
def caches(tmp_path_factory):
    root = tmp_path_factory.mktemp("q")
    cache, serving = root / "cache", root / "serving"
    T = pd.Timestamp
    cv = pd.DataFrame([
        # gmap_id, closed, last_rev, final_oob_date, snapshot, meets_min_10, city_status
        ("a", 1, T("2019-06-01"), T("2019-09-04"), T("2021-09-01"), True, "city closure in window"),     # lag 3
        ("b", 1, T("2018-01-01"), T("2018-08-15"), T("2021-09-01"), True, "city closure in window"),     # lag 7
        ("c", 1, T("2018-01-01"), None, T("2021-09-01"), True, "no city closure"),
        ("d", 1, T("2017-05-01"), T("2016-06-01"), T("2021-09-01"), True, "city closure before window"),
        ("e", 0, T("2021-04-01"), T("2020-01-10"), T("2021-09-01"), True, "city closure before snapshot"),
        ("f", 0, T("2021-04-01"), None, T("2021-09-01"), True, "no city closure"),
        ("g", 1, T("2018-01-01"), T("2018-02-01"), T("2021-09-01"), False, "city closure in window"),  # < 10 reviews
    ], columns=["gmap_id", "closed", "last_rev", "final_oob_date", "google_snapshot", "meets_min_10", "city_status"])
    _write(cv, str(cache / "closure_validation"))
    pred = pd.DataFrame({"gmap_id": [f"r{i}" for i in range(100)], "month": T("2016-01-01"), "split": "valid",
                         "prob": [1 - i / 100 for i in range(100)],
                         "label": [1 if i < 10 and i % 2 == 0 else (1 if i == 50 else 0) for i in range(100)],
                         "state": "IL"})
    _write(pd.concat([pred, pred.assign(split="test", gmap_id="t")]), str(cache / "predictions"))
    cur = pd.DataFrame([("A", "Open (Google)", "At risk"), ("B", "Open (Google)", "At risk"), ("C", "Open (Google)", "OK"),
                        ("D", "Closed (Google)", "At risk"), ("E", "Open (Google)", "At risk")],
                       columns=["gmap_id", "status", "tier"])
    _write(cur, str(serving / "restaurant_risk_current"))
    d = lambda s: pd.Timestamp(s).date()
    ih = pd.DataFrame([("A", "1", d("2020-06-01"), "Fail"), ("A", "2", d("2021-03-01"), "Fail"),
                       ("A", "3", d("2020-04-01"), "Fail"),            # on the window start: excluded
                       ("A", "4", d("2021-05-01"), "Fail"),            # after the data end: excluded
                       ("B", "5", d("2020-10-01"), "Pass"),
                       ("C", "6", d("2020-10-01"), "Fail"),            # OK tier
                       ("D", "7", d("2020-10-01"), "Fail"),            # closed
                       ("E", "8", d("2021-04-01"), "Fail")],           # on the data end: included
                      columns=["gmap_id", "inspection_id", "inspection_date", "results"])
    _write(ih, str(serving / "inspection_history"))
    return str(cache), str(serving)


@pytest.fixture(scope="module")
def con(caches):
    c = duckdb.connect()
    run_duckdb.views(c, *caches)
    return c


def test_q2_closure_validation(con):
    r = run_duckdb.run(con, "q2").iloc[0]
    assert r.google_closed == 4 and r.confirmed_by_city == 2 and r.pct_confirmed == 50.0
    assert r.median_lag_months == 5                                    # lags 3 and 7
    assert r.google_open == 2 and r.pct_open_contradicted == 50.0
    assert r.rows_disagreeing_with_spark == 0


def test_q3_decile_lift(con):
    df = run_duckdb.run(con, "q3")
    assert list(df.decile) == list(range(1, 11)) and df.rows.sum() == 100
    assert df.closures.iloc[0] == 5 and df.lift.iloc[0] == pytest.approx(5 / 10 / 0.06, abs=0.01)
    assert df.cum_pct_of_closures.iloc[-1] == 100.0
    assert list(df.tier) == ["At risk"] * 2 + ["OK"] * 4 + ["Successful"] * 4


def test_q4_ask_it_twice_sql(con):
    r = run_duckdb.run(con, "q4").iloc[0]
    assert r.restaurants == 2 and r.failed_inspections == 3 and r.open_at_risk == 3


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
@pytest.mark.parametrize("f", ["q4_ask_it_twice.mongodb.js", "q5_pest_reviews_search.mongodb.js",
                               "q6_community_areas.mongodb.js"])
def test_mongodb_scripts_are_valid_javascript(f):
    res = subprocess.run(["node", "--check", os.path.join(Q, f)], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr
