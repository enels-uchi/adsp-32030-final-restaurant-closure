"""Tests for jobs/gold_model_table.py: labels (option B), split, features from past data only.

    pytest -q tests/test_gold_model_table.py
"""
import datetime as dt
import json
import os
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "jobs"))
import gold_model_table as mt  # noqa: E402

D = dt.date


def months(a, b):
    out, y, m = [], a.year, a.month
    while (y, m) <= (b.year, b.month):
        out.append(D(y, m, 1)); m += 1
        if m == 13: y, m = y + 1, 1
    return out


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test_mt").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", 4).config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


SPECS = {  # gmap_id: (first, last, closed, closure_period, silent, min10, reviews per month)
    "X": (D(2010, 1, 1), D(2016, 6, 1), 1, "pre_covid", False, True, 4),     # closes Jun 2016
    "Y": (D(2008, 1, 1), D(2021, 4, 1), 0, None, False, True, 2),            # open
    "Z": (D(2012, 1, 1), D(2020, 6, 1), 1, "covid", False, True, 1),         # closes Jun 2020
    "W": (D(2009, 1, 1), D(2018, 1, 1), 0, None, True, True, 3),             # open but silent -> excluded
    "V": (D(2015, 1, 1), D(2015, 6, 1), 0, None, False, False, 1),           # < 10 reviews -> excluded
}


@pytest.fixture(scope="module")
def tables(spark):
    bm, rs = [], []
    for g, (a, b, closed, period, silent, min10, k) in SPECS.items():
        for m in months(a, b):
            rating = 5 if (g != "X" or m < D(2015, 1, 1)) else 2              # X's rating drops in 2015
            bm.append((g, m, k, k, k * rating, k if rating <= 2 else 0, 1, k, 0, a, "IL"))
        rs.append((g, "IL", closed, period, "Pizza restaurant", 2, b, silent, min10))
    bm = spark.createDataFrame(bm, "gmap_id string, month date, n_reviews long, n_rated long, sum_rating long, "
                                   "n_low long, n_resp long, n_text long, n_photo long, first_review_month date, state string")
    rs = spark.createDataFrame(rs, "gmap_id string, state string, closed int, closure_period string, primary_category string, "
                                   "price_level int, last_review_month date, silent_12m boolean, meets_min_10 boolean")
    im = spark.createDataFrame([("X", m, 2, 0.5, 0.1, 1, 0, 0, 1, True, 1) for m in months(D(2010, 1, 1), D(2021, 4, 1))],
                               "gmap_id string, month date, insp_12m long, fail_rate_12m double, fail_rate_rel_12m double, "
                               "complaints_12m long, complaint_trend long, no_entry_12m long, months_since_last_insp int, "
                               "ever_inspected boolean, risk_level int")
    links = spark.createDataFrame([("X", "E-0", True)], "gmap_id string, estab_key string, credible boolean")
    return bm, rs, im, links


@pytest.fixture(scope="module")
def table(tables):
    return {(r.gmap_id, str(r.month)): r for r in mt.build(*tables).collect()}


def test_scope_and_quarterly(table):
    ids = {g for g, _ in table}
    assert ids == {"X", "Y", "Z"}                                        # W silent, V < 10 reviews
    assert all(int(m[5:7]) in (1, 4, 7, 10) for _, m in table)
    assert ("Y", "2008-04-01") not in table and ("Y", "2008-07-01") in table   # needs 6 months of history


def test_labels_option_b(table):
    x = lambda m: table[("X", m)]
    assert x("2014-04-01").label == 0 and x("2014-04-01").split == "train"     # 26 months before closure
    assert x("2014-07-01").label == 1 and x("2014-07-01").split == "train"     # 23 months -> positive
    assert x("2015-04-01").label == 1 and x("2015-04-01").split == "train"     # 14 months (train <= 2015)
    assert x("2015-07-01").split == "near_closure" and x("2015-07-01").label is None   # 11 months: dropped
    assert table[("Y", "2016-01-01")].label == 0 and table[("Y", "2016-01-01")].split == "valid"
    assert table[("Y", "2017-01-01")].split == "test"
    assert table[("Y", "2018-01-01")].split == "score" and table[("Y", "2018-01-01")].label is None
    assert table[("Z", "2017-10-01")].label == 0                         # closes 32 months later
    assert table[("Z", "2019-01-01")].split == "score"                   # after 2017: no label
    assert table[("Z", "2019-07-01")].split == "near_closure"


def test_features_use_past_only(table):
    r = table[("X", "2015-04-01")]
    assert r.reviews_3m == 12 and r.avg_reviews_6m == 4.0 and r.reviews_12m == 48
    assert r.avg_rating_3m == 2.0                                          # Feb-Apr 2015, all at 2
    assert r.avg_rating_12m == 4.0                                         # May-14..Apr-15: 8 months at 5, 4 at 2
    assert r.rating_change_6m == pytest.approx(3.0 - 5.0)                  # Nov-Apr (2 at 5, 4 at 2) vs May-Oct (5)
    assert r.months_since_last_review == 0 and r.age_months == 63
    y = table[("Y", "2015-04-01")]
    assert y.rel_log_reviews_6m < 0 < r.rel_log_reviews_6m               # Y reviews less than its peers


def test_inspection_features(table):
    assert table[("X", "2014-07-01")].insp_features_ok and table[("X", "2014-07-01")].fail_rate_12m == 0.5
    assert not table[("X", "2010-07-01")].insp_features_ok               # before 2011: no full inspection year
    assert not table[("Y", "2014-07-01")].chicago_linked and table[("Y", "2014-07-01")].fail_rate_12m is None


def test_end_to_end(spark, tables, tmp_path):
    bm, rs, im, links = tables
    gold, silver = tmp_path / "gold", tmp_path / "silver"
    bm.write.partitionBy("state").parquet(str(gold / "business_month"))
    rs.write.partitionBy("state").parquet(str(gold / "restaurant_summary"))
    im.withColumn("city", F.lit("chicago")).write.partitionBy("city").parquet(str(gold / "inspection_month"))
    links.withColumn("city", F.lit("chicago")).write.partitionBy("city").parquet(str(silver / "restaurant_link"))
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "gold_model_table.py"), "--gold", str(gold),
                          "--silver", str(silver), "--report-out", str(tmp_path / "val"), "--partitions", "2"],
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    rep = json.loads(res.stdout[res.stdout.index("{"):])
    assert rep["checks_passed"] and rep["restaurants"] == 3 and rep["chicago_restaurants"] == 1
    assert rep["checks"]["train_test_closures_disjoint"]
