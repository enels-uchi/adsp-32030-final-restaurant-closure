"""Tests for jobs/gold_inspections.py on tiny hand-made silver tables.

    pytest -q tests/test_gold_inspections.py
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
import gold_inspections as gi  # noqa: E402

D = dt.date


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test_gi").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", 4).config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def tables(spark):
    I = []  # (inspection_id, date, kind, results, facility_group)
    def add(i, d, kind, res, fac="restaurant"):
        I.append((i, d, kind, res, res in ("Pass", "Pass w/ Conditions", "Fail"), res == "Out of Business", fac))
    # restaurant A (two licenses after an ownership change): A1 then A2
    add(1, D(2015, 1, 10), "canvass", "Pass"); add(2, D(2015, 6, 10), "complaint_driven", "Fail")
    add(3, D(2015, 6, 20), "re_inspection", "Pass")                     # re-inspection: not in the fail rate
    add(4, D(2015, 9, 1), "canvass", "Out of Business")                 # OOB: never a feature
    add(5, D(2016, 2, 1), "canvass", "Fail"); add(6, D(2016, 3, 1), "administrative", "Fail")
    add(7, D(2016, 4, 1), "canvass", "No Entry")
    # restaurant B: one license
    add(8, D(2014, 5, 5), "canvass", "Pass"); add(9, D(2019, 5, 5), "canvass", "Out of Business")
    # city-only rows (not linked) to make the citywide rate
    add(10, D(2015, 6, 1), "canvass", "Fail"); add(11, D(2015, 6, 2), "canvass", "Pass", fac="other")
    insp = spark.createDataFrame(I, "inspection_id long, inspection_date date, inspection_kind string, results string, "
                                    "is_graded boolean, is_oob boolean, facility_group string")
    keys = spark.createDataFrame([(1, "A1-0"), (2, "A1-0"), (3, "A1-0"), (4, "A1-0"), (5, "A2-0"), (6, "A2-0"),
                                  (7, "A2-0"), (8, "B-0"), (9, "B-0"), (10, "X-0"), (11, "Y-0")],
                                 "inspection_id long, estab_key string")
    links = spark.createDataFrame([
        ("gA", "A1-0", True, False, 0, D(2012, 1, 1), D(2021, 3, 1)),
        ("gA", "A2-0", True, True, 0, D(2012, 1, 1), D(2021, 3, 1)),
        ("gB", "B-0", True, True, 1, D(2013, 1, 1), D(2019, 1, 1)),
        ("gC", "X-0", False, False, 0, D(2013, 1, 1), D(2021, 1, 1))],    # not credible -> not used
        "gmap_id string, estab_key string, credible boolean, is_latest boolean, closed int, "
        "first_review_month date, last_rev date")
    est = spark.createDataFrame([
        ("A1-0", "Risk 2 (Medium)", D(2015, 9, 1), D(2015, 9, 1), D(2015, 6, 20), False),
        ("A2-0", "Risk 1 (High)", None, None, D(2016, 4, 1), False),
        ("B-0", "Risk 1 (High)", D(2019, 5, 5), D(2019, 5, 5), D(2014, 5, 5), False)],
        "estab_key string, risk string, final_oob_date date, first_oob_date date, last_active_insp date, "
        "reopened_after_oob boolean")
    rs = spark.createDataFrame([("gA", 120, True, None, D(2021, 9, 1), "IL"), ("gB", 40, True, "pre_covid", D(2019, 1, 1), "IL")],
                               "gmap_id string, total_reviews long, meets_min_10 boolean, closure_period string, "
                               "last_any_review_month date, state string")
    return insp, keys, links, est, rs


def row(df, gid, month):
    return df.where((F.col("gmap_id") == gid) & (F.col("month") == F.lit(month).cast("date"))).first()


def test_inspection_month(spark):
    insp, keys, links, est, rs = tables(spark)
    im = gi.build_inspection_month(insp, keys, links, est)
    assert {r.gmap_id for r in im.select("gmap_id").distinct().collect()} == {"gA", "gB"}   # gC not credible
    assert im.count() == 2 * 136                                         # Jan 2010 .. Apr 2021 for both
    a = row(im, "gA", "2015-12-01")
    # last 12 months: Pass (canvass), Fail (complaint), Pass (re-insp, excluded), OOB (excluded)
    assert a.graded_cc_12m == 2 and a.fail_cc_12m == 1 and a.fail_rate_12m == 0.5
    assert a.complaints_12m == 1 and a.insp_12m == 3                     # OOB not counted as an inspection
    a2 = row(im, "gA", "2016-06-01")                                     # window Jul-15 .. Jun-16, second license
    assert a2.fail_cc_12m == 1 and a2.graded_cc_12m == 1                  # Feb-16 Fail only; admin + No Entry excluded
    a3 = row(im, "gA", "2016-05-01")                                     # window Jun-15 .. May-16: both licenses
    assert a3.fail_cc_12m == 2 and a3.graded_cc_12m == 2
    assert a2.no_entry_12m == 1 and a2.months_since_last_insp == 2
    assert row(im, "gA", "2012-06-01").no_entry_12m is None              # not recorded before 2013
    assert row(im, "gA", "2014-01-01").ever_inspected is False
    assert a.risk_level == 1                                            # latest license's risk
    c = row(im, "gA", "2015-06-01")                                       # city rate in Jun 2015: 2 graded rest., 1 fail...
    assert c.city_fail_rate_12m is not None and abs(c.fail_rate_rel_12m - (c.fail_rate_12m - c.city_fail_rate_12m)) < 1e-12


def test_closure_validation(spark):
    insp, keys, links, est, rs = tables(spark)
    cv = {r.gmap_id: r for r in gi.build_closure_validation(links, est, rs).collect()}
    assert cv["gB"].city_status == "city closure in window" and cv["gB"].lag_months == 4
    assert cv["gA"].estab_key == "A2-0" and cv["gA"].city_status == "no city closure"   # latest license has no OOB
    assert str(cv["gA"].google_snapshot) == "2021-09-01"


def test_end_to_end(spark, tmp_path):
    insp, keys, links, est, rs = tables(spark)
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    for name, df in [("food_inspections", insp), ("inspection_estab", keys), ("restaurant_link", links), ("establishments", est)]:
        df.withColumn("city", F.lit("chicago")).write.partitionBy("city").parquet(str(silver / name))
    rs.write.partitionBy("state").parquet(str(gold / "restaurant_summary"))
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "gold_inspections.py"), "--silver", str(silver),
                          "--gold", str(gold), "--report-out", str(tmp_path / "validation"), "--partitions", "2"],
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    rep = json.loads(res.stdout[res.stdout.index("{"):])
    assert rep["checks_passed"] and rep["restaurants"] == 2 and rep["months"] == 136
    assert (gold / "inspection_month" / "city=chicago").is_dir() and (gold / "closure_validation" / "city=chicago").is_dir()
