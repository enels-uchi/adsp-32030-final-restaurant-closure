"""Tests for jobs/business_month.py on small synthetic silver tables.

    pytest -q tests/test_business_month.py
"""
import datetime as dt
import json
import os
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession, functions as F, types as T

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "jobs"))
import business_month as bmj  # noqa: E402

D = dt.date


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test_bm")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 4)
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


BUSINESS_SCHEMA = T.StructType([
    T.StructField("gmap_id", T.StringType()), T.StructField("name", T.StringType()),
    T.StructField("city", T.StringType()), T.StructField("addr_state", T.StringType()),
    T.StructField("zip", T.StringType()), T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()), T.StructField("primary_category", T.StringType()),
    T.StructField("is_restaurant", T.BooleanType()), T.StructField("price_level", T.IntegerType()),
    T.StructField("avg_rating", T.DoubleType()), T.StructField("num_of_reviews", T.LongType()),
    T.StructField("status", T.StringType()), T.StructField("state", T.StringType()),
])
REVIEW_SCHEMA = T.StructType([
    T.StructField("gmap_id", T.StringType()), T.StructField("review_ts", T.TimestampType()),
    T.StructField("review_month", T.DateType()), T.StructField("rating", T.IntegerType()),
    T.StructField("text_len", T.IntegerType()), T.StructField("n_pics", T.IntegerType()),
    T.StructField("has_resp", T.BooleanType()),
])


def biz(gid, status, is_rest=True, city="Chicago", cat="Pizza restaurant"):
    return (gid, f"name {gid}", city, None if city is None else "IL", None if city is None else "60601",
            41.9, -87.6, cat, is_rest, 1, 4.2, 100, status, "IL")


def rev(gid, y, m, rating=5, text_len=10, pics=0, resp=False, day=15):
    return (gid, dt.datetime(y, m, day, 12), D(y, m, 1), rating, text_len, pics, resp)


@pytest.fixture(scope="module")
def built(spark):
    business = spark.createDataFrame([
        biz("A", "permanently_closed"),                 # pre_covid closure, gap month in March
        biz("B", "open", city=None),                    # open, unparsed address -> Unknown
        biz("C", "temporarily_closed"),                 # excluded
        biz("D", "open", is_rest=False, cat="Dentist"), # not a restaurant -> excluded
        biz("E", "permanently_closed"),                 # boundary closure (last review Jan 2020)
        biz("F", "permanently_closed"),                 # covid closure (last review Jun 2020)
        biz("G", "open"),                               # open but silent since Jan 2020
        biz("H", "open"),                               # quiet through Apr 2021, reviewed again Jun 2021
    ], BUSINESS_SCHEMA)
    reviews = spark.createDataFrame([
        rev("A", 2019, 1, 5), rev("A", 2019, 1, 4), rev("A", 2019, 2, 2, resp=True), rev("A", 2019, 4, 1, pics=2),
        rev("B", 1990, 12, 5),                          # bad timestamp -> dropped
        rev("B", 2021, 2, 4), rev("B", 2021, 3, None), rev("B", 2021, 4, 2),
        rev("B", 2021, 5, 5),                           # after the effective end -> dropped
        rev("C", 2019, 5, 3), rev("D", 2019, 5, 3),
        rev("E", 2019, 11, 4), rev("E", 2020, 1, 4),
        rev("F", 2020, 6, 3),
        rev("G", 2019, 12, 5), rev("G", 2020, 1, 5),
        rev("H", 2019, 12, 4), rev("H", 2020, 1, 4), rev("H", 2021, 6, 5),    # Jun 2021 is after the effective end
    ], REVIEW_SCHEMA)
    bm, summary, agg = bmj.build(business, reviews)
    return bm, summary, agg, business, reviews


def rows(df, gid):
    return sorted([r.asDict() for r in df.where(f"gmap_id = '{gid}'").collect()], key=lambda r: r["month"])


def test_scope(built):
    bm, summary = built[:2]
    assert {r.gmap_id for r in summary.collect()} == {"A", "B", "E", "F", "G", "H"}   # C (temp closed), D (dentist) out


def test_month_spine_and_alignment(built):
    bm = built[0]
    a = rows(bm, "A")
    assert [r["month"] for r in a] == [D(2019, 1, 1), D(2019, 2, 1), D(2019, 3, 1), D(2019, 4, 1)]
    assert [r["n_reviews"] for r in a] == [2, 1, 0, 1]                 # March filled with 0
    assert [r["months_before_last_review"] for r in a] == [3, 2, 1, 0]
    assert [r["months_since_first_review"] for r in a] == [0, 1, 2, 3]
    assert a[0]["avg_rating"] == 4.5 and a[2]["avg_rating"] is None    # no rating in an empty month
    assert a[1]["share_low"] == 1.0 and a[1]["resp_rate"] == 1.0
    assert a[3]["photo_rate"] == 1.0
    # rolling 6-month window at April: 4 reviews, ratings 5,4,2,1 -> 3.0; 2 of 4 low
    assert a[3]["reviews_6m"] == 4 and a[3]["avg_rating_6m"] == 3.0 and a[3]["share_low_6m"] == 0.5
    assert a[0]["reviews_mom_change"] is None and a[2]["reviews_mom_change"] == -1


def test_date_filters_and_unrated(built):
    bm = built[0]
    b = rows(bm, "B")
    assert [r["month"] for r in b] == [D(2021, 2, 1), D(2021, 3, 1), D(2021, 4, 1)]   # 1990 and May 2021 dropped
    assert b[1]["n_reviews"] == 1 and b[1]["n_rated"] == 0 and b[1]["avg_rating"] is None  # unrated: volume only
    assert b[2]["avg_rating_6m"] == 3.0                                 # (4 + 2) / 2, unrated excluded


def test_flags(built):
    summary = built[1]
    s = {r.gmap_id: r for r in summary.collect()}
    assert s["A"].closure_period == "pre_covid"
    assert s["E"].closure_period == "boundary"
    assert s["F"].closure_period == "covid"
    assert s["B"].closure_period is None and s["G"].closure_period is None   # open: no period
    assert s["G"].silent_12m and not s["B"].silent_12m                         # G: 15 months silent
    # H: no reviews May 2020 - Apr 2021, but a Jun 2021 review proves it was operating -> not silent
    assert not s["H"].silent_12m and s["H"].gap_to_effective_end == 15
    assert str(s["H"].last_review_month) == "2020-01-01" and str(s["H"].last_any_review_month) == "2021-06-01"
    assert s["G"].gap_to_effective_end == 15 and s["B"].gap_to_effective_end == 0
    assert not s["A"].silent_12m                                               # closed are never "silent"
    assert s["B"].city == "Unknown" and s["B"].zip == "Unknown" and s["B"].addr_state == "IL"
    assert s["A"].total_reviews == 4 and s["A"].zero_months == 1 and not s["A"].meets_min_10


def test_conservation(built):
    bm, agg = built[0], built[2]
    assert agg.agg({"n_reviews": "sum"}).first()[0] == bm.agg({"n_reviews": "sum"}).first()[0] == 14      # A 4 + B 3 + E 2 + F 1 + G 2 + H 2 (H's Jun 2021 review is after the end)


def test_end_to_end_silver_to_gold(built, tmp_path):
    """The driver reads --silver, writes --gold, and puts the report in --report-out."""
    business, reviews = built[3], built[4]
    silver, gold, report_out = tmp_path / "silver", tmp_path / "gold", tmp_path / "validation"
    business.write.partitionBy("state").parquet(str(silver / "business"))
    (reviews.withColumn("state", F.lit("IL")).withColumn("year", F.year("review_month"))
        .write.partitionBy("state", "year").parquet(str(silver / "reviews")))
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "business_month.py"),
                          "--silver", str(silver), "--gold", str(gold), "--report-out", str(report_out),
                          "--partitions", "2"], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    rep = json.loads(res.stdout[res.stdout.index("{"):])
    assert rep["conservation_ok"] and rep["business_month_reviews"] == 14
    assert rep["restaurants_with_reviews"] == 6
    assert (gold / "business_month" / "state=IL").is_dir() and (gold / "restaurant_summary" / "state=IL").is_dir()
    assert not (silver / "business_month").exists()                    # nothing written back into silver
    written = "".join(p.read_text() for p in (report_out / "business_month").glob("part-*"))
    assert json.loads(written) == rep
