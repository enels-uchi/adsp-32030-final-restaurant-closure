"""gold_serving.py end to end on a tiny synthetic gold/silver layout (real LR models fitted on synthetic rows).

Restaurants: g1 Chicago, linked, scored by the inspection model; g2 Chicago, unlinked, scored by the 5-state model;
g3 Chicago, < 10 reviews (not scored); g4 Chicago, closed, linked; g5 Evanston (out of scope);
g6 no city but inside the Chicago box, open but silent (not scored). x* = training-only rows outside Chicago.
"""
import datetime as dt
import json
import os
import random
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(__file__)
JOBS = os.path.join(HERE, "..", "jobs")
sys.path.insert(0, JOBS)
import model_common as mc  # noqa: E402
import train_lr  # noqa: E402

D = dt.date
M_END = D(2021, 4, 1)


@pytest.fixture(scope="module")
def layout(tmp_path_factory):
    root = tmp_path_factory.mktemp("serving")
    S, G, V = root / "silver", root / "gold", root / "validation"
    spark = (SparkSession.builder.master("local[2]").appName("srv").config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    rnd = random.Random(5)

    biz = [("g1", "Pizza One", "1 W Madison St, Chicago, IL 60602", "Chicago", "60602", 41.88, -87.63, "open", 2),
           ("g2", "Taco Two", "2 N State St, Chicago, IL 60602", "Chicago", "60602", 41.88, -87.62, "open", 1),
           ("g3", "New Cafe", "3 S Wells St, Chicago, IL 60606", "Chicago", "60606", 41.87, -87.63, "open", None),
           ("g4", "Old Diner", "4 W Lake St, Chicago, IL 60601", "Chicago", "60601", 41.88, -87.64, "permanently_closed", 2),
           ("g5", "Evanston Grill", "5 Main St, Evanston, IL 60201", "Evanston", "60201", 42.05, -87.68, "open", 2),
           ("g6", "Quiet Spot", "6 Somewhere", None, None, 41.90, -87.70, "open", 1)]
    spark.createDataFrame([(g, n, a, c, z, la, lo, "Restaurant", "$$", p, 4.2, 100, st, "desc", True, "IL")
                           for g, n, a, c, z, la, lo, st, p in biz],
                          "gmap_id string, name string, address string, city string, zip string, latitude double, "
                          "longitude double, primary_category string, price string, price_level int, avg_rating double, "
                          "num_of_reviews long, status string, description string, is_restaurant boolean, state string") \
        .write.partitionBy("state").parquet(str(S / "business"))
    rs = [(g, "IL", int(st == "permanently_closed"), tot, tot >= 10, silent, D(2015, 1, 1), last, last, None)
          for (g, *_, st, _p), tot, silent, last in zip(biz, [200, 150, 5, 80, 90, 40], [False, False, False, False, False, True],
                                                        [M_END, M_END, M_END, D(2020, 1, 1), M_END, D(2019, 6, 1)])]
    spark.createDataFrame(rs, "gmap_id string, state string, closed int, total_reviews long, meets_min_10 boolean, "
                              "silent_12m boolean, first_review_month date, last_review_month date, "
                              "last_any_review_month date, closure_period string") \
        .write.partitionBy("state").parquet(str(G / "restaurant_summary"))

    # model table: synthetic training rows + scoring rows for g1, g2, g4
    feats = mc.REVIEW_FEATURES + mc.INSPECTION_FEATURES
    rows = []
    ids = [f"x{i}" for i in range(120)] + ["g1", "g2", "g4"]
    for g in ids:
        for y in range(2012, 2022):
            for m in (1, 4, 7, 10):
                t = D(y, m, 1)
                if t > M_END or (g == "g4" and t > D(2019, 1, 1)):
                    continue
                r = {c: rnd.random() for c in feats}
                r.update(ever_inspected=True, risk_level=1, gmap_id=g, month=t, category_group="Restaurant",
                         reviews_12m=12.0, reviews_to_date=100.0, label=int(rnd.random() < 0.2) if y <= 2015 else None,
                         split="train" if y <= 2015 else "score", insp_features_ok=g != "g2", state="IL")
                rows.append(r)
    import pandas as pd
    mt = spark.createDataFrame(pd.DataFrame(rows))
    mt.write.partitionBy("state").parquet(str(G / "model_table"))
    for name, fs in [("lr_reviews_insp_chicago", "reviews_insp"), ("lr_reviews_all", "reviews")]:
        f = mc.FEATURE_SETS[fs]
        tr = (train_lr.prepare(mt.where("split = 'train'"), f).withColumn("label_d", F.col("label").cast("double"))
              .withColumn("w", F.lit(1.0)))
        train_lr.pipeline(f, 0.01).fit(tr).write().overwrite().save(str(G / "models" / name / "model"))
        met = {"features": fs, "train_auc": 0.8, "valid_auc": 0.7, "test_auc": 0.69, "n_features": len(f), "chosen": {"reg": 0.01}}
        spark.createDataFrame([(json.dumps(met),)], "json string").coalesce(1).write.text(str(G / "models" / name / "metrics"))
        tiers = {"backtest_test": {"tiers": {"At risk": {"closed_rate": 0.17}, "OK": {"closed_rate": 0.08},
                                             "Successful": {"closed_rate": 0.03}}}}
        spark.createDataFrame([(json.dumps(tiers),)], "json string").coalesce(1).write.text(str(V / "tiers" / name))

    # restaurant_risk per model (quarterly rows)
    def risk_rows(gs):
        out = []
        for g in gs:
            for y in range(2018, 2022):
                for m in (1, 4, 7, 10):
                    t = D(y, m, 1)
                    if t > M_END or (g == "g4" and t > D(2019, 1, 1)):
                        continue
                    out.append((g, t, "score", None, 0.7, 0.1, "At risk", ["rating dropping"], "IL"))
        return out
    sch = "gmap_id string, month date, split string, label int, prob double, risk_pct double, tier string, reasons array<string>, state string"
    spark.createDataFrame(risk_rows(["g1", "g4"]), sch).write.partitionBy("state").parquet(str(G / "restaurant_risk" / "model=lr_reviews_insp_chicago"))
    spark.createDataFrame(risk_rows(["g1", "g2", "g4", "g5"]), sch).write.partitionBy("state").parquet(str(G / "restaurant_risk" / "model=lr_reviews_all"))

    # links, inspections, inspection_month, closure_validation
    spark.createDataFrame([("g1", "E1", True, True), ("g4", "E4", True, True), ("g2", "E2", False, False)],
                          "gmap_id string, estab_key string, credible boolean, is_latest boolean") \
        .write.parquet(str(S / "restaurant_link" / "city=chicago"))
    viol = ("38. INSECTS, RODENTS, & ANIMALS NOT PRESENT - Comments: OBSERVED MOUSE DROPPINGS | "
            "41. WIPING CLOTHS: PROPERLY USED & STORED - Comments: CLEAN THE FLOORS | 55. PHYSICAL FACILITIES INSTALLED")
    insp = [(101, "E1", D(2020, 6, 1), "Canvass", "canvass", "Fail", viol), (102, "E1", D(2019, 6, 1), "Complaint", "complaint_driven", "Pass", None),
            (103, "E4", D(2018, 6, 1), "Canvass", "canvass", "Pass w/ Conditions", "3. MANAGEMENT - Comments: OK"),
            (104, "E2", D(2020, 1, 1), "Canvass", "canvass", "Fail", viol),
            (105, "E1", D(2023, 3, 1), "Canvass", "canvass", "Fail", viol)]                # after the data end
    spark.createDataFrame([(i, t, k, r, v, "Risk 1 (High)", "PIZZA ONE", "1 W MADISON ST", 1, d >= D(2018, 7, 1), d)
                           for i, e, d, t, k, r, v in insp],
                          "inspection_id long, inspection_type string, inspection_kind string, results string, violations string, "
                          "risk string, dba_name string, address string, license_no long, after_jul_2018 boolean, inspection_date date") \
        .write.parquet(str(S / "food_inspections" / "city=chicago"))
    spark.createDataFrame([(i, e) for i, e, *_ in insp], "inspection_id long, estab_key string") \
        .write.parquet(str(S / "inspection_estab" / "city=chicago"))
    im = [(g, D(y, m, 1), 2, 0.5, 1, 0, 3, 1) for g in ("g1", "g4") for y in range(2018, 2022) for m in range(1, 13)
          if D(y, m, 1) <= M_END]
    spark.createDataFrame(im, "gmap_id string, month date, insp_12m long, fail_rate_12m double, complaints_12m long, "
                              "no_entry_12m long, months_since_last_insp int, risk_level int") \
        .write.parquet(str(G / "inspection_month" / "city=chicago"))
    spark.createDataFrame([("g1", "no city closure", None, None), ("g4", "city closure in window", D(2020, 5, 1), 4)],
                          "gmap_id string, city_status string, final_oob_date date, lag_months int") \
        .write.parquet(str(G / "closure_validation" / "city=chicago"))

    # business_month + reviews
    bm = [(g, D(y, m, 1), 3, 4.0, 0.1, 0.3, "IL") for g in ("g1", "g2", "g3", "g4", "g5", "g6")
          for y in range(2017, 2022) for m in range(1, 13) if D(y, m, 1) <= M_END]
    spark.createDataFrame(bm, "gmap_id string, month date, n_reviews long, avg_rating double, share_low double, "
                              "resp_rate double, state string").write.partitionBy("state").parquet(str(G / "business_month"))
    rv = [(f"k{i}", g, "u1", dt.datetime(2020, 5, 3), D(2020, 5, 1), 4, "great pizza" if i % 3 else None,
           0 if i % 3 == 0 else 11, i % 3 == 0, "thanks" if i % 3 == 0 else None, None, 0, "IL", 2020)
          for i, g in enumerate(["g1", "g1", "g2", "g3", "g5", "g6"])]
    rv.append(("old", "g1", "u2", dt.datetime(2015, 1, 1), D(2015, 1, 1), 5, "old review", 10, False, None, None, 0, "IL", 2015))
    spark.createDataFrame(rv, "review_key string, gmap_id string, user_hash string, review_ts timestamp, review_month date, "
                              "rating int, text string, text_len int, has_resp boolean, resp_text string, resp_ts timestamp, "
                              "n_pics int, state string, year int").write.partitionBy("state", "year").parquet(str(S / "reviews"))
    spark.stop()
    res = subprocess.run([sys.executable, os.path.join(JOBS, "gold_serving.py"), "--gold", str(G), "--silver", str(S),
                          "--validation", str(V), "--report-out", str(V), "--partitions", "4"],
                         capture_output=True, text=True, env={**os.environ, "PYTHONPATH": JOBS})
    assert res.returncode == 0, res.stderr[-5000:]
    rep = json.loads(res.stdout[res.stdout.index("{\n"):])
    spark = SparkSession.builder.master("local[1]").appName("srv2").config("spark.ui.enabled", "false").getOrCreate()
    yield spark, G, rep
    spark.stop()


def read(spark, G, t):
    return spark.read.parquet(str(G / "serving" / t))


def test_current(layout):
    spark, G, rep = layout
    cur = {r.gmap_id: r for r in read(spark, G, "restaurant_risk_current").collect()}
    assert set(cur) == {"g1", "g2", "g3", "g4", "g6"}                        # Evanston out; box restaurant in
    assert cur["g1"].model_used == "lr_reviews_insp_chicago" and cur["g1"].linked_to_inspections
    assert cur["g2"].model_used == "lr_reviews_all"                           # not linked -> 5-state model
    assert cur["g1"].score_month == M_END and cur["g1"].covid_period and cur["g1"].tier == "At risk"
    assert 1 <= len(cur["g1"].reasons) <= 3 and all(isinstance(x, str) for x in cur["g1"].reasons)
    assert not any(x.startswith("no data") for x in cur["g1"].reasons)        # flags only when actually missing
    assert cur["g1"].watch_signals == ["rating dropping"] and abs(cur["g1"].risk_percentile - 0.9) < 1e-9
    groups = {g.group for g in cur["g1"].group_contributions}
    assert "city inspections" in groups and "city inspections" not in {g.group for g in cur["g2"].group_contributions}
    assert "category" in groups                                                 # one-hot category included
    for g in ("g1", "g2", "g4"):                                                  # only statable reasons, no fallbacks
        assert not any("raises risk" in x or "lowers risk" in x for x in cur[g].reasons + cur[g].risk_factors + cur[g].strengths)
    assert cur["g3"].tier == "Not scored" and cur["g3"].not_scored_reason == "fewer than 10 reviews"
    assert cur["g6"].not_scored_reason.startswith("open on Google but no reviews")
    assert cur["g4"].status == "Closed (Google)" and cur["g4"].score_month == D(2019, 1, 1)
    assert cur["g4"].city_status == "city closure in window"
    assert cur["g1"].last_inspection_result == "Fail" and cur["g1"].last_inspection_violations == 3
    assert cur["g1"].last_inspection_date == D(2020, 6, 1)                     # as of Apr 2021, not the 2023 one
    assert cur["g1"].pests_violations_12m == 1 and cur["g1"].fail_rate_12m == 0.5   # 2023 inspection not counted
    assert cur["g1"].inspections_after_data_end == 1 and cur["g1"].latest_inspection_on_record == D(2023, 3, 1)
    assert len(cur["g1"].last_inspection_top_violations) == len(set(cur["g1"].last_inspection_top_violations))
    assert cur["g1"].data_as_of == M_END and 0 <= cur["g1"].volume_vs_peers_pct <= 1
    assert rep["checks_passed"] and rep["current_by_model"]["lr_reviews_all"] == 1


def test_inspection_history(layout):
    spark, G, _ = layout
    ih = {r.inspection_id: r for r in read(spark, G, "inspection_history").collect()}
    assert set(ih) == {101, 102, 103, 105}                                     # E2 link not credible
    assert ih[105].after_data_end and not ih[101].after_data_end
    v = ih[101].violation_list
    assert [x.number for x in v] == [38, 41, 55] and v[0].title.startswith("INSECTS")
    assert v[0].comment == "OBSERVED MOUSE DROPPINGS" and "pests" in v[0].tags and v[2].comment is None
    assert "cleanliness" in v[1].tags and set(ih[101].tags) >= {"pests", "cleanliness"}
    assert ih[102].violation_count == 0


def test_history_reviews_area_card(layout):
    spark, G, rep = layout
    h = read(spark, G, "restaurant_risk_history")
    assert h.agg(F.min("month")).first()[0] == D(2018, 5, 1)                   # last 36 months
    assert h.where("gmap_id = 'g1' AND is_scoring_month").count() == 12        # quarterly Jul 2018 .. Apr 2021
    rv = read(spark, G, "recent_reviews")
    assert {r.gmap_id for r in rv.collect()} == {"g1", "g2", "g3", "g6"} and rv.where("review_key = 'old'").count() == 0
    a = {r.zip: r for r in read(spark, G, "area_summary").collect()}
    assert a["60602"].restaurants == 2 and a["60602"].open_at_risk == 2 and a["60602"].share_open_at_risk == 1.0
    card = read(spark, G, "model_card")
    sections = {r.section for r in card.collect()}
    assert sections >= {"model", "backtest", "tiers", "feature", "caveat", "disclaimer"}
    assert set(rep["tables"]) == {"restaurant_risk_current", "restaurant_risk_history", "inspection_history",
                                  "recent_reviews", "area_summary", "model_card"}
