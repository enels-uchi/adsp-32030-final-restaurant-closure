"""load_atlas.py on small serving tables (parquet written with pandas), loaded into mongomock."""
import datetime as dt
import json
import os
import sys

import pandas as pd
import pytest

sys.modules.setdefault("OpenSSL", None)          # some sandboxes ship a broken pyOpenSSL; pymongo falls back to ssl
mongomock = pytest.importorskip("mongomock")

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
import load_atlas as la  # noqa: E402

T = pd.Timestamp


@pytest.fixture()
def serving(tmp_path):
    s = tmp_path / "serving"
    cur = pd.DataFrame([
        dict(gmap_id="g1", name="Pizza One", zip="60602", latitude=41.88, longitude=-87.63, tier="At risk", tier_order=1,
             risk_pct=0.05, prob=0.9, status="Open (Google)", model_used="lr_reviews_insp_chicago",
             reasons=["rating dropping", "reviews falling"], score_month=T("2021-04-01"), not_scored_reason=None,
             inspections_after_data_end=1, latest_inspection_on_record=T("2023-06-01")),
        dict(gmap_id="g7", name="Plain Grill", zip="60602", latitude=41.88, longitude=-87.63, tier="Successful",
             tier_order=3, risk_pct=0.9, prob=0.2, status="Open (Google)", model_used="lr_reviews_all", reasons=[],
             watch_signals=[], score_month=T("2021-04-01"), not_scored_reason=None, closed=0),
        dict(gmap_id="g8", name="Quiet Diner", zip="60602", latitude=41.88, longitude=-87.63, tier="At risk",
             tier_order=1, risk_pct=0.02, prob=0.9, status="Open (Google)", model_used="lr_reviews_all",
             reasons=["Restaurants close more often than average"], watch_signals=["rating dropping"],
             score_month=T("2020-10-01"), last_review_month=T("2020-11-01"), not_scored_reason=None, closed=0),
        dict(gmap_id="g3", name="New Cafe", zip="60606", latitude=None, longitude=None, tier="Not scored", tier_order=4,
             risk_pct=None, prob=None, status="Open (Google)", model_used=None, reasons=None, score_month=pd.NaT,
             not_scored_reason="fewer than 10 reviews")])
    hist = pd.DataFrame([dict(gmap_id="g1", month=T(m), n_reviews=3, avg_rating=4.0, share_low=0.1, resp_rate=0.2,
                              prob=0.9 if m.endswith("04-01") else None, risk_pct=None, tier=None)
                         for m in ["2018-01-01", "2018-05-01", "2021-04-01"]])
    ih = pd.DataFrame([dict(gmap_id="g1", inspection_id=1, inspection_date=T("2015-06-01"), results="Pass",
                            violation_list=[], tags=[], violation_count=0),
                       dict(gmap_id="g1", inspection_id=2, inspection_date=T("2020-06-01"), results="Fail",
                            violation_list=[{"number": 38, "title": "INSECTS", "comment": "MOUSE DROPPINGS", "tags": ["pests"]}],
                            tags=["pests"], violation_count=1),
                       dict(gmap_id="g1", inspection_id=3, inspection_date=T("2023-06-01"), results="Fail",
                            violation_list=[], tags=[], violation_count=0)])                 # after the data end
    rv = pd.DataFrame([dict(review_key="k1", gmap_id="g1", user_hash="u", review_ts=T("2021-03-02 10:00"),
                            review_month=T("2021-03-01"), rating=2, text="cold food", has_resp=False),
                       dict(review_key="k2", gmap_id="g1", user_hash="u", review_ts=T("2019-03-02"),
                            review_month=T("2019-03-01"), rating=5, text="old", has_resp=False)])
    ar = pd.DataFrame([dict(zip="60602", restaurants=1, open_at_risk=1, share_open_at_risk=1.0)])
    mc = pd.DataFrame([dict(section="model", item="lr_reviews_insp_chicago", text="LR", value=json.dumps({"test_auc": 0.696})),
                       dict(section="caveat", item="drift", text="scores drift", value=None)])
    for name, df in [("restaurant_risk_current", cur), ("restaurant_risk_history", hist), ("inspection_history", ih),
                     ("recent_reviews", rv), ("area_summary", ar), ("model_card", mc)]:
        (s / name).mkdir(parents=True)
        df.to_parquet(s / name / "part-0.parquet")
    return s


def test_build_and_load(serving):
    docs = la.build_all(str(serving), reviews_months=12, inspections_since="2016-01-01")
    r = {d["_id"]: d for d in docs["restaurants"]}
    assert r["g1"]["location"] == {"type": "Point", "coordinates": [-87.63, 41.88]} and "location" not in r["g3"]
    assert [h["month"] for h in r["g1"]["history"]] == [dt.datetime(2018, 5, 1), dt.datetime(2021, 4, 1)]  # 36 months
    assert r["g3"]["score_month"] is None and r["g3"]["prob"] is None and r["g1"]["reasons"] == ["rating dropping", "reviews falling"]
    assert [d["_id"] for d in docs["inspections"]] == ["g1:2"]                 # since 2016, up to Apr 2021 only
    assert docs["inspections"][0]["violation_list"][0]["tags"] == ["pests"]
    assert [d["_id"] for d in docs["reviews"]] == ["k1"] and docs["reviews"][0]["restaurant_name"] == "Pizza One"
    assert {d["_id"] for d in docs["model_card"]} == {"model:lr_reviews_insp_chicago", "caveat:drift"}
    assert docs["model_card"][0]["value"] == {"test_auc": 0.696}
    assert la.bson_mb(docs["restaurants"]) > 0
    db = mongomock.MongoClient().db
    loaded = la.load(db, docs)
    assert loaded == {"restaurants": 4, "inspections": 1, "reviews": 1, "areas": 1, "model_card": 2}
    assert r["g8"]["score_stale"] and r["g8"]["watch_signals"] == ["no reviews since Nov 2020", "rating dropping"]
    assert r["g8"]["reasons"] == ["listings in Google's generic 'Restaurant' category close more often than average"]
    assert not r["g7"]["score_stale"]
    assert "inspections_after_data_end" not in r["g1"]                                   # no post-2021 fields
    assert r["g7"]["reasons"] == ["no warning signals; overall profile like lower-risk restaurants"]   # neutral fallback
    assert r["g3"]["reasons"] is None                                                   # not scored: no reasons
    assert db.restaurants.find_one({"_id": "g1"})["tier"] == "At risk"
    assert la.load(db, docs) == loaded                                                  # reload replaces, no duplicates


def test_dry_run_and_size_stop(serving, capsys):
    la.main(["--serving", str(serving), "--dry-run"])
    rep = json.loads(capsys.readouterr().out)
    assert rep["estimate"]["reviews"]["docs"] == 1 and "loaded" not in rep
    with pytest.raises(SystemExit):
        la.main(["--serving", str(serving), "--dry-run", "--max-mb", "0.000001"])
    assert "stopped" in json.loads(capsys.readouterr().out)


def test_community_areas(serving, tmp_path):
    gj = {"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"community": "LOOP"},
         "geometry": {"type": "MultiPolygon", "coordinates": [[[[-87.64, 41.87], [-87.62, 41.87], [-87.62, 41.89],
                                                                [-87.64, 41.89], [-87.64, 41.87]]]]}}]}
    p = tmp_path / "ca.geojson"
    p.write_text(json.dumps(gj))
    docs = la.build_all(str(serving), 12, "2016-01-01", community_areas=str(p))
    r = {d["_id"]: d for d in docs["restaurants"]}
    assert r["g1"]["community_area"] == "Loop"                     # -87.63, 41.88 inside the square
    assert r["g3"]["community_area"] is None                      # no coordinates
    assert la.community_area(-87.70, 41.88, la.load_community_areas(str(p))) is None
