"""Dashboard smoke test: every page renders without an exception on a small mongomock database (Streamlit AppTest)."""
import datetime as dt
import os
import pickle
import random
import sys

import pytest

sys.modules.setdefault("OpenSSL", None)          # some sandboxes ship a broken pyOpenSSL; pymongo falls back to ssl
pytest.importorskip("mongomock")
pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

HERE = os.path.dirname(__file__)
APP = os.path.join(HERE, "..", "app")
D = dt.datetime


def make_docs():
    rnd = random.Random(1)
    tiers = ["At risk", "OK", "Successful", "Not scored"]
    zips = ["60628", "60602", "60620", "60617"]
    rest, insp, revs = [], [], []
    for i in range(80):
        t = tiers[i % 4]
        scored = t != "Not scored"
        open_ = i % 9 != 0 and i != 6                    # i = 6: Dos Ricco's, closed
        g = f"g{i}"
        hist = [{"month": D(2018 + (m + 4) // 12, (m + 4) % 12 + 1, 1), "n_reviews": rnd.randint(0, 6),
                 "avg_rating": rnd.choice([None, 3.5, 4.0, 4.5]), "share_low": 0.1, "resp_rate": 0.2,
                 "prob": 0.5 if m % 3 == 2 and scored else None, "risk_pct": None,
                 "risk_percentile": rnd.random() if m % 3 == 2 and scored else None,
                 "tier": t if m % 3 == 2 and scored else None} for m in range(36)]
        rest.append({
            "_id": g, "name": {2: "Skylake Chinese Kitchen", 6: "Dos Ricco's Mexican Kitchen"}.get(i, f"Restaurant {i}"),
            "address": f"{i} W Main St",
            "zip": zips[i % 4], "latitude": 41.8 + rnd.random() * 0.15, "longitude": -87.7 + rnd.random() * 0.1,
            "primary_category": "Pizza restaurant", "category_group": rnd.choice(["Pizza restaurant", "Restaurant"]),
            "status": "Open (Google)" if open_ else "Closed (Google)", "closed": 0 if open_ else 1,
            "tier": t, "tier_order": tiers.index(t) + 1,
            "risk_percentile": rnd.random() if scored else None, "prob": 0.5 if scored else None,
            "score_month": D(2021, 4, 1) if scored else None, "score_stale": i == 5,
            "last_review_month": D(2020, 10, 1) if i == 5 else D(2021, 4, 1),
            "reasons": ["review volume below similar restaurants"] if scored else None,
            "watch_signals": ["rating dropping"] if i % 2 else [], "model_used": "lr_reviews_insp_chicago" if i % 3 else "lr_reviews_all",
            "linked_to_inspections": bool(i % 3), "avg_reviews_3m": rnd.random() * 5, "volume_vs_peers_pct": rnd.random(),
            "volume_trend_6m": rnd.gauss(0, 0.3), "avg_rating_3m": 3 + rnd.random() * 2, "rating_change_6m": rnd.gauss(0, 0.3),
            "share_low_6m": rnd.random() * 0.4, "resp_rate_6m": rnd.random(), "months_since_last_review": rnd.choice([0, 1, 4]),
            "first_review_month": D(2014, 1, 1), "fail_rate_12m": rnd.choice([0.0, 0.5, None]), "google_rating": 4.1,
            "google_review_count": 100, "insp_12m": 2, "complaints_12m": 1, "last_inspection_result": "Pass",
            "last_inspection_date": D(2020, 12, 28), "city_status": "city closure in window" if not open_ else "no city closure",
            "city_out_of_business_date": None if open_ else D(2019, 9, 4), "lag_months": None if open_ else 3,
            "last_inspection_violations": 6, "last_inspection_top_violations": ["PLUMBING", "WALLS"], "no_entry_12m": 0,
            "not_scored_reason": None if scored else "fewer than 10 reviews", "history": hist})
        if i % 3:
            insp.append({"_id": f"{g}:1", "gmap_id": g, "inspection_date": D(2020, 6, 1), "inspection_type": "Canvass",
                         "results": "Fail", "violation_list": [{"number": 38, "title": "INSECTS, RODENTS", "comment": "MOUSE DROPPINGS",
                                                                "tags": ["pests"]}], "tags": ["pests"]})
        revs.append({"_id": f"r{i}", "gmap_id": g, "restaurant_name": f"Restaurant {i}", "restaurant_tier": t,
                     "rating": rnd.randint(1, 5), "text": "they have roaches" if i % 5 == 0 else "great pizza",
                     "review_ts": D(2021, 3, 1), "resp_text": None})
    card = [{"section": "model", "item": "lr_reviews_insp_chicago", "text": "Logistic regression (reviews_insp); scores Chicago restaurants linked to city inspections.",
             "value": {"test_auc": 0.696}},
            {"section": "model", "item": "lr_reviews_all", "text": "Logistic regression (reviews); scores Chicago restaurants not linked to inspections.",
             "value": {"test_auc": 0.644}},
            {"section": "backtest", "item": "lr_reviews_insp_chicago", "text": "…", "value": {"At risk": 0.169, "OK": 0.078, "Successful": 0.032}},
            {"section": "caveat", "item": "data_end", "text": "Google Local reviews end in April 2021.", "value": None}]
    return {"restaurants": rest, "inspections": insp, "reviews": revs, "model_card": card, "areas": []}


@pytest.fixture(scope="module")
def app_env(tmp_path_factory):
    p = tmp_path_factory.mktemp("app") / "docs.pkl"
    pickle.dump(make_docs(), open(p, "wb"))
    os.environ["RC_APP_MOCK_PICKLE"] = str(p)
    sys.path.insert(0, APP)
    yield
    os.environ.pop("RC_APP_MOCK_PICKLE", None)


PAGES = ["🗺️ Overview", "🍽️ Restaurant", "🔎 Review search", "ℹ️ How it works"]


@pytest.mark.parametrize("page", PAGES)
def test_page_renders(app_env, page):
    at = AppTest.from_file(os.path.join(APP, "streamlit_app.py"), default_timeout=120)
    at.session_state["page"] = page
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    text = " ".join(m.value for m in at.markdown) + " ".join(c.value for c in at.caption)
    assert "City of Chicago" in text                                       # disclaimer on every page
    if page == PAGES[0]:
        assert any(m.label == "Open restaurants" for m in at.metric)
        assert "Roseland, Pullman" in str([d.value for d in at.dataframe])  # neighborhoods in the ZIP table
    if page == PAGES[1]:
        opts = at.selectbox[0].options
        assert "★ example" in opts[0] and opts[0][0] in "🔴🟡🟢⚪⚫"            # examples first, tier icon prefix
        assert "Dos Ricco's" in opts[0] and "Skylake" in opts[1]                 # demo restaurants pinned first
        assert sum("★ example" in o for o in opts) <= 11                         # 4 demo + up to 7 automatic
        assert any("Ask Claude" in s.value for s in at.subheader)
        at.selectbox[0].set_value(at.selectbox[0].options[0]).run()                 # Dos Ricco's (closed)
        assert not at.exception
        infos = " ".join(i.value for i in at.info)
        assert "Estimated closure" in infos and "Out of Business on Sep 4, 2019" in infos
    if page == PAGES[2]:
        assert "plain text match" in text or "Atlas Search" in text
    if page == PAGES[3]:
        heads = [s.value for s in at.subheader]
        assert heads.index("🧠 Models") < heads.index("📈 Back-test (2017)")
        assert heads.index("🎯 Target") < heads.index("🏷️ Tiers")


def test_open_restaurant_from_search(app_env):
    at = AppTest.from_file(os.path.join(APP, "streamlit_app.py"), default_timeout=120)
    at.session_state["page"] = PAGES[2]
    at.run()
    btns = [b for b in at.button if b.label.startswith("Open restaurant")]
    assert btns
    btns[0].click().run()
    assert not at.exception and at.session_state["page"] == PAGES[1]
