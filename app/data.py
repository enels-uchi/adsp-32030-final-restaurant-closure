"""
data.py: read-only access to the Atlas serving database for the dashboard.

Connection: MONGODB_URI (Cloud Run secret) or MONGODB_URI_READER (local .env), plus MONGODB_DB. Always the read-only
user. Tests set RC_APP_MOCK=1 and inject a mongomock database with set_db().
"""

import os
import re

import pandas as pd
import streamlit as st

from neighborhoods import neighborhood

_DB = None                                  # injected database (tests)
TIER_ICON = {"At risk": "🔴", "OK": "🟡", "Successful": "🟢", "Not scored": "⚪"}
TIER_COLOR = {"At risk": [184, 80, 66], "OK": [217, 164, 65], "Successful": [94, 140, 106], "Not scored": [169, 180, 190]}
TIERS = ["At risk", "OK", "Successful"]
LIST_FIELDS = ["_id", "name", "address", "zip", "latitude", "longitude", "primary_category", "category_group", "status",
               "closed", "tier", "tier_order", "risk_percentile", "score_month", "score_stale", "reasons",
               "watch_signals", "model_used", "linked_to_inspections", "avg_reviews_3m", "volume_vs_peers_pct",
               "volume_trend_6m", "avg_rating_3m", "rating_change_6m", "share_low_6m", "resp_rate_6m",
               "months_since_last_review", "first_review_month", "fail_rate_12m", "google_rating",
               "not_scored_reason", "price_level", "community_area"]
AREA_FIX = {"Ohare": "O'Hare", "Mckinley Park": "McKinley Park", "Lake View": "Lake View"}   # City names in upper case
AREA_LABEL, AREA_PLURAL = "Neighborhood", "Neighborhoods"     # set per run by area_labels()


def area_of(r) -> str:
    """Official community area when the loader added it; otherwise the main neighborhoods of the ZIP code."""
    ca = r.get("community_area") if hasattr(r, "get") else None
    if isinstance(ca, str) and ca:
        return AREA_FIX.get(ca, ca)
    return neighborhood(r.get("zip") if hasattr(r, "get") else None)


def area_labels(df: pd.DataFrame):
    if "community_area" in df.columns and df["community_area"].notna().any():
        return "Community area", "Community areas"
    return "Neighborhood (by ZIP)", "Neighborhoods (by ZIP)"


def set_db(db):
    global _DB
    _DB = db


@st.cache_resource(show_spinner=False)
def _client_db():
    mock = os.environ.get("RC_APP_MOCK_PICKLE")                 # tests: mongomock filled from a pickle of documents
    if mock:
        import pickle
        import mongomock
        mdb = mongomock.MongoClient().restaurant_closure
        for name, docs in pickle.load(open(mock, "rb")).items():
            if docs:
                mdb[name].insert_many(docs)
        return mdb
    import pymongo
    try:
        from dotenv import load_dotenv                       # local runs from the repo
        load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
    except ImportError:
        pass
    uri = os.environ.get("MONGODB_URI") or os.environ.get("MONGODB_URI_READER")
    if not uri:
        raise RuntimeError("Set MONGODB_URI (read-only connection string).")
    return pymongo.MongoClient(uri, serverSelectionTimeoutMS=15000)[os.environ.get("MONGODB_DB", "restaurant_closure")]


def db():
    return _DB if _DB is not None else _client_db()


@st.cache_data(ttl=3600, show_spinner="Loading restaurants…")
def restaurants() -> pd.DataFrame:
    """All Chicago restaurants without the embedded history (≈ 7k rows; small enough to filter in pandas)."""
    rows = list(db().restaurants.find({}, {f: 1 for f in LIST_FIELDS}))
    df = pd.DataFrame(rows)
    for c in LIST_FIELDS:
        if c not in df.columns:
            df[c] = None
    df["tier"] = df["tier"].fillna("Not scored")
    df["is_open"] = df["status"].eq("Open (Google)")
    df["area"] = [area_of(r) for r in df[["community_area", "zip"]].to_dict("records")]
    return df


def restaurant(gmap_id: str) -> dict:
    return db().restaurants.find_one({"_id": gmap_id}) or {}


def inspections(gmap_id: str) -> list:
    return list(db().inspections.find({"gmap_id": gmap_id}).sort("inspection_date", -1).limit(40))


def recent_reviews(gmap_id: str, n: int = 8) -> list:
    return list(db().reviews.find({"gmap_id": gmap_id}).sort("review_ts", -1).limit(n))


def search_reviews(query: str, limit: int = 30) -> tuple:
    """Atlas Search (index reviews_text, English stemming). Falls back to a plain text match where $search is not
    available (tests)."""
    pipe = [{"$search": {"index": "reviews_text", "text": {"query": query, "path": ["text", "resp_text"]},
                         "highlight": {"path": "text"}}},
            {"$limit": limit},
            {"$project": {"gmap_id": 1, "restaurant_name": 1, "restaurant_tier": 1, "rating": 1, "text": 1,
                          "review_ts": 1, "score": {"$meta": "searchScore"}}}]
    try:
        return list(db().reviews.aggregate(pipe)), "atlas_search"
    except Exception:
        words = [re.escape(w) for w in query.split() if w]
        rx = "|".join(words) or "."
        docs = list(db().reviews.find({"text": {"$regex": rx, "$options": "i"}}).limit(limit))
        return docs, "text_match"


@st.cache_data(ttl=3600, show_spinner=False)
def model_card() -> pd.DataFrame:
    return pd.DataFrame(list(db().model_card.find({}, {"_id": 0})))
