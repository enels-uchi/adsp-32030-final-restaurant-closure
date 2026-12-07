"""
load_atlas.py: load the Chicago serving tables (gold/serving) into MongoDB Atlas.

    mkdir -p ~/serving_cache && gcloud storage cp -r "gs://<bucket>/gold/serving/*" ~/serving_cache/   # once per refresh
    python scripts/load_atlas.py --serving ~/serving_cache [--reviews-months 12] [--inspections-since 2016-01-01] \
        [--max-mb 450] [--dry-run]

Connection: MONGODB_URI_LOADER and MONGODB_DB from .env (see .env.example; never committed). The read-only user
(MONGODB_URI_READER) is for the MCP server and the dashboard.

Collections (each reload replaces their documents; collections and their search indexes are kept):
- restaurants   one document per Chicago restaurant (_id = gmap_id): identity, GeoJSON location, latest score and tier
                (or "Not scored" + reason), reasons, key features, last inspection summary, city closure status, and the
                last 36 months embedded as `history` (reviews, rating, quarterly score / tier).
- inspections   one document per inspection of a linked restaurant (since --inspections-since, up to April 2021),
                violations embedded.
- reviews       recent reviews with text or an owner response (last --reviews-months), with the restaurant name and
                tier copied in so search results can be shown directly. Reviewer ids are salted hashes; no names.
- areas         one document per ZIP code.
- model_card    models, ROC-AUC, tier definitions, back-test rates, feature descriptions, caveats, City disclaimer.

The full tables stay in GCS; the windows above keep the database well under the 512 MB free-tier limit, which counts
documents and indexes. The script estimates the size (BSON) before writing and stops above --max-mb.
"""

import argparse
import datetime as dt
import json
import math
import os
import sys

import pandas as pd

DATA_END = pd.Timestamp("2021-04-01")
# scores older than this for OPEN restaurants: the restaurant stopped getting reviews (scores are quarterly, so
# January 2021 is the normal last score for a restaurant last reviewed in Feb / Mar 2021)
STALE_BEFORE = dt.datetime(2021, 1, 1)
AFTER_END_COLS = ["inspections_after_data_end", "latest_inspection_on_record", "latest_inspection_result"]
GENERIC_CAT = {"Restaurants close more often than average":
               "listings in Google's generic 'Restaurant' category close more often than average",
               "Restaurants close less often than average":
               "listings in Google's generic 'Restaurant' category close less often than average"}
NEUTRAL = {"At risk": "several small signals add up; no single factor stands out",
           "OK": "close to a typical restaurant; no single factor stands out",
           "Successful": "no warning signals; overall profile like lower-risk restaurants"}
COLLECTIONS = ["restaurants", "inspections", "reviews", "areas", "model_card"]
INDEXES = {
    "restaurants": [([("tier_order", 1), ("risk_pct", 1)], {}), ([("status", 1)], {}), ([("zip", 1)], {}),
                    ([("model_used", 1)], {}), ([("location", "2dsphere")], {})],
    "inspections": [([("gmap_id", 1), ("inspection_date", -1)], {}), ([("tags", 1)], {}), ([("results", 1)], {})],
    "reviews": [([("gmap_id", 1), ("review_ts", -1)], {}), ([("rating", 1)], {})],
    "areas": [([("share_open_at_risk", -1)], {})],
}


# ---------------------------------------------------------------------------
# Values -> BSON-friendly Python
# ---------------------------------------------------------------------------
def clean(v):
    """NaN/NaT -> None, numpy / pandas scalars -> Python, dates -> datetime, arrays and structs recursively."""
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, dict):
        return {k: clean(x) for k, x in v.items()}
    if hasattr(v, "tolist") and not isinstance(v, (str, bytes)) and getattr(v, "ndim", 0) > 0:
        return [clean(x) for x in v.tolist()]
    if isinstance(v, (list, tuple)):
        return [clean(x) for x in v]
    if isinstance(v, pd.Timestamp):
        return None if pd.isna(v) else v.to_pydatetime().replace(tzinfo=None)
    if isinstance(v, dt.datetime):
        return v.replace(tzinfo=None)
    if isinstance(v, dt.date):
        return dt.datetime(v.year, v.month, v.day)
    if hasattr(v, "item"):                                   # numpy scalar
        v = v.item()
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


def records(df):
    return [{k: clean(v) for k, v in r.items()} for r in df.to_dict("records")]


def read(serving, name):
    return pd.read_parquet(os.path.join(serving, name))


# ---------------------------------------------------------------------------
# Documents
# ---------------------------------------------------------------------------
def load_community_areas(path):
    """City of Chicago community-area boundaries (GeoJSON, data portal dataset igwz-8jzy) ->
    [(name, (minx, miny, maxx, maxy), [polygon rings ...])]."""
    gj = json.load(open(os.path.expanduser(path)))
    out = []
    for f in gj["features"]:
        props = {k.lower(): v for k, v in (f.get("properties") or {}).items()}
        name = str(props.get("community") or props.get("name") or props.get("community_area") or "").title()
        g = f.get("geometry") or {}
        polys = g["coordinates"] if g.get("type") == "MultiPolygon" else [g.get("coordinates") or []]
        xs = [pt[0] for poly in polys for ring in poly for pt in ring]
        ys = [pt[1] for poly in polys for ring in poly for pt in ring]
        if name and xs:
            out.append((name, (min(xs), min(ys), max(xs), max(ys)), polys))
    return out


def _in_ring(x, y, ring):
    inside, j = False, len(ring) - 1
    for i in range(len(ring)):
        xi, yi, xj, yj = ring[i][0], ring[i][1], ring[j][0], ring[j][1]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / ((yj - yi) or 1e-15) + xi:
            inside = not inside
        j = i
    return inside


def community_area(lon, lat, areas):
    """Name of the community area containing the point (outer ring in, holes out), or None."""
    if lon is None or lat is None:
        return None
    for name, (x0, y0, x1, y1), polys in areas:
        if not (x0 <= lon <= x1 and y0 <= lat <= y1):
            continue
        for poly in polys:
            if poly and _in_ring(lon, lat, poly[0]) and not any(_in_ring(lon, lat, h) for h in poly[1:]):
                return name
    return None


def restaurant_docs(cur, hist, history_months=36, areas=None):
    start = DATA_END - pd.DateOffset(months=history_months - 1)
    hist = hist[(pd.to_datetime(hist["month"]) >= start)].sort_values(["gmap_id", "month"])
    keep = ["month", "n_reviews", "avg_rating", "share_low", "resp_rate", "prob", "risk_pct", "tier"]
    by = {g: records(h[keep]) for g, h in hist.groupby("gmap_id")}
    cur = cur.drop(columns=[c for c in AFTER_END_COLS if c in cur.columns])
    docs = []
    for r in records(cur):
        g = r["gmap_id"]
        r["_id"] = g
        if r.get("latitude") is not None and r.get("longitude") is not None:
            r["location"] = {"type": "Point", "coordinates": [r["longitude"], r["latitude"]]}
        r["history"] = by.get(g, [])
        if areas:
            r["community_area"] = community_area(r.get("longitude"), r.get("latitude"), areas)
        for k in ("reasons", "risk_factors", "strengths"):              # Google's generic "Restaurant" category
            if r.get(k):
                r[k] = [GENERIC_CAT.get(x, x) for x in r[k]]
        sm = r.get("score_month")
        r["score_stale"] = bool(r.get("closed") == 0 and sm is not None and sm < STALE_BEFORE)
        if r["score_stale"]:                                            # open, but no reviews for months
            last = r.get("last_review_month")
            sig = f"no reviews since {last:%b %Y}" if last else "no recent reviews"
            r["watch_signals"] = [sig] + [x for x in (r.get("watch_signals") or []) if x != sig]
        if r.get("prob") is not None and not r.get("reasons"):          # nothing material and statable
            r["reasons"] = r.get("watch_signals") or [NEUTRAL.get(r.get("tier"), "no single factor stands out")]
        docs.append(r)
    return docs


def inspection_docs(ih, since):
    """Inspections from `since` up to the data end only: the app shows one timeline (as of April 2021, like the
    scores). Later city inspections stay in GCS (gold/serving/inspection_history) for analysis."""
    d8 = pd.to_datetime(ih["inspection_date"])
    ih = ih[(d8 >= pd.Timestamp(since)) & (d8 <= DATA_END)].drop(columns=["after_data_end"], errors="ignore")
    docs = records(ih)
    for d in docs:
        d["_id"] = f"{d['gmap_id']}:{d['inspection_id']}"   # an inspection can be linked to more than one listing
    return docs


def review_docs(rv, cur, months):
    start = DATA_END - pd.DateOffset(months=months - 1)
    rv = rv[pd.to_datetime(rv["review_month"]) >= start]
    info = cur[["gmap_id", "name", "tier", "status"]].rename(columns={"name": "restaurant_name",
                                                                      "tier": "restaurant_tier",
                                                                      "status": "restaurant_status"})
    docs = records(rv.merge(info, on="gmap_id", how="left"))
    for d in docs:
        d["_id"] = d.pop("review_key")
    return docs


def area_docs(ar):
    docs = records(ar)
    for d in docs:
        d["_id"] = d["zip"]
    return docs


def card_docs(mc):
    docs = records(mc)
    for d in docs:
        d["_id"] = f"{d['section']}:{d['item']}"
        if d.get("value"):
            try:
                d["value"] = json.loads(d["value"])
            except (TypeError, ValueError):
                pass
    return docs


def build_all(serving, reviews_months, inspections_since, history_months=36, community_areas=None):
    cur = read(serving, "restaurant_risk_current")
    areas = load_community_areas(community_areas) if community_areas else None
    return {
        "restaurants": restaurant_docs(cur, read(serving, "restaurant_risk_history"), history_months, areas),
        "inspections": inspection_docs(read(serving, "inspection_history"), inspections_since),
        "reviews": review_docs(read(serving, "recent_reviews"), cur, reviews_months),
        "areas": area_docs(read(serving, "area_summary")),
        "model_card": card_docs(read(serving, "model_card")),
    }


def bson_mb(docs):
    import bson
    return sum(len(bson.encode(d)) for d in docs) / 1e6


# ---------------------------------------------------------------------------
def load(db, docs_by_coll, batch=1000):
    """Replace the documents of each collection. Collections are emptied, not dropped: dropping a collection also
    deletes its Atlas Search indexes (e.g. reviews_text), which would then have to be recreated after every reload."""
    out = {}
    for name in COLLECTIONS:
        docs = docs_by_coll[name]
        coll = db[name]
        coll.delete_many({})
        for i in range(0, len(docs), batch):
            coll.insert_many(docs[i:i + batch], ordered=False)
        for keys, opts in INDEXES.get(name, []):
            coll.create_index(keys, **opts)
        out[name] = coll.count_documents({})
    return out


def db_stats(db):
    try:
        s = db.command("dbStats")
        return {"data_mb": round(s.get("dataSize", 0) / 1e6, 1), "storage_mb": round(s.get("storageSize", 0) / 1e6, 1),
                "index_mb": round(s.get("indexSize", 0) / 1e6, 1)}
    except Exception as e:                                    # not available on every backend (e.g. tests)
        return {"error": str(e)[:200]}


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--serving", required=True, help="local copy of gold/serving (gcloud storage cp -r ...)")
    p.add_argument("--reviews-months", type=int, default=12)
    p.add_argument("--inspections-since", default="2016-01-01")
    p.add_argument("--history-months", type=int, default=36)
    p.add_argument("--max-mb", type=float, default=450.0, help="stop if the estimated size (BSON) is above this")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--community-areas", help="GeoJSON of Chicago community areas (data portal igwz-8jzy); adds "
                                             "community_area to each restaurant")
    p.add_argument("--dry-run", action="store_true", help="build documents and report sizes; write nothing")
    a = p.parse_args(argv)
    docs = build_all(os.path.expanduser(a.serving), a.reviews_months, a.inspections_since, a.history_months,
                     a.community_areas)
    sizes = {k: bson_mb(v) for k, v in docs.items()}
    est = {k: {"docs": len(v), "bson_mb": round(sizes[k], 1)} for k, v in docs.items()}
    raw_total = sum(sizes.values())
    total = round(raw_total, 1)
    with_area = sum(1 for d in docs["restaurants"] if d.get("community_area"))
    report = {"estimate": est, "estimated_total_mb": total,
              "community_area_matched": f"{with_area} of {len(docs['restaurants'])}" if a.community_areas else None,
              "windows": {
        "reviews_months": a.reviews_months, "inspections_since": a.inspections_since, "history_months": a.history_months}}
    if raw_total > a.max_mb:
        report["stopped"] = f"estimated {total} MB > --max-mb {a.max_mb}; shorten the windows"
        print(json.dumps(report, indent=2)); sys.exit(1)
    if not a.dry_run:
        from dotenv import load_dotenv
        import pymongo
        load_dotenv(a.env_file)
        client = pymongo.MongoClient(os.environ["MONGODB_URI_LOADER"], serverSelectionTimeoutMS=15000)
        db = client[os.environ.get("MONGODB_DB", "restaurant_closure")]
        report["loaded"] = load(db, docs)
        report["db_stats"] = db_stats(db)
        report["checks"] = {f"{k}_count_matches": report["loaded"][k] == est[k]["docs"] for k in COLLECTIONS}
        report["checks_passed"] = all(report["checks"].values())
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
