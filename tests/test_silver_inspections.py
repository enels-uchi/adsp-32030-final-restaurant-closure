"""Tests for jobs/silver_inspections.py: matching rules (plain Python) and the Spark job on a synthetic Chicago.

    pytest -q tests/test_silver_inspections.py
"""
import datetime as dt
import gzip
import json
import os
import random
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession, functions as F, types as T

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "jobs"))
import silver_inspections as si  # noqa: E402


# ---------------------------------------------------------------------------
# Plain-Python rules
# ---------------------------------------------------------------------------
def test_jaro_winkler_matches_duckdb():
    duckdb = pytest.importorskip("duckdb")
    rnd = random.Random(5)
    words = ["LOUSDINER", "LOUSDINERINC", "PHO777", "PHOENIXGRILL", "KUNGFUWOK", "KUNGFUWOKASIANFUSION",
             "SUSHIZEN", "SUSHITAKU", "HAROLDSCHICKEN71", "HAROLDSCHICKENSHACK", "A", "AB", "BA", "MARTHA", "MARHTA"]
    pairs = [(a, b) for a in words for b in words] + [
        ("".join(rnd.choice("ABCDE") for _ in range(rnd.randint(1, 12))),
         "".join(rnd.choice("ABCDE") for _ in range(rnd.randint(1, 12)))) for _ in range(300)]
    con = duckdb.connect()
    for a, b in pairs:
        ref = con.execute("SELECT jaro_winkler_similarity(?, ?)", [a, b]).fetchone()[0]
        assert abs(si.jaro_winkler(a, b) - ref) < 1e-9, (a, b, si.jaro_winkler(a, b), ref)


@pytest.mark.parametrize("a,b,lo,hi,rule", [
    ("Pho 777", "PHOENIX GRILL", 0.0, 0.84, "jaro_winkler"),          # short name inside a long one: no match
    ("KFC", "KFC", 1.0, 1.0, "exact"),
    ("Authentaco", "PICANTE'S AUTHENTACO", 1.0, 1.0, "containment"),
    ("Los Mangos", "LOS MANGOS NEVERIA Y FRUITERIA", 0.85, 1.0, None),
    ("Café Luna", "CAFE LUNA INC", 1.0, 1.0, "exact"),                # accents and INC removed
    ("The Dapper Doughnut", "LOOP JUICE", 0.0, 0.5, "jaro_winkler"),
    ("Dunkin'", "BASKIN ROBBINS/ DUNKIN DONUTS", 1.0, 1.0, "whole_word"),  # NEW
    ("Stanley's Kitchen & Tap", "STANLEY'S RESTAURANT", 1.0, 1.0, "whole_word"),  # RESTAURANT is filler
    ("Tacos Villa", "TAQUERIA VILLA", 0.9, 0.9, "distinctive_words"),  # NEW: only generic words differ
    ("Tacos", "TACOS EL GUERO", 0.0, 0.99, None),                      # generic word alone is not distinctive
    ("", "ANYTHING", 0.0, 0.0, "empty"),
])
def test_name_sim(a, b, lo, hi, rule):
    s, r = si.name_sim(a, b)
    assert lo <= s <= hi, (a, b, s, r)
    if rule:
        assert r == rule, (a, b, s, r)


def test_clean_google_name():
    assert si.clean_google_name("Si-Pie Pizzeria - Lake View East") == "Si-Pie Pizzeria"
    assert si.clean_google_name("Saigon Sisters (Northwestern Memorial)") == "Saigon Sisters"
    assert si.clean_google_name("Subway | N Clark St") == "Subway"
    assert si.clean_google_name("Garifuna Flava: A Taste of Belize") == "Garifuna Flava"
    assert si.clean_google_name("Si-Pie") == "Si-Pie"                  # hyphen inside a word is kept
    assert si.clean_google_name("(weird)") == "(weird)"                # never cleaned to empty


def test_cluster_names_deterministic():
    rows = [("COCO'S TACOS", 10, "2018-06-15"), ("ANTOJITOS DURANGO", 3, "2019-01-02"),
            ("COCOS TACOS", 1, "2016-01-01")]
    out = si.cluster_names(rows)
    assert out["COCO'S TACOS"] == out["COCOS TACOS"] == 0 and out["ANTOJITOS DURANGO"] == 1
    for _ in range(5):                                                   # input order never matters
        rows2 = rows[:]; random.shuffle(rows2)
        assert si.cluster_names(rows2) == out
    assert si.cluster_names([("SUBWAY 24379", 5, "2020-01-01"), ("SUBWAY", 2, "2019-01-01")]) == \
        {"SUBWAY 24379": 0, "SUBWAY": 0}                                  # small variants don't split
    # tie on count: the more recent name becomes cluster 0
    assert si.cluster_names([("ALPHA", 2, "2015-01-01"), ("OMEGA", 2, "2019-01-01")]) == {"OMEGA": 0, "ALPHA": 1}


# ---------------------------------------------------------------------------
# Synthetic Chicago
# ---------------------------------------------------------------------------
D = dt.date
IID = [9000]


def insp(lic, name, addr, d, result="Pass", kind="Canvass", ftype="Restaurant", lat=None, lon=None,
         viol=None, aka=None, iid=None):
    if iid is None:
        IID[0] += 1
        iid = IID[0]
    r = {"inspection_id": str(iid), "dba_name": name, "aka_name": aka or name, "license_": str(lic),
         "facility_type": ftype, "risk": "Risk 1 (High)", "address": addr, "city": "CHICAGO", "state": "IL",
         "zip": "60601", "inspection_date": f"{d}T00:00:00.000", "inspection_type": kind, "results": result,
         "violations": viol, "latitude": None if lat is None else str(lat), "longitude": None if lon is None else str(lon),
         "location": {"latitude": "x"}, ":@computed_region_x": "1"}
    return {k: v for k, v in r.items() if v is not None}


def g_row(gid, name, street, lat, lon, status="open", city="Chicago", cat="Restaurant"):
    addr = f"{name}, {street}, Chicago, IL 60601" if city else f"{name}, {street}"
    return (gid, name, addr, city, lat, lon, cat, True, status, "IL")


def visits(lic, name, addr, lat, lon, start, end, step=200, **kw):
    out, d = [], start
    while d <= end:
        out.append(insp(lic, name, addr, d, lat=lat, lon=lon, **kw)); d += dt.timedelta(days=step)
    return out


def chicago():
    """Each planted case sits at its own spot (0.01 deg apart), inspections ~10 m from the Google pin."""
    G, I, R = [], [], []
    def spot(i):
        return 41.80 + (i % 10) * 0.01, -87.75 + (i // 10) * 0.01
    def rv(gid, first, last):
        R.extend([(gid, dt.datetime(first.year, first.month, 15), D(first.year, first.month, 1)),
                  (gid, dt.datetime(last.year, last.month, 15), D(last.year, last.month, 1))])
    # 1 exact / containment at the same address
    la, lo = spot(1); G.append(g_row("g01", "Lou's Diner", "1600 W North Ave", la, lo)); rv("g01", D(2014, 1, 1), D(2021, 3, 1))
    I += visits(100, "LOU'S DINER INC", "1600 W NORTH AVE", la + 1e-4, lo, D(2014, 2, 1), D(2020, 6, 1))
    # 2 Google address without a direction
    la, lo = spot(2); G.append(g_row("g02", "Burger Barn", "225 Michigan Ave", la, lo)); rv("g02", D(2015, 1, 1), D(2021, 3, 1))
    I += visits(101, "BURGER BARN", "225 N MICHIGAN AVE", la + 1e-4, lo, D(2015, 2, 1), D(2020, 6, 1))
    # 3 number range written with spaces
    la, lo = spot(3); G.append(g_row("g03", "Prasino", "1846 W Division St", la, lo, status="permanently_closed"))
    rv("g03", D(2012, 1, 1), D(2018, 3, 1))
    I += visits(102, "PRASINO", "1836 - 1846 W DIVISION ST", la + 1e-4, lo, D(2012, 2, 1), D(2018, 1, 1))
    I.append(insp(102, "PRASINO", "1836 - 1846 W DIVISION ST", D(2018, 9, 1), result="Out of Business", lat=la, lon=lo))
    # 4 Google name suffix + whole words
    la, lo = spot(4); G.append(g_row("g04", "Si-Pie Pizzeria - Lake View East", "3477 N Broadway", la, lo))
    rv("g04", D(2016, 1, 1), D(2021, 3, 1))
    I += visits(103, "SI-PIE", "3477 N BROADWAY", la + 1e-4, lo, D(2016, 2, 1), D(2020, 6, 1))
    # 5 ownership change: old license closed, new license same name continues -> latest = new
    la, lo = spot(5); G.append(g_row("g05", "Golden Wok", "100 W Lake St", la, lo)); rv("g05", D(2012, 1, 1), D(2021, 3, 1))
    I += visits(200, "GOLDEN WOK", "100 W LAKE ST", la + 1e-4, lo, D(2012, 2, 1), D(2015, 1, 1))
    I.append(insp(200, "GOLDEN WOK", "100 W LAKE ST", D(2015, 3, 1), result="Out of Business", lat=la, lon=lo))
    I += visits(201, "GOLDEN WOK", "100 W LAKE ST", la + 1e-4, lo, D(2015, 4, 1), D(2020, 6, 1))
    # 6 license reused by a new business -> split into two establishments
    la, lo = spot(6); G.append(g_row("g06", "Coco's Tacos", "200 W Lake St", la, lo, status="permanently_closed"))
    rv("g06", D(2014, 1, 1), D(2018, 5, 1))
    I += visits(300, "COCO'S TACOS", "200 W LAKE ST", la + 1e-4, lo, D(2014, 2, 1), D(2018, 1, 1))
    I.append(insp(300, "COCO'S TACOS", "200 W LAKE ST", D(2018, 6, 15), result="Out of Business", lat=la, lon=lo))
    I += visits(300, "ANTOJITOS DURANGO", "200 W LAKE ST", la + 1e-4, lo, D(2018, 6, 27), D(2020, 1, 1))
    # 7 reopened after an "Out of Business", same name
    la, lo = spot(7)
    I.append(insp(400, "NANO SUSHI", "300 W LAKE ST", D(2014, 11, 12), result="Out of Business", lat=la, lon=lo))
    I.append(insp(400, "NANO SUSHI", "300 W LAKE ST", D(2015, 7, 23), lat=la, lon=lo))
    # 8 chain without a street number, linked only by proximity -> blocked, sent to review
    la, lo = spot(8); G.append(g_row("g08", "Subway | N Clark St", "N Clark St", la, lo)); rv("g08", D(2016, 1, 1), D(2021, 3, 1))
    I += visits(500, "SUBWAY 22222", "1427 W MONTROSE AVE", la + 2e-4, lo, D(2016, 2, 1), D(2020, 6, 1))
    for k in range(5):                                                   # 5 more Subways -> chain
        lb, lob = spot(40 + k)
        G.append(g_row(f"gs{k}", "Subway", f"{900 + k} W Madison St", lb, lob)); rv(f"gs{k}", D(2016, 1, 1), D(2021, 3, 1))
    # 9 same address and name but 4 km apart -> far, sent to review
    la, lo = spot(9); G.append(g_row("g09", "El Tecolote", "3519 W 26th St", la, lo)); rv("g09", D(2014, 1, 1), D(2021, 3, 1))
    I += visits(600, "EL TECOLOTE", "3519 W 26TH ST", la + 0.04, lo, D(2014, 2, 1), D(2020, 6, 1))
    # 10 name match, no time overlap
    la, lo = spot(10); G.append(g_row("g10", "Highball Lounge", "738 N Clark St", la, lo)); rv("g10", D(2019, 1, 1), D(2021, 3, 1))
    I += visits(700, "HIGHBALL LOUNGE", "738 N CLARK ST", la + 1e-4, lo, D(2010, 2, 1), D(2012, 1, 1))
    # 11 near miss at the same address
    la, lo = spot(11); G.append(g_row("g11", "Poppies Bakeshop", "2600 W 35th St", la, lo)); rv("g11", D(2015, 1, 1), D(2021, 3, 1))
    I += visits(800, "POPPIES DOUGH OUTLET", "2600 W 35TH ST", la + 1e-4, lo, D(2015, 2, 1), D(2020, 6, 1))
    # 12 unlinked, different name nearby -> catch-all
    la, lo = spot(12); G.append(g_row("g12", "Dante's pizzeria", "1936 W Chicago Ave", la, lo)); rv("g12", D(2015, 1, 1), D(2021, 3, 1))
    I += visits(900, "HIGH DIVE", "1936 W CHICAGO AVE", la + 1e-4, lo, D(2015, 2, 1), D(2020, 6, 1))
    # 13 no candidate at all
    la, lo = spot(13); G.append(g_row("g13", "Lonely Diner", "1 E Nowhere St", la, lo)); rv("g13", D(2015, 1, 1), D(2021, 3, 1))
    # 14 lettered avenues are different streets
    la, lo = spot(14); G.append(g_row("g14", "Avenue Grill L", "10000 S Avenue L", la, lo)); rv("g14", D(2015, 1, 1), D(2021, 3, 1))
    I += visits(1000, "AVENUE GRILL L", "10000 S AVENUE L", la + 1e-4, lo, D(2015, 2, 1), D(2020, 6, 1))
    I += visits(1001, "AVENUE GRILL L", "10000 S AVENUE M", la + 0.03, lo, D(2015, 2, 1), D(2020, 6, 1))
    # 15 unparsed Google city inside the Chicago box is kept; Evanston is out
    la, lo = spot(15); G.append(g_row("g15", "Big Venue Grill", "55 W Lake St", la, lo, city=None)); rv("g15", D(2015, 1, 1), D(2021, 3, 1))
    I += visits(1100, "BIG VENUE GRILL", "55 W LAKE ST", la + 1e-4, lo, D(2015, 2, 1), D(2020, 6, 1))
    G.append(("g16", "Suburb Cafe", "Suburb Cafe, 1 Main St, Evanston, IL 60201", "Evanston", 42.05, -87.68,
              "Cafe", True, "open", "IL")); rv("g16", D(2015, 1, 1), D(2021, 3, 1))
    # 16 duplicates, kinds, facility groups, a pick tie (two addresses, 2 inspections each -> most recent wins)
    la, lo = spot(16)
    I.append(insp(1200, "DUP PLACE", "1 W DUP ST", D(2016, 1, 5), result="Fail", viol="1. X", iid=50001, lat=la, lon=lo))
    I.append(insp(1200, "DUP PLACE", "1 W DUP ST", D(2016, 1, 5), result="Fail", viol="1. X", iid=50002, lat=la, lon=lo))
    I.append(insp(1200, "DUP PLACE", "1 W DUP ST", D(2016, 1, 5), result="Fail", viol="2. Y", iid=50003, lat=la, lon=lo))
    I.append(insp(1201, "TIE PLACE", "1 W OLD ST", D(2015, 1, 1), kind="Complaint", lat=la, lon=lo))
    I.append(insp(1201, "TIE PLACE", "1 W OLD ST", D(2015, 6, 1), kind="Short Form Complaint", lat=la, lon=lo))
    I.append(insp(1201, "TIE PLACE", "1 W NEW ST", D(2016, 1, 1), kind="Canvass Re-Inspection", lat=la, lon=lo))
    I.append(insp(1201, "TIE PLACE", "1 W NEW ST", D(2016, 6, 1), kind="Non-Inspection", ftype="Golden Diner", lat=la, lon=lo))
    I.append(insp(1202, "ST LOUIS DELI", "3800 N ST LOUIS AVE", D(2016, 6, 1), kind="License", ftype="TAVERN", lat=la, lon=lo))
    I.append(insp(0, "CHURCH EVENT", "5 W FAITH ST", D(2016, 6, 1), kind="Canvass", ftype="Special Event", lat=la, lon=lo))
    return G, I, R


BUS_SCHEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("gmap_id", T.StringType()), ("name", T.StringType()), ("address", T.StringType()), ("city", T.StringType()),
    ("latitude", T.DoubleType()), ("longitude", T.DoubleType()), ("primary_category", T.StringType()),
    ("is_restaurant", T.BooleanType()), ("status", T.StringType()), ("state", T.StringType())]])
REV_SCHEMA = T.StructType([T.StructField("gmap_id", T.StringType()), T.StructField("review_ts", T.TimestampType()),
                           T.StructField("review_month", T.DateType())])


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test_si")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 4)
         .config("spark.ui.enabled", "false").getOrCreate())
    # UDF workers import the job module (when run as a script, Spark ships the functions with it instead)
    s.sparkContext.addPyFile(os.path.join(HERE, "..", "jobs", "silver_inspections.py"))
    yield s
    s.stop()


@pytest.fixture(scope="module")
def world(spark, tmp_path_factory):
    G, I, R = chicago()
    d = tmp_path_factory.mktemp("si")
    bronze = d / "food_inspections_2026-11-29.json.gz"
    with gzip.open(bronze, "wt") as f:
        f.write("\n".join(json.dumps(r) for r in I) + "\n")
    silver = d / "silver"
    spark.createDataFrame(G, BUS_SCHEMA).write.partitionBy("state").parquet(str(silver / "business"))
    (spark.createDataFrame(R, REV_SCHEMA).withColumn("state", F.lit("IL")).withColumn("year", F.year("review_month"))
        .write.partitionBy("state", "year").parquet(str(silver / "reviews")))
    raw = si.read_bronze(spark, str(bronze))
    ins = si.clean_inspections(raw, "chicago")
    est = si.build_establishments(ins)
    bus = spark.read.parquet(str(silver / "business"))
    rev = spark.read.parquet(str(silver / "reviews")).select("gmap_id", "review_ts", "review_month")
    g = si.google_chicago(bus, rev)
    cand = si.candidates(g, est)
    links, review = si.build_links(cand, si.chain_keys(g, est))
    return dict(dir=d, bronze=bronze, silver=silver, n_raw=len(I), ins=ins, est=est, g=g, cand=cand,
                links=links, review=review)


def by(df, key):
    return {r[key]: r for r in df.collect()}


def test_clean_inspections(world):
    ins = by(world["ins"], "inspection_id")
    assert world["ins"].count() == world["n_raw"] - 1                   # one exact duplicate dropped
    assert 50001 in ins and 50002 not in ins and 50003 in ins            # lowest id kept; different violations kept
    kinds = {r.inspection_type: r.inspection_kind for r in world["ins"].collect()}
    assert kinds["Complaint"] == kinds["Short Form Complaint"] == "complaint_driven"
    assert kinds["Canvass Re-Inspection"] == "re_inspection" and kinds["Non-Inspection"] == "administrative"
    assert kinds["Canvass"] == "canvass" and kinds["License"] == "license"
    groups = {r.facility_norm: r.facility_group for r in world["ins"].collect()}
    assert groups["restaurant"] == "restaurant" and groups["golden diner"] == "other"
    assert groups["tavern"] == "other food service" and groups["special event"] == "other"
    assert all(r.city == "chicago" for r in world["ins"].collect())


def test_establishments(world):
    est = world["est"]
    e = {(r.base_key, r.dba_name): r for r in est.collect()}
    coco, anto = e[("300", "COCO'S TACOS")], e[("300", "ANTOJITOS DURANGO")]
    assert coco.estab_key != anto.estab_key and coco.n_names_in_license == 2         # license split on name change
    assert str(coco.final_oob_date) == "2018-06-15" and not coco.reopened_after_oob
    assert anto.final_oob_date is None
    nano = e[("400", "NANO SUSHI")]
    assert nano.reopened_after_oob and nano.final_oob_date is None                    # reopened -> not closed
    old, new = e[("200", "GOLDEN WOK")], e[("201", "GOLDEN WOK")]
    assert old.final_oob_date is not None and new.final_oob_date is None
    tie = e[("1201", "TIE PLACE")]
    assert tie.address == "1 W NEW ST" and tie.n_addresses == 2                       # tie -> most recent address
    assert e[("ADDR:5 W FAITH ST", "CHURCH EVENT")].estab_key.startswith("ADDR:")      # license 0 -> address key
    assert e[("1202", "ST LOUIS DELI")].street == "ST LOUIS"
    assert est.select("estab_key").distinct().count() == est.count()


def test_google_chicago_scope(world):
    ids = {r.gmap_id for r in world["g"].collect()}
    assert "g15" in ids and "g16" not in ids                            # unparsed city in box kept; Evanston out
    g = by(world["g"], "gmap_id")
    assert g["g04"].name_clean == "Si-Pie Pizzeria" and g["g02"].dir is None and g["g02"].street == "MICHIGAN"


def test_links(world):
    L = world["links"]
    cred = {r.gmap_id for r in L.where("credible").collect()}
    for gid in ["g01", "g02", "g03", "g04", "g05", "g06", "g14", "g15"]:
        assert gid in cred, gid
    for gid in ["g08", "g09", "g10", "g11", "g12", "g13"]:
        assert gid not in cred, gid
    latest = {r.gmap_id: r.estab_key for r in L.where("is_latest").collect()}
    assert latest["g05"].startswith("201-")                             # ownership change -> newest license
    assert latest["g06"].startswith("300-") and latest["g14"].startswith("1000-")
    assert L.where("is_latest").groupBy("gmap_id").count().where("count > 1").count() == 0
    rules = {r.gmap_id: r.sim_rule for r in L.where("is_latest").collect()}
    assert rules["g04"] in ("whole_word", "containment") and rules["g01"] in ("exact", "containment")


def test_review_candidates(world):
    rv = world["review"].collect()
    reasons = {}
    for r in rv:
        reasons.setdefault(r.gmap_id, set()).add(r.reason)
    assert "chain_no_street_number" in reasons["g08"]
    assert "name_match_far" in reasons["g09"]
    assert "name_match_no_overlap" in reasons["g10"]
    assert "near_miss_same_address" in reasons["g11"]
    assert "unlinked_best_candidates" in reasons["g12"]
    assert "g13" not in reasons                                          # no candidate -> nothing to review
    assert any("audit_sample" in v for v in reasons.values())
    pairs = [(r.gmap_id, r.estab_key) for r in rv]
    assert len(pairs) == len(set(pairs))                                 # one row per pair


def test_deterministic(spark, world):
    """Same input, different partitioning and row order -> identical outputs."""
    raw = si.read_bronze(spark, str(world["bronze"])).repartition(7).orderBy(F.rand(3))
    ins = si.clean_inspections(raw, "chicago")
    est = si.build_establishments(ins)
    cand = si.candidates(world["g"], est)
    links, review = si.build_links(cand, si.chain_keys(world["g"], est))
    norm = lambda df: sorted(tuple(str(v) for v in r) for r in df.collect())
    assert norm(est.drop("lat", "lon").select(sorted(est.drop("lat", "lon").columns))) == \
        norm(world["est"].drop("lat", "lon").select(sorted(world["est"].drop("lat", "lon").columns)))
    assert norm(links.drop("dist")) == norm(world["links"].drop("dist"))
    assert norm(review.drop("dist")) == norm(world["review"].drop("dist"))


def test_end_to_end(world):
    d, silver = world["dir"], world["silver"]
    other_city = silver / "food_inspections" / "city=milwaukee"
    other_city.mkdir(parents=True)
    (other_city / "keep.txt").write_text("other city partition must survive")
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "silver_inspections.py"),
                          "--inspections", str(world["bronze"]), "--silver", str(silver),
                          "--report-out", str(d / "validation"), "--partitions", "4"],
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    rep = json.loads(res.stdout[res.stdout.index("{"):])
    assert rep["checks_passed"], rep["checks"]
    assert rep["duplicates_dropped"] == 1 and rep["no_candidate_restaurants"] == 6   # g13 + 5 chain Subways
    assert rep["google_chicago_restaurants"] == 19                      # 14 planted (incl. g15) + 5 chain; g16 out
    assert rep["licenses_split_on_name_change"] == 1
    for t in ["food_inspections", "establishments", "inspection_estab", "restaurant_link", "link_review_candidates"]:
        assert (silver / t / "city=chicago").is_dir(), t
    assert (other_city / "keep.txt").exists()                           # dynamic overwrite left Milwaukee alone
    written = "".join(p.read_text() for p in (d / "validation" / "silver_inspections_chicago").glob("part-*"))
    assert json.loads(written) == rep


def test_merge_agent(spark, world):
    """Agent-accepted pairs (>= threshold) become 'agent' links; low confidence, rejections and audit pairs don't."""
    rv = {r.gmap_id: r for r in world["review"].where("reason <> 'audit_sample'").collect()}
    audit = world["review"].where("reason = 'audit_sample'").first()
    rows = [(rv["g11"].gmap_id, rv["g11"].estab_key, "near_miss_same_address", True, 0.9),      # added
            (rv["g08"].gmap_id, rv["g08"].estab_key, "chain_no_street_number", True, 0.95),     # added
            (rv["g12"].gmap_id, rv["g12"].estab_key, "unlinked_best_candidates", True, 0.6),    # low confidence
            (rv["g10"].gmap_id, rv["g10"].estab_key, "name_match_no_overlap", False, 0.9),      # rejected
            (audit.gmap_id, audit.estab_key, "audit_sample", True, 0.99),                       # audit only
            ("g99", "999-0", "near_miss_same_address", True, 0.9)]                              # not found
    agent = spark.createDataFrame(rows, "gmap_id string, estab_key string, reason string, same_business boolean, "
                                        "confidence double")
    links, stats = si.merge_agent(world["links"], world["cand"], agent, 0.75)
    used = {(r.gmap_id): r.used for r in stats.collect()}
    assert used["g11"] == used["g08"] == "added" and used["g12"] == "low_confidence"
    assert used["g10"] == "rejected" and used[audit.gmap_id] == "audit_only" and used["g99"] == "pair_not_found"
    L = {(r.gmap_id, r.estab_key): r for r in links.collect()}
    assert L[(rv["g11"].gmap_id, rv["g11"].estab_key)].method == "agent" and L[(rv["g11"].gmap_id, rv["g11"].estab_key)].credible
    assert (rv["g12"].gmap_id, rv["g12"].estab_key) not in L
    assert links.count() == world["links"].count() + 2                    # exactly the two accepted pairs added
    assert links.where("is_latest").groupBy("gmap_id").count().where("count > 1").count() == 0
    cred = {r.gmap_id for r in links.where("credible").collect()}
    assert "g11" in cred and "g08" in cred and "g12" not in cred


def test_neighborhood_words_are_not_distinctive():
    s, r = si.name_sim("Burger Bar Chicago Lincoln Park", "Lincoln Park Tap")
    assert s < si.NAME_MATCH, (s, r)                                       # spot check false positive, now rejected
