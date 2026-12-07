"""Tests for jobs/parse_raw.py on tiny synthetic records shaped like the real Google Local files.

    pytest -q tests/
"""
import gzip
import json
import os
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "jobs"))
import parse_raw as pr  # noqa: E402


META = [
    # same shape as the real first record (toy store, permanently closed)
    {"name": "The Toy House", "address": "The Toy House, 10 E Main St #105, East Dundee, IL 60118",
     "gmap_id": "g1", "description": None, "latitude": 42.09, "longitude": -88.27,
     "category": ["Toy store"], "avg_rating": 4.9, "num_of_reviews": 17, "price": None,
     "hours": [["Thursday", "10AM–8PM"]], "MISC": {"Payments": ["Debit cards"]},
     "state": "Permanently closed", "relative_results": ["x"], "url": "https://maps/x"},
    {"name": "Lou's Diner", "address": "Lou's Diner, 1 W Lake St, Chicago, IL 60601",
     "gmap_id": "g2", "latitude": 41.88, "longitude": -87.63, "category": ["Diner", "Breakfast restaurant"],
     "avg_rating": 4.1, "num_of_reviews": 200, "price": "$$", "state": "Closed ⋅ Opens 7AM"},
    {"name": "Taco Spot", "address": "Taco Spot, 5 S State St, Chicago, IL 60603-1234",
     "gmap_id": "g3", "category": ["Mexican restaurant"], "price": "$",
     "state": "Closes soon ⋅ 6PM ⋅ Opens 9AM Mon"},
    {"name": "Corner Bar", "address": "Corner Bar, 9 N Clark St, Chicago, IL 60602",
     "gmap_id": "g4", "category": ["Bar", "Sports bar"], "state": "Temporarily closed"},
    {"name": "Bob's Barber", "address": "Bob's Barber, Springfield, IL 62701",
     "gmap_id": "g5", "category": ["Barber shop"], "state": None},
    {"name": "Kitchen Depot", "address": "no city here",
     "gmap_id": "g6", "category": ["Restaurant supply store"], "state": "Open 24 hours"},
    {"name": "Phone Fix", "address": "Phone Fix, 2 W Lake St, Chicago, IL 60601",
     "gmap_id": "g7", "category": ["Cell phone store", "Mobile phone repair shop"], "state": "Open 24 hours"},
    {"name": "Pho 777", "address": "Pho 777, 3 W Argyle St, Chicago, IL 60640",
     "gmap_id": "g8", "category": ["Pho restaurant"], "state": "Open ⋅ Closes 9PM"},
    {"name": "Corner Grocery", "address": "Corner Grocery, 4 W Lake St, Chicago, IL 60601",
     "gmap_id": "g9", "category": ["Grocery store", "Deli"], "state": "Open ⋅ Closes 9PM"},
    {"name": "Lou's Diner (dup)", "address": "Lou's Diner, 1 W Lake St, Chicago, IL 60601",
     "gmap_id": "g2", "category": ["Diner"], "state": "Open ⋅ Closes 3PM"},
]

REVIEWS = [
    {"user_id": "u1", "name": "Real Person", "time": 1571842572977, "rating": 5, "text": "Great!",
     "pics": None, "resp": None, "gmap_id": "g1"},
    {"user_id": "u2", "name": "Another Person", "time": 1530143693720, "rating": 2, "text": None,
     "pics": [{"url": ["a"]}, {"url": ["b"]}], "resp": {"time": 1530200000000, "text": "Sorry!"},
     "gmap_id": "g2"},
    {"user_id": "u2", "name": "Another Person", "time": 1530143693720, "rating": 2, "text": None,
     "pics": [{"url": ["a"]}, {"url": ["b"]}], "resp": {"time": 1530200000000, "text": "Sorry!"},
     "gmap_id": "g2"},                                               # exact duplicate
    {"user_id": "u3", "name": "Third", "time": 1609459200000, "rating": 4, "text": "ok",
     "pics": None, "resp": None, "gmap_id": "g_missing"},            # orphan (no business row)
]
BAD_LINE = "{this is not json"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="session")
def files(tmp_path_factory):
    d = tmp_path_factory.mktemp("raw")
    meta, rev = d / "meta-Test.json.gz", d / "review-Test.json.gz"
    with gzip.open(meta, "wt") as f:
        f.write("\n".join(json.dumps(r) for r in META) + "\n")
    with gzip.open(rev, "wt") as f:
        f.write("\n".join([json.dumps(r) for r in REVIEWS] + [BAD_LINE]) + "\n")
    return str(meta), str(rev), d


def test_business(spark, files):
    raw = pr.read_json_parallel(spark, files[0], pr.META_SCHEMA, 2)
    b = {r.gmap_id: r for r in pr.transform_business(raw, "IL").collect()}

    assert len(b) == 9                                     # g2 duplicate dropped
    assert b["g1"].status == "permanently_closed"
    assert b["g2"].status == "open"                        # "Closed ⋅ Opens 7AM" is NOT closed
    assert b["g3"].status == "open"                        # "Closes soon ⋅ …"
    assert b["g4"].status == "temporarily_closed"
    assert b["g5"].status == "unknown"                     # null status
    assert b["g6"].status == "open"

    assert b["g1"].city == "East Dundee" and b["g1"].zip == "60118" and b["g1"].addr_state == "IL"
    assert b["g3"].zip == "60603"                          # ZIP+4 handled
    assert b["g6"].city is None                            # unparseable address -> null, not ""

    assert b["g2"].is_restaurant and b["g3"].is_restaurant and b["g4"].is_restaurant
    assert not b["g1"].is_restaurant                       # toy store
    assert not b["g5"].is_restaurant                       # "Barber shop" must not match \bbar\b
    assert not b["g6"].is_restaurant                       # restaurant SUPPLY store excluded
    assert not b["g7"].is_restaurant                       # "phone" must not match pho
    assert b["g8"].is_restaurant                           # "Pho restaurant" still matches
    assert not b["g9"].is_restaurant and b["g9"].serves_food   # grocery w/ secondary "Deli": primary rules

    assert b["g2"].price_level == 2 and b["g3"].price_level == 1 and b["g1"].price_level is None


def test_reviews(spark, files):
    raw = pr.read_json_parallel(spark, files[1], pr.REVIEW_SCHEMA, 2)
    assert raw.where("_corrupt_record IS NOT NULL").count() == 1      # the bad line is caught

    rows = pr.transform_reviews(raw, "IL", "test-salt").collect()
    assert len(rows) == 3                                              # duplicate dropped
    assert "name" not in rows[0].asDict() and "user_id" not in rows[0].asDict()

    r = {x.gmap_id: x for x in rows}
    # collect() returns naive datetimes in the local TZ; compare as epoch ms instead
    assert round(r["g1"].review_ts.timestamp() * 1000) == 1571842572977
    assert str(r["g1"].review_month) == "2019-10-01" and r["g1"].year == 2019
    assert r["g1"].n_pics == 0 and r["g1"].has_resp is False and r["g1"].text_len == 6
    assert r["g2"].n_pics == 2 and r["g2"].has_resp is True and r["g2"].resp_text == "Sorry!"
    assert r["g2"].text_len == 0
    assert len(r["g1"].review_key) == 32 and len(r["g1"].user_hash) == 16

    # salt changes the user hash but not the review key
    rows2 = {x.gmap_id: x for x in pr.transform_reviews(raw, "IL", "other-salt").collect()}
    assert rows2["g1"].user_hash != r["g1"].user_hash
    assert rows2["g1"].review_key == r["g1"].review_key


def test_end_to_end(files):
    meta, rev, d = files
    out = d / "silver"
    report_out = d / "validation"
    salt_file = d / "salt.txt"
    salt_file.write_text("test-salt\n")
    env = {k: v for k, v in os.environ.items() if k != "REVIEWER_SALT"}   # exercise --salt-file path
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "parse_raw.py"),
                          "--reviews", rev, "--meta", meta, "--state", "IL", "--out", str(out),
                          "--report-out", str(report_out),
                          "--partitions", "2", "--salt-file", str(salt_file)],
                         env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    rep = json.loads(res.stdout[res.stdout.index("{"):])
    assert rep["meta_lines"] == 10 and rep["business_rows"] == 9 and rep["business_duplicates_dropped"] == 1
    assert rep["review_lines"] == 5 and rep["review_corrupt"] == 1 and rep["review_rows"] == 3
    assert rep["review_duplicates_dropped"] == 1 and rep["orphan_reviews"] == 1
    assert rep["status_counts"] == {"open": 6, "permanently_closed": 1, "temporarily_closed": 1, "unknown": 1}
    assert rep["restaurants"] == 4 and rep["reviews_by_year"] == {"2018": 1, "2019": 1, "2021": 1}
    assert rep["business_nulls"]["state"] == 0                 # partition column kept when reading back
    assert (out / "business" / "state=IL").is_dir()
    assert (out / "reviews" / "state=IL" / "year=2019").is_dir()
    # report goes to --report-out, with the same content as printed
    written = "".join(p.read_text() for p in (report_out / "parse_IL").glob("part-*"))
    assert json.loads(written) == rep
    # a second state must not delete the first (dynamic partition overwrite)
    res = subprocess.run([sys.executable, os.path.join(HERE, "..", "jobs", "parse_raw.py"),
                          "--reviews", rev, "--meta", meta, "--state", "WI", "--out", str(out),
                          "--report-out", str(report_out), "--partitions", "2", "--salt-file", str(salt_file)],
                         env=env, capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    for t in ("business", "reviews"):
        assert (out / t / "state=IL").is_dir() and (out / t / "state=WI").is_dir(), t


def test_no_caching():
    """Memory must not grow with data size: the job never caches DataFrames (see design notes)."""
    src = open(os.path.join(HERE, "..", "jobs", "parse_raw.py")).read()
    assert ".cache()" not in src and ".persist(" not in src
