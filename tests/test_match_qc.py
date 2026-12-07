"""Tests for agents/match_qc/match_qc.py with the deterministic 'fake' backend (no model calls).

    pytest -q tests/test_match_qc.py
"""
import json
import os
import subprocess
import sys

import duckdb
import pandas as pd

HERE = os.path.dirname(__file__)
SCRIPT = os.path.join(HERE, "..", "agents", "match_qc", "match_qc.py")
sys.path.insert(0, os.path.join(HERE, "..", "agents", "match_qc"))
import match_qc as mq  # noqa: E402

PAIRS = [  # (gmap_id, estab_key, reason, google_name, insp_name, label)
    ("g1", "100-0", "near_miss_same_address", "Poppies Bakeshop", "POPPIES DOUGH OUTLET", "Y"),
    ("g2", "200-0", "unlinked_best_candidates", "Dante's pizzeria", "HIGH DIVE", "N"),
    ("g3", "300-0", "chain_no_street_number", "Subway", "SUBWAY 22222", "Y"),
    ("g4", "400-0", "audit_sample", "Lou's Diner", "LOU'S DINER INC", "Y"),
    ("g5", "500-1", "name_match_far", "El Tecolote", "EL TECOLOTE", "Y"),
] + [(f"x{i}", f"{900 + i}-0", "unlinked_best_candidates", f"Place {i}", f"OTHER {i}", "N") for i in range(7)]


def make_input(d):
    rows = [{"gmap_id": g, "estab_key": e, "reason": r, "method": "address", "sim": 0.7, "sim_rule": "jaro_winkler",
             "dist": 12.4, "name": gn, "g_street": "1 W Lake St", "primary_category": "Restaurant",
             "first_review_month": pd.Timestamp("2015-01-01"), "last_rev": pd.Timestamp("2021-03-01"),
             "dba_name": iname, "aka_name": None, "address": "1 W LAKE ST", "facility_group": "restaurant",
             "first_insp": pd.Timestamp("2015-02-01"), "last_insp": pd.Timestamp("2020-06-01")}
            for g, e, r, gn, iname, _ in PAIRS]
    inp = d / "in"; inp.mkdir()
    con = duckdb.connect(); con.register("t", pd.DataFrame(rows))
    con.execute(f"COPY t TO '{inp}/part-0.parquet' (FORMAT parquet)")
    labels = d / "labels.csv"
    pd.DataFrame([{"gmap_id": g, "estab_key": e, "same_business": lab} for g, e, _, _, _, lab in PAIRS]).to_csv(labels, index=False)
    return inp, labels


def run_script(d, inp, labels, extra=()):
    res = subprocess.run([sys.executable, SCRIPT, "--input", str(inp), "--out", str(d / "out"), "--backend", "fake",
                          "--batch-size", "5", "--labels", str(labels), "--cache", str(d / "cache.jsonl"), *extra],
                         capture_output=True, text=True)
    assert res.returncode == 0, res.stderr[-3000:]
    return res.stdout


def test_end_to_end_and_cache(tmp_path):
    inp, labels = make_input(tmp_path)
    out1 = run_script(tmp_path, inp, labels)
    assert "to send: 12" in out1 and "batch 3/3" in out1                 # 12 pairs in batches of 5
    res = duckdb.connect().execute(f"SELECT * FROM '{tmp_path}/out/link_review.parquet' ORDER BY gmap_id").df()
    assert len(res) == 12 and res.same_business.dtype == bool
    assert set(res.columns) >= {"same_business", "confidence", "agent_reason", "model", "prompt_version", "backend"}
    summary = json.load(open(tmp_path / "out" / "summary.json"))
    ev = summary["evaluation"]
    assert ev["labeled_pairs"] == 12 and 0 <= ev["agent_agreement"] <= 1
    assert abs(ev["rules_agreement"] - 9 / 12) < 1e-9                    # rules: only audit accepted -> 9 of 12 right
    out2 = run_script(tmp_path, inp, labels)                              # rerun: everything from the cache
    assert "to send: 0" in out2
    res2 = duckdb.connect().execute(f"SELECT * FROM '{tmp_path}/out/link_review.parquet' ORDER BY gmap_id").df()
    assert res2.drop(columns=["decided_at"]).equals(res.drop(columns=["decided_at"]))


def test_limit_and_only_labeled(tmp_path):
    inp, labels = make_input(tmp_path)
    out = run_script(tmp_path, inp, labels, ["--limit", "3"])
    assert "pairs: 3" in out


def test_agent_never_sees_rule_score_or_reason():
    p = {k: "x" for k in mq.PAIR_FIELDS}
    p.update({"sim": 0.83, "reason": "near_miss_same_address", "sim_rule": "jaro_winkler"})
    prompt = mq.batch_prompt([p])
    assert "0.83" not in prompt and "near_miss" not in prompt and "jaro" not in prompt


def test_prompt_version_tracks_skill_and_schema():
    v = mq.prompt_version()
    assert len(v) == 12 and v == mq.prompt_version()
