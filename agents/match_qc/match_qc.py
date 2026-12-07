"""
match_qc.py: match QC agent. Claude reviews the uncertain Google <-> inspection link pairs from silver.

    python3 agents/match_qc/match_qc.py \
        --input  gs://<bucket>/silver/link_review_candidates/city=chicago \
        --out    gs://<bucket>/silver/link_review/city=chicago \
        [--backend claude-code|api] [--model claude-opus-5-5] [--batch-size 50] [--limit N] \
        [--labels agents/match_qc/label_sheet_50_filled_manual.csv] [--only-labeled]

What it does
- Reads the review candidates (one row per pair, with a reason code from the matching rules).
- Sends them to Claude in batches with fixed instructions (SKILL.md, next to this script) and a fixed output
  schema (schema.json). The agent sees names, addresses, distance, categories and dates; it does NOT see the
  rule score or the reason code, so it isn't anchored by the rules.
- Caches every decision by a hash of (prompt version, model, pair content): reruns only send new or changed pairs,
  so results are repeatable even though the model itself isn't deterministic.
- Writes one row per pair: same_business, confidence, reason, model, prompt version, run time.
- With --labels: compares the agent (and the rules) with the hand labels and prints the agreement.

Backends
- claude-code (default, POC): Claude Code in headless mode (`claude -p`) under the user's Claude login. Run from an
  empty working directory so no CLAUDE.md is picked up; no tools allowed; JSON schema enforced.
- api (production path): the Anthropic Messages API with ANTHROPIC_API_KEY from the environment (never a file in the
  repo), e.g. on a schedule with a service account. Same instructions, schema and cache.
- fake: deterministic stand-in for tests (no model call).

Controls: the agent only judges the pairs it is given; pass/fail decisions elsewhere in the pipeline stay with the
rules. Accepted links (same_business = true) are added to restaurant_link with method = 'agent' by the next
silver_inspections.py run.
"""

import argparse
import datetime as dt
import glob
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
SKILL = os.path.join(HERE, "SKILL.md")
SCHEMA = os.path.join(HERE, "schema.json")
PAIR_FIELDS = ["pair_id", "google_name", "google_street", "google_category", "google_reviews_first", "google_reviews_last",
               "insp_name", "insp_aka", "insp_address", "insp_facility", "insp_first", "insp_last", "distance_m", "found_by"]


def prompt_version() -> str:
    """Changes whenever the instructions or schema change, so cached decisions are invalidated."""
    h = hashlib.sha256()
    for p in (SKILL, SCHEMA):
        h.update(open(p, "rb").read())
    return h.hexdigest()[:12]


# ---------------------------------------------------------------------------
# I/O (local paths or gs:// via gcloud)
# ---------------------------------------------------------------------------
def fetch(path: str, workdir: str) -> str:
    if not path.startswith("gs://"):
        return path
    local = os.path.join(workdir, "in")
    os.makedirs(local, exist_ok=True)
    subprocess.run(["gcloud", "storage", "rsync", "-r", path, local, "-q"], check=True)
    return local


def push(local_dir: str, path: str):
    if path.startswith("gs://"):
        subprocess.run(["gcloud", "storage", "rsync", "-r", local_dir, path, "-q"], check=True)
    else:
        os.makedirs(path, exist_ok=True)
        for f in os.listdir(local_dir):
            shutil.copy(os.path.join(local_dir, f), os.path.join(path, f))


def load_pairs(local_input: str, labels: str = None, only_labeled: bool = False):
    con = duckdb.connect()
    files = glob.glob(os.path.join(local_input, "**", "*.parquet"), recursive=True)
    if not files:
        raise SystemExit(f"no parquet files under {local_input}")
    con.execute(f"CREATE TABLE c AS SELECT * FROM read_parquet({files!r})")
    where = ""
    if labels and only_labeled:
        con.execute(f"CREATE TABLE lab AS SELECT gmap_id, estab_key FROM read_csv_auto('{labels}', all_varchar=true)")
        where = "WHERE (gmap_id, estab_key) IN (SELECT gmap_id, estab_key FROM lab)"
    rows = con.execute(f"""
        SELECT gmap_id, estab_key, reason, method, sim, sim_rule,
               gmap_id || '|' || estab_key AS pair_id,
               name AS google_name, g_street AS google_street, primary_category AS google_category,
               strftime(first_review_month, '%Y-%m') AS google_reviews_first,
               strftime(last_rev, '%Y-%m') AS google_reviews_last,
               dba_name AS insp_name, aka_name AS insp_aka, address AS insp_address, facility_group AS insp_facility,
               strftime(first_insp, '%Y-%m') AS insp_first, strftime(last_insp, '%Y-%m') AS insp_last,
               CAST(round(dist) AS INTEGER) AS distance_m,
               CASE method WHEN 'address' THEN 'same address' ELSE 'nearby (within 75 m)' END AS found_by
        FROM c {where}
        ORDER BY gmap_id, estab_key""").fetchall()
    cols = [d[0] for d in con.description]
    return [dict(zip(cols, r)) for r in rows]


def pair_key(p: dict, model: str, version: str) -> str:
    payload = json.dumps({k: p[k] for k in PAIR_FIELDS}, sort_keys=True, default=str)
    return hashlib.sha256(f"{version}|{model}|{payload}".encode()).hexdigest()[:20]


# ---------------------------------------------------------------------------
# Backends: each takes a list of pair dicts and returns {pair_id: decision}
# ---------------------------------------------------------------------------
def batch_prompt(pairs: list) -> str:
    lines = [json.dumps({k: p[k] for k in PAIR_FIELDS}, default=str) for p in pairs]
    return ("Decide for each pair below whether the two records are the same business at the same location.\n"
            f"There are {len(pairs)} pairs, one JSON object per line:\n\n" + "\n".join(lines))


def parse_decisions(obj) -> dict:
    if isinstance(obj, str):
        obj = json.loads(obj)
    return {d["pair_id"]: d for d in obj["decisions"]}


def call_claude_code(pairs, model, timeout=600):
    """Headless Claude Code: empty working dir (no CLAUDE.md), no tools, fixed system prompt and schema."""
    schema = open(SCHEMA).read()
    with tempfile.TemporaryDirectory(prefix="match_qc_") as cwd:
        cmd = ["claude", "-p", batch_prompt(pairs), "--output-format", "json", "--model", model,
               "--system-prompt-file", SKILL, "--json-schema", schema, "--tools", ""]
        res = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(f"claude exited {res.returncode}: {res.stderr[-1500:] or res.stdout[-1500:]}")
    env = json.loads(res.stdout)
    if env.get("is_error"):
        raise RuntimeError(f"claude error: {env.get('result')}")
    out = env.get("structured_output") or env.get("result")
    meta = {"model_used": ",".join((env.get("modelUsage") or {}).keys()) or model,
            "list_cost_usd": env.get("total_cost_usd"), "duration_ms": env.get("duration_ms")}
    return parse_decisions(out), meta


def call_api(pairs, model, timeout=600):
    """Production path: Anthropic Messages API. Key from ANTHROPIC_API_KEY only (never stored in the repo)."""
    import anthropic  # pip install anthropic
    client = anthropic.Anthropic(timeout=timeout)
    schema = json.load(open(SCHEMA))
    msg = client.messages.create(
        model=model, max_tokens=8000, system=open(SKILL).read(),
        tools=[{"name": "record_decisions", "description": "Record one decision per pair.", "input_schema": schema}],
        tool_choice={"type": "tool", "name": "record_decisions"},
        messages=[{"role": "user", "content": batch_prompt(pairs)}])
    block = next(b for b in msg.content if b.type == "tool_use")
    return parse_decisions(block.input), {"model_used": msg.model, "list_cost_usd": None, "duration_ms": None}


def call_fake(pairs, model, timeout=0):
    """Deterministic stand-in for tests: same business if the first 4 letters of the names agree."""
    out = {}
    for p in pairs:
        a = "".join(ch for ch in (p["google_name"] or "").upper() if ch.isalnum())[:4]
        b = "".join(ch for ch in (p["insp_aka"] or p["insp_name"] or "").upper() if ch.isalnum())[:4]
        out[p["pair_id"]] = {"pair_id": p["pair_id"], "same_business": a == b, "confidence": 0.9, "reason": "fake"}
    return out, {"model_used": "fake", "list_cost_usd": 0, "duration_ms": 0}


BACKENDS = {"claude-code": call_claude_code, "api": call_api, "fake": call_fake}


# ---------------------------------------------------------------------------
# Run
# ---------------------------------------------------------------------------
def run(pairs, backend, model, batch_size, cache_path, retries=2, log=print):
    version = prompt_version()
    cache = {}
    if os.path.exists(cache_path):
        for line in open(cache_path):
            d = json.loads(line)
            cache[d["cache_key"]] = d
    todo = [p for p in pairs if pair_key(p, model, version) not in cache]
    log(f"pairs: {len(pairs)} | cached: {len(pairs) - len(todo)} | to send: {len(todo)} | prompt {version} | {model}")
    call = BACKENDS[backend]
    with open(cache_path, "a") as fh:
        for i in range(0, len(todo), batch_size):
            batch = todo[i:i + batch_size]
            for attempt in range(retries + 1):
                try:
                    got, meta = call(batch, model)
                    missing = [p["pair_id"] for p in batch if p["pair_id"] not in got]
                    if missing:
                        raise RuntimeError(f"{len(missing)} pairs missing from the answer")
                    break
                except Exception as e:  # noqa: BLE001 - retry any backend failure, then stop
                    if attempt == retries:
                        raise
                    log(f"  batch {i // batch_size + 1}: {e}; retrying")
                    time.sleep(5 * (attempt + 1))
            now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
            for p in batch:
                d = got[p["pair_id"]]
                rec = {"cache_key": pair_key(p, model, version), "pair_id": p["pair_id"],
                       "same_business": bool(d["same_business"]), "confidence": float(d["confidence"]),
                       "agent_reason": d["reason"], "model": meta["model_used"], "prompt_version": version,
                       "backend": backend, "decided_at": now}
                cache[rec["cache_key"]] = rec
                fh.write(json.dumps(rec) + "\n")
            log(f"  batch {i // batch_size + 1}/{-(-len(todo) // batch_size)}: {len(batch)} pairs"
                f" ({meta.get('duration_ms')} ms, list-price ${meta.get('list_cost_usd')})")
    return [{**p, **cache[pair_key(p, model, version)]} for p in pairs]


def evaluate(results, labels_csv, log=print):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE lab AS SELECT gmap_id, estab_key, upper(trim(same_business)) AS label "
                f"FROM read_csv_auto('{labels_csv}', all_varchar=true)")
    con.register("res", __import__("pandas").DataFrame(results))
    t = con.execute("""
        SELECT r.reason, l.label, r.same_business AS agent, (r.reason = 'audit_sample') AS rule
        FROM res r JOIN lab l USING (gmap_id, estab_key) WHERE l.label IN ('Y', 'N')""").df()
    if t.empty:
        log("no labeled pairs in this run"); return {}
    t["truth"] = t.label == "Y"
    out = {"labeled_pairs": int(len(t)),
           "agent_agreement": float((t.agent == t.truth).mean()),
           "rules_agreement": float((t.rule == t.truth).mean()),
           "agent_precision": float(t[t.agent].truth.mean()) if t.agent.any() else None,
           "agent_recall": float(t[t.truth].agent.mean()) if t.truth.any() else None,
           "by_reason": {r: {"n": int(len(g)), "agent_agree": float((g.agent == g.truth).mean())}
                         for r, g in t.groupby("reason")}}
    log(json.dumps(out, indent=2))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="link_review_candidates for one city (local dir or gs://)")
    ap.add_argument("--out", required=True, help="output dir for link_review (local dir or gs://)")
    ap.add_argument("--backend", choices=sorted(BACKENDS), default="claude-code")
    ap.add_argument("--model", default="claude-opus-5-5")
    ap.add_argument("--batch-size", type=int, default=50)
    ap.add_argument("--limit", type=int, help="only the first N pairs (test runs)")
    ap.add_argument("--labels", help="hand-labelled CSV (gmap_id, estab_key, same_business Y/N) to evaluate against")
    ap.add_argument("--only-labeled", action="store_true", help="send only the pairs that appear in --labels")
    ap.add_argument("--cache", default=os.path.expanduser("~/.match_qc_cache.jsonl"))
    a = ap.parse_args()

    with tempfile.TemporaryDirectory(prefix="match_qc_io_") as work:
        if a.cache.startswith("gs://"):
            raise SystemExit("--cache must be a local file")
        pairs = load_pairs(fetch(a.input, work), a.labels, a.only_labeled)
        if a.limit:
            pairs = pairs[:a.limit]
        results = run(pairs, a.backend, a.model, a.batch_size, a.cache)
        out_dir = os.path.join(work, "out"); os.makedirs(out_dir)
        con = duckdb.connect()
        con.register("r", __import__("pandas").DataFrame(results))
        con.execute(f"""COPY (SELECT gmap_id, estab_key, reason, method, sim, sim_rule, same_business, confidence,
                                     agent_reason, model, prompt_version, backend, decided_at
                              FROM r ORDER BY gmap_id, estab_key)
                        TO '{out_dir}/link_review.parquet' (FORMAT parquet, COMPRESSION zstd)""")
        summary = {"pairs": len(results), "accepted": sum(r["same_business"] for r in results),
                   "by_reason": {}, "prompt_version": prompt_version(), "model": a.model, "backend": a.backend}
        for r in results:
            s = summary["by_reason"].setdefault(r["reason"], {"pairs": 0, "accepted": 0})
            s["pairs"] += 1; s["accepted"] += int(r["same_business"])
        if a.labels:
            summary["evaluation"] = evaluate(results, a.labels)
        json.dump(summary, open(os.path.join(out_dir, "summary.json"), "w"), indent=2)
        print(json.dumps({k: v for k, v in summary.items() if k != "evaluation"}, indent=2))
        push(out_dir, a.out)
        print(f"wrote {len(results)} decisions to {a.out}")


if __name__ == "__main__":
    sys.exit(main())
