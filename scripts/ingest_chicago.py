"""ingest_chicago.py: pull a Chicago Data Portal dataset into a bronze file (newline-delimited JSON, gzipped).

Read-only calls to the portal's official SODA API. Rows are written exactly as the API returns them
(all values are strings; no filtering, no renaming). Cleaning happens later in Spark (silver).

    python3 ingest_chicago.py --dataset food_inspections --out-dir /tmp/rc_bronze

Writes:
    <out-dir>/<dataset>_<YYYY-MM-DD>.json.gz            one JSON object per line
    <out-dir>/<dataset>_<YYYY-MM-DD>.manifest.json      pull time, API counts, checks

Exit code 1 if a hard check fails (lines written != API count, or the count changed during the pull).
Then upload to bronze (dataset first, then city, Hive-style so Spark reads `city` as a column):
    gcloud storage cp <out-dir>/food_inspections_* gs://<bucket>/bronze/food_inspections/city=chicago/
"""
import argparse
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone

BASE = "https://data.cityofchicago.org"
DATASETS = {
    # name: (portal id, id column for the uniqueness check)
    "food_inspections": ("4ijn-s7e5", "inspection_id"),
    "business_licenses": ("r5kz-chrr", "id"),  # optional; not used by the pipeline
}


def http_get(path, params=None, tries=5):
    """GET JSON with retry + backoff (the portal returns occasional 500/503 under load)."""
    url = BASE + path + ("?" + urllib.parse.urlencode(params) if params else "")
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(url, timeout=300) as r:
                return json.load(r)
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as e:
            code = getattr(e, "code", None)
            if (code is None or code in (429, 500, 502, 503, 504)) and attempt < tries:
                wait = 10 * attempt
                print(f"   retry {attempt}/{tries - 1} after {type(e).__name__} {code or ''}, waiting {wait}s", flush=True)
                time.sleep(wait)
                continue
            raise


def api_count(ds_id, get=http_get):
    return int(get(f"/resource/{ds_id}.json", {"$select": "count(*) as n"})[0]["n"])


def pages(ds_id, page_size, get=http_get):
    """Yield pages of rows. Ordered by :id (the portal's internal row id, unique) so offset paging
    never skips or repeats a row, even if the dataset's own ID column has duplicates."""
    offset = 0
    while True:
        rows = get(f"/resource/{ds_id}.json",
                   {"$order": ":id", "$limit": page_size, "$offset": offset})
        if not rows:
            return
        yield offset, rows
        if len(rows) < page_size:
            return
        offset += page_size


def ingest(name, out_dir, page_size=50_000, get=http_get, today=None):
    ds_id, id_col = DATASETS[name]
    today = today or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    os.makedirs(out_dir, exist_ok=True)
    data_path = os.path.join(out_dir, f"{name}_{today}.json.gz")
    man_path = os.path.join(out_dir, f"{name}_{today}.manifest.json")

    started = datetime.now(timezone.utc)
    view = get(f"/api/views/{ds_id}.json")
    count_before = api_count(ds_id, get)
    print(f"{name} ({ds_id}): API count {count_before:,}. Writing {data_path}", flush=True)

    written, ids, keys = 0, Counter(), Counter()
    with gzip.open(data_path, "wt", encoding="utf-8") as f:
        for offset, rows in pages(ds_id, page_size, get):
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                ids[r.get(id_col)] += 1
                keys.update(r.keys())
            written += len(rows)
            print(f"   offset {offset:>9,}  +{len(rows):,}  total {written:,}", flush=True)

    count_after = api_count(ds_id, get)
    dup_ids = {k: v for k, v in ids.items() if v > 1}
    checks = {
        "lines_written": written,
        "api_count_before": count_before,
        "api_count_after": count_after,
        "count_stable_during_pull": count_before == count_after,
        "lines_equal_api_count": written == count_before,
        f"distinct_{id_col}": len(ids),
        f"duplicate_{id_col}_values": len(dup_ids),
        f"rows_in_duplicate_{id_col}": sum(dup_ids.values()),
        f"null_{id_col}": ids.get(None, 0),
        "fields_seen": dict(sorted(keys.items())),  # rows omit null fields, so counts = non-null per field
    }
    manifest = {
        "dataset": name,
        "portal_id": ds_id,
        "source": f"{BASE}/resource/{ds_id}.json",
        "dataset_rows_updated_at": datetime.fromtimestamp(view.get("rowsUpdatedAt", 0), timezone.utc).isoformat(),
        "pull_started_utc": started.isoformat(),
        "pull_finished_utc": datetime.now(timezone.utc).isoformat(),
        "page_size": page_size,
        "order": ":id",
        "file": os.path.basename(data_path),
        "file_bytes": os.path.getsize(data_path),
        "checks": checks,
    }
    with open(man_path, "w") as f:
        json.dump(manifest, f, indent=2)

    print(json.dumps({k: v for k, v in checks.items() if k != "fields_seen"}, indent=2))
    print(f"file bytes: {manifest['file_bytes']:,}\nmanifest: {man_path}")
    ok = checks["lines_equal_api_count"] and checks["count_stable_during_pull"]
    print("RESULT:", "PASS" if ok else "FAIL (see checks)")
    return ok, data_path, man_path


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--dataset", choices=sorted(DATASETS), default="food_inspections")
    p.add_argument("--out-dir", default="/tmp/rc_bronze")
    p.add_argument("--page-size", type=int, default=50_000)
    a = p.parse_args()
    ok, _, _ = ingest(a.dataset, a.out_dir, a.page_size)
    sys.exit(0 if ok else 1)
