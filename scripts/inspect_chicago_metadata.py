"""inspect_chicago_metadata.py: read-only metadata check of the Chicago Data Portal datasets.

Uses the portal's official SODA API. No app token needed for this many requests (a few per dataset).

    python3 inspect_chicago_metadata.py                # default datasets
    python3 inspect_chicago_metadata.py ydr8-5enu      # one dataset
    python3 inspect_chicago_metadata.py r5kz-chrr 4ijn-s7e5 --values-only   # lat/long, value counts, sample only
"""
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

BASE = "https://data.cityofchicago.org"
DEFAULT = {
    "ydr8-5enu": "Building Permits",
    "r5kz-chrr": "Business Licenses",
    "4ijn-s7e5": "Food Inspections",
}
# columns worth a value count, if present
GROUP_HINTS = ("status", "result", "permit_type", "license_description", "facility_type", "application_type")


def get(path, params=None, tries=4):
    """GET with retry + backoff: the portal returns occasional 500/503 under load."""
    url = BASE + path + ("?" + urllib.parse.urlencode(params) if params else "")
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(url, timeout=120) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < tries:
                time.sleep(5 * attempt)
                continue
            raise


def safe(label, fn):
    """Run one query; print the error and carry on instead of stopping the dataset."""
    try:
        fn()
    except Exception as e:
        print(f"!! {label}: {type(e).__name__}: {e}")


def ts(x):
    return datetime.fromtimestamp(x, timezone.utc).strftime("%Y-%m-%d") if x else None


def inspect(ds_id, label, values_only=False):
    print("=" * 100)
    print(f"{label}  ({ds_id})")
    v = get(f"/api/views/{ds_id}.json")
    cols = [c for c in v.get("columns", []) if not c.get("fieldName", "").startswith(":")]
    if values_only:
        _rest(ds_id, cols, values_only)
        return
    print(f"name:           {v.get('name')}")
    print(f"category:       {v.get('category')}")
    print(f"attribution:    {v.get('attribution')}")
    print(f"license:        {(v.get('license') or {}).get('name')}")
    print(f"created:        {ts(v.get('createdAt'))}   rows updated: {ts(v.get('rowsUpdatedAt'))}")
    meta = (v.get("metadata") or {}).get("custom_fields") or {}
    if meta:
        print(f"custom fields:  {json.dumps(meta)[:600]}")
    desc = (v.get("description") or "").replace("\n", " ")
    print(f"description:    {desc[:900]}")

    print(f"\ncolumns ({len(cols)}):")
    for c in cols:
        print(f"  {c['fieldName']:<40} {c.get('dataTypeName', ''):<16} {c.get('name', '')}")
    _rest(ds_id, cols, values_only)


def _rest(ds_id, cols, values_only):
    def row_count():
        print(f"\nrow count (API): {get(f'/resource/{ds_id}.json', {'$select': 'count(*)'})[0]}")
    if not values_only:
        safe("row count", row_count)

    names = {c["fieldName"] for c in cols}
    if not values_only:
        # date ranges
        for c in cols:
            if c.get("dataTypeName") in ("calendar_date", "floating_timestamp"):
                f = c["fieldName"]
                safe(f"date range {f}", lambda f=f: print(
                    f"date range {f:<30} "
                    f"{get(f'/resource/{ds_id}.json', {'$select': f'min({f}) as lo, max({f}) as hi, count({f}) as n'})[0]}"))

    # lat/long presence
    for f in ("latitude", "longitude"):
        if f in names:
            safe(f"non-null {f}", lambda f=f: print(
                f"non-null {f:<12} {get(f'/resource/{ds_id}.json', {'$select': f'count({f}) as n'})[0]['n']}"))

    # value counts for status-like columns
    for c in cols:
        f = c["fieldName"]
        if any(h in f for h in GROUP_HINTS):
            def vc(f=f):
                r = get(f"/resource/{ds_id}.json",
                        {"$select": f"{f}, count(*) as n", "$group": f, "$order": "n DESC", "$limit": 25})
                print(f"\nvalue counts: {f} (top 25)")
                for row in r:
                    print(f"  {str(row.get(f)):<60} {row['n']}")
            safe(f"value counts {f}", vc)

    safe("sample row", lambda: print(
        "\nsample row:\n" + json.dumps(get(f"/resource/{ds_id}.json", {"$limit": 1})[0], indent=1)[:2500]))


if __name__ == "__main__":
    args = sys.argv[1:]
    values_only = "--values-only" in args  # skip header, columns, row count, date ranges
    ids = [a for a in args if not a.startswith("--")] or list(DEFAULT)
    for i in ids:
        try:
            inspect(i, DEFAULT.get(i, i), values_only)
        except Exception as e:  # keep going so one bad ID doesn't hide the others
            print(f"\n!! {i}: {type(e).__name__}: {e}")
