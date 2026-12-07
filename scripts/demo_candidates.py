"""
demo_candidates.py: shortlist Chicago restaurants for the demo story "the model flagged it early, it closed, and the
city confirms it". DuckDB over local copies of gold tables (copy them first):

    mkdir -p ~/demo_cache && for t in restaurant_risk/model=lr_reviews_insp_chicago closure_validation/city=chicago; do
      mkdir -p ~/demo_cache/$t && gcloud storage cp -r "gs://<bucket>/gold/$t/*" ~/demo_cache/$t/; done
    python scripts/demo_candidates.py --cache ~/demo_cache --serving ~/serving_cache

Criteria: closed on Google before COVID (last review before 2020-03); At risk in at least one quarterly scoring month
13-24 months before the closure; 100+ reviews; city Out of Business record in the validation window; linked to
inspections. Two lists: (A) flagged in the validation/test years 2016-2017, where the label confirms the outcome;
(B) flagged from mid-2018 on, visible in the dashboard's 36-month history.
"""

import argparse
import os

import duckdb


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--cache", default="~/demo_cache")
    p.add_argument("--serving", default="~/serving_cache")
    p.add_argument("--n", type=int, default=10)
    a = p.parse_args()
    c, s = os.path.expanduser(a.cache), os.path.expanduser(a.serving)
    con = duckdb.connect()
    con.execute(f"CREATE VIEW risk AS SELECT * FROM read_parquet('{c}/restaurant_risk/model=lr_reviews_insp_chicago/**/*.parquet')")
    con.execute(f"CREATE VIEW cv AS SELECT * FROM read_parquet('{c}/closure_validation/city=chicago/*.parquet')")
    con.execute(f"CREATE VIEW cur AS SELECT * FROM read_parquet('{s}/restaurant_risk_current/*.parquet')")
    base = """
    WITH flagged AS (
      SELECT r.gmap_id, r.month, r.tier, 1 - r.risk_pct AS risk_percentile, r.split,
             date_diff('month', r.month, c.last_review_month) AS lead_months
      FROM risk r JOIN cur c USING (gmap_id)
      WHERE c.closed = 1 AND c.last_review_month < DATE '2020-03-01' AND r.tier = 'At risk'
    )
    SELECT c.name, c.zip, c.primary_category AS category, c.total_reviews AS reviews,
           min(f.month) AS first_at_risk, max(f.risk_percentile) AS max_pctile, count(*) AS at_risk_quarters,
           c.last_review_month AS closed_on_google, v.final_oob_date AS city_out_of_business, v.lag_months AS city_lag_m,
           max(f.lead_months) AS max_lead_months, c.gmap_id
    FROM flagged f JOIN cur c USING (gmap_id) JOIN cv v USING (gmap_id)
    WHERE f.lead_months BETWEEN 13 AND 24 AND c.total_reviews >= 100
      AND v.city_status = 'city closure in window' AND c.linked_to_inspections
      AND {period}
    GROUP BY ALL
    ORDER BY at_risk_quarters DESC, reviews DESC
    LIMIT {n}
    """
    # stricter list: what the dashboard shows (the LAST score) must also be At risk with a specific reason,
    # and the tier path shows whether the flag held until the closure
    strict = """
    WITH flagged AS (
      SELECT r.gmap_id, r.month, date_diff('month', r.month, c.last_review_month) AS lead_months
      FROM risk r JOIN cur c USING (gmap_id)
      WHERE c.closed = 1 AND c.last_review_month < DATE '2020-03-01' AND r.tier = 'At risk'
        AND r.month BETWEEN DATE '2015-01-01' AND DATE '2017-12-01'
    ), path AS (
      SELECT gmap_id, string_agg(strftime(month, '%y') || 'Q' || CAST((month(month) + 2) // 3 AS VARCHAR) || ':' ||
                                 CASE tier WHEN 'At risk' THEN 'R' WHEN 'OK' THEN 'o' ELSE 's' END, ' ' ORDER BY month) AS tier_path
      FROM risk WHERE month >= DATE '2015-07-01' GROUP BY gmap_id
    )
    SELECT c.name, c.zip, c.primary_category AS category, c.total_reviews AS reviews,
           min(f.month) AS first_at_risk, max(f.lead_months) AS lead_m, c.last_review_month AS closed,
           v.final_oob_date AS city_oob, v.lag_months AS lag, c.score_month AS last_score, c.tier AS last_tier,
           round(1 - c.risk_pct, 3) AS last_pctile, array_to_string(c.reasons, '; ') AS reasons,
           array_to_string(c.watch_signals, '; ') AS watch, p.tier_path, c.gmap_id
    FROM flagged f JOIN cur c USING (gmap_id) JOIN cv v USING (gmap_id) JOIN path p USING (gmap_id)
    WHERE f.lead_months BETWEEN 13 AND 24 AND c.total_reviews >= 100 AND c.linked_to_inspections
      AND v.city_status = 'city closure in window' AND v.lag_months BETWEEN 0 AND 12
      AND c.tier = 'At risk'
      AND NOT array_to_string(c.reasons, '; ') LIKE '%generic%'
    GROUP BY ALL ORDER BY reviews DESC LIMIT {n}
    """
    print("\n== STRICT: flagged 13-24 months ahead (2015-2017), LAST score also At risk with a specific reason, city confirms")
    import pandas as pd
    pd.set_option("display.max_colwidth", 80); pd.set_option("display.width", 250)
    out = con.execute(strict.format(n=a.n)).df()
    for _, r in out.iterrows():
        print(f"\n* {r['name']} ({r['zip']}, {r['category']}, {r['reviews']} reviews) gmap_id {r['gmap_id']}")
        print(f"  first At risk {r['first_at_risk']:%Y-%m} ({r['lead_m']} months before) · closed {r['closed']:%Y-%m} · "
              f"city OOB {r['city_oob']} (lag {r['lag']}) · last score {r['last_score']:%Y-%m} {r['last_tier']} {r['last_pctile']}")
        print(f"  reasons: {r['reasons']}\n  watch: {r['watch']}\n  path: {r['tier_path']}")
    if out.empty:
        print("  (none)")
    for title, period in [("A: flagged in 2016-2017 (validation / test years; label confirms the outcome)",
                           "f.month BETWEEN DATE '2016-01-01' AND DATE '2017-12-01'"),
                          ("B: flagged from mid-2018 (visible in the dashboard's 36-month history)",
                           "f.month >= DATE '2018-05-01'")]:
        print(f"\n== {title}")
        print(con.execute(base.format(period=period, n=a.n)).df().to_string(index=False))


if __name__ == "__main__":
    main()
