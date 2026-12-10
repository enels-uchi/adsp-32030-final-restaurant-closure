"""
run_duckdb.py: run the DuckDB queries (Q2, Q3, Q4 SQL side) on local copies of the gold and serving Parquet.

    # copy the inputs once (Cloud Shell)
    mkdir -p ~/query_cache/closure_validation ~/query_cache/predictions
    gcloud storage cp -r "gs://<bucket>/gold/closure_validation/city=chicago/*" ~/query_cache/closure_validation/
    gcloud storage cp -r "gs://<bucket>/gold/models/lr_reviews_insp_chicago/predictions/*" ~/query_cache/predictions/
    # ~/serving_cache already holds gold/serving (see scripts/load_atlas.py)

    python queries/run_duckdb.py --cache ~/query_cache --serving ~/serving_cache [--only q2,q3,q4]

Each .sql file reads views registered here, so the queries themselves stay plain SQL.
"""

import argparse
import os

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
QUERIES = {"q2": "q2_closure_validation.sql", "q3": "q3_decile_lift.sql", "q4": "q4_ask_it_twice.sql"}


def views(con, cache, serving):
    pq = lambda path: f"read_parquet('{path}/**/*.parquet', hive_partitioning = false)"
    con.execute(f"CREATE OR REPLACE VIEW closure_validation AS SELECT * FROM {pq(os.path.join(cache, 'closure_validation'))}")
    con.execute(f"CREATE OR REPLACE VIEW predictions AS SELECT * FROM {pq(os.path.join(cache, 'predictions'))}")
    con.execute(f"CREATE OR REPLACE VIEW restaurant_current AS SELECT * FROM {pq(os.path.join(serving, 'restaurant_risk_current'))}")
    con.execute(f"CREATE OR REPLACE VIEW inspection_history AS SELECT * FROM {pq(os.path.join(serving, 'inspection_history'))}")


def run(con, key):
    sql = open(os.path.join(HERE, QUERIES[key])).read()
    return con.execute(sql).df()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--cache", default="~/query_cache")
    p.add_argument("--serving", default="~/serving_cache")
    p.add_argument("--only", default="q2,q3,q4")
    a = p.parse_args()
    con = duckdb.connect()
    views(con, os.path.expanduser(a.cache), os.path.expanduser(a.serving))
    for key in [k.strip() for k in a.only.split(",")]:
        print(f"\n== {key}: {QUERIES[key]}")
        print(run(con, key).to_string(index=False))


if __name__ == "__main__":
    main()
