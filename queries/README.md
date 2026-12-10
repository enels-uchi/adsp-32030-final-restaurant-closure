# Queries

Six queries over the pipeline's tables, on three engines: Spark SQL (Dataproc), DuckDB (Parquet), and MongoDB (Atlas,
read-only). Three are shown in the recording (Q1, Q4, Q5).

| # | Engine | Question | File | Result | Checked against |
|---|---|---|---|---|---|
| Q1 | Spark SQL | Rolling 3/6/12-month review windows and peer-relative volume per restaurant-quarter | `q1_rolling_windows.sql` | ~1.79M restaurant-quarters, 5 states | Same rows and values as `jobs/gold_model_table.py` (`run_q1_spark.py` compares them; `tests/test_queries.py`) |
| Q2 | DuckDB SQL | Do Google closures show up in the city's "Out of Business" record? | `q2_closure_validation.sql` | 947 of 1,294 confirmed (73%), median lag 4 months; 3.1% of open restaurants contradicted | Recomputed from raw dates; compared row by row with the Spark `city_status` (0 disagreements) |
| Q3 | DuckDB SQL | Closure rate per score decile on the validation year: where do the tier cut-offs go? | `q3_decile_lift.sql` | Decile 1 lift 2.8, decile 2 1.8: top 20% closes at 2.3x the average | `jobs/score_distribution.py` report |
| Q4 | MQL + SQL | Ask it twice: open At risk restaurants with a failed inspection in the 12 months to April 2021 | `q4_ask_it_twice.mongodb.js`, `q4_ask_it_twice.sql` | 187 restaurants, 228 failed inspections (of 994 open At risk) | MongoDB on Atlas = DuckDB on the serving Parquet |
| Q5 | Atlas Search + `$lookup` | Reviews that mention pests vs the city's pest violations, by tier | `q5_pest_reviews_search.mongodb.js` | 127 matching reviews; Claude removed 38 false hits; 14 At risk, 25 OK, 41 Successful kept; recent pest violation 40% / 21% / 30% | Claude lists every dropped review and why; inspection tags from `jobs/gold_serving.py` |
| Q6 | MQL aggregation | Community areas with the highest share of open restaurants At risk | `q6_community_areas.mongodb.js` | Loop 43.5%, O'Hare 40%, Near North Side 35.4% | Dashboard Overview table (same rule: open scored restaurants, areas with 20+) |

All results are as of April 2021, the end of the data.

## How to run

**DuckDB (Q2, Q3, Q4 SQL side).** Copy the inputs once, then run:

```bash
mkdir -p ~/query_cache/closure_validation ~/query_cache/predictions
gcloud storage cp -r "gs://<bucket>/gold/closure_validation/city=chicago/*" ~/query_cache/closure_validation/
gcloud storage cp -r "gs://<bucket>/gold/models/lr_reviews_insp_chicago/predictions/*" ~/query_cache/predictions/
# ~/serving_cache holds gold/serving (see scripts/load_atlas.py)
python queries/run_duckdb.py --cache ~/query_cache --serving ~/serving_cache
```

**MongoDB (Q4, Q5, Q6).** With the read-only user (never the loader):

```bash
set -a; source .env; set +a                      # MONGODB_URI_READER, never printed or committed
mongosh "$MONGODB_URI_READER" --quiet --file queries/q4_ask_it_twice.mongodb.js
```

or ask Claude through the MongoDB MCP server (`agents/atlas_analyst/`) to run the same pipeline. Q5 has three steps: the
search, Claude's review of the matching reviews, and the count by tier for the restaurants Claude kept.

**Spark SQL (Q1).** On Dataproc, with the two files in `gs://<bucket>/code/queries/`:

```bash
gcloud dataproc jobs submit pyspark gs://<bucket>/code/queries/run_q1_spark.py --cluster <c> --region us-central1 \
    --files gs://<bucket>/code/queries/q1_rolling_windows.sql -- --gold gs://<bucket>/gold
```

**Tests.** `pytest -q tests/test_queries.py` runs Q1 against the DataFrame code, the DuckDB queries on small synthetic
tables, and checks the MongoDB scripts are valid JavaScript.
