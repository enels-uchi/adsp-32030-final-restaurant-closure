-- Q2 · DuckDB SQL: do Google closures show up in the City of Chicago record?
--
-- Recomputes the Google vs city comparison from the raw dates (it does not reuse the city_status column that
-- jobs/gold_inspections.py wrote), then compares the two as a check.
-- Run with: python queries/run_duckdb.py --cache ~/query_cache --serving ~/serving_cache --only q2
--
-- Input view
--   closure_validation  gold/closure_validation/city=chicago   one row per linked Chicago restaurant:
--                       closed (Google), last_rev (last review month), final_oob_date (city "Out of Business"),
--                       google_snapshot, meets_min_10, city_status (Spark's label, used only for the check)
-- Window: a city Out of Business record from 6 months before to 24 months after the last Google review.
-- Result: 947 of 1,294 Google-closed restaurants confirmed (73.2%), median lag 4 months (exact median; the Spark
--         report's approxQuantile gave 5); 3.1% of Google-open restaurants have a city closure before the snapshot.

WITH v AS (
  SELECT gmap_id, closed, last_rev, final_oob_date, google_snapshot, city_status,
         CASE
           WHEN closed = 1 AND final_oob_date IS NULL                                   THEN 'no city closure'
           WHEN closed = 1 AND final_oob_date < last_rev - INTERVAL 6 MONTH             THEN 'city closure before window'
           WHEN closed = 1 AND final_oob_date > last_rev + INTERVAL 24 MONTH            THEN 'city closure after window'
           WHEN closed = 1                                                              THEN 'city closure in window'
           WHEN final_oob_date IS NULL                                                  THEN 'no city closure'
           WHEN final_oob_date <= google_snapshot                                       THEN 'city closure before snapshot'
           ELSE 'city closure after snapshot'
         END AS status_sql,
         datesub('month', last_rev, final_oob_date) AS lag_months      -- whole months, last review -> city record
  FROM closure_validation
  WHERE meets_min_10
)
SELECT
  count(*) FILTER (WHERE closed = 1)                                               AS google_closed,
  count(*) FILTER (WHERE closed = 1 AND status_sql = 'city closure in window')     AS confirmed_by_city,
  round(100.0 * confirmed_by_city / google_closed, 1)                              AS pct_confirmed,
  median(lag_months) FILTER (WHERE closed = 1 AND status_sql = 'city closure in window') AS median_lag_months,
  count(*) FILTER (WHERE closed = 0)                                               AS google_open,
  round(100.0 * count(*) FILTER (WHERE closed = 0 AND status_sql = 'city closure before snapshot')
        / count(*) FILTER (WHERE closed = 0), 1)                                   AS pct_open_contradicted,
  count(*) FILTER (WHERE status_sql <> city_status)                                AS rows_disagreeing_with_spark
FROM v
