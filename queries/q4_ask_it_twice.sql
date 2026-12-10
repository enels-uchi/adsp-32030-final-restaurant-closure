-- Q4 · Ask it twice, SQL side (DuckDB over the serving Parquet, not the database).
--
-- Question: how many OPEN At risk restaurants had a FAILED city inspection in the 12 months to April 2021,
-- and how many failed inspections was that? The MongoDB side is q4_ask_it_twice.mongodb.js; both must agree.
-- Run with: python queries/run_duckdb.py --cache ~/query_cache --serving ~/serving_cache --only q4
--
-- Input views (gold/serving, the same tables load_atlas.py reads)
--   restaurant_current   gold/serving/restaurant_risk_current   one row per Chicago restaurant: status, tier
--   inspection_history   gold/serving/inspection_history        one row per inspection of a linked restaurant
-- 12 months to the data end: inspection dates after 2020-04-01 up to 2021-04-01 (Atlas holds inspections up to the
-- data end only; the Parquet also has later ones, flagged after_data_end).
-- Recorded result: 187 restaurants, 228 failed inspections (of 994 open At risk restaurants), same in MongoDB.

SELECT count(DISTINCT r.gmap_id)                                    AS restaurants,
       count(*)                                                     AS failed_inspections,
       (SELECT count(*) FROM restaurant_current
        WHERE status = 'Open (Google)' AND tier = 'At risk')        AS open_at_risk
FROM restaurant_current r
JOIN inspection_history i ON i.gmap_id = r.gmap_id
WHERE r.status = 'Open (Google)'
  AND r.tier = 'At risk'
  AND i.results = 'Fail'
  AND i.inspection_date >  DATE '2020-04-01'
  AND i.inspection_date <= DATE '2021-04-01'
