-- Q3 · DuckDB SQL: closure rate per score decile on the validation year -> where the tier cut-offs go.
--
-- Rank the 2016 (validation) restaurant-quarters by predicted risk, split them into 10 equal groups, and compare each
-- group's closure rate with the average (lift). The lift drops sharply after decile 2 and again after decile 6, which
-- gives At risk = top 20%, OK = next 40%, Successful = remaining 40%. The 2017 test year is not used here.
-- Run with: python queries/run_duckdb.py --cache ~/query_cache --serving ~/serving_cache --only q3
--
-- Input view
--   predictions  gold/models/lr_reviews_insp_chicago/predictions   gmap_id, month, split, label, prob, state
-- Recorded result (jobs/score_distribution.py): decile 1 lift 2.83, decile 2 lift 1.80 -> top 20% closes at
--   2.3x the average; deciles 7-10 at 0.2-0.4x.

WITH v AS (
  SELECT label, ntile(10) OVER (ORDER BY prob DESC) AS decile        -- 1 = highest predicted risk
  FROM predictions
  WHERE split = 'valid' AND label IS NOT NULL
),
d AS (
  SELECT decile, count(*) AS rows, sum(label) AS closures, avg(label) AS closure_rate
  FROM v GROUP BY decile
)
SELECT decile, rows, closures,
       round(100 * closure_rate, 2)                                             AS closure_rate_pct,
       round(closure_rate / (sum(closures) OVER () / sum(rows) OVER ()), 2)     AS lift,
       round(100.0 * sum(closures) OVER (ORDER BY decile) / sum(closures) OVER (), 1) AS cum_pct_of_closures,
       CASE WHEN decile <= 2 THEN 'At risk' WHEN decile <= 6 THEN 'OK' ELSE 'Successful' END AS tier
FROM d
ORDER BY decile
