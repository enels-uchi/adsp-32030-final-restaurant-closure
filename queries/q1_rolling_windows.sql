-- Q1 · Spark SQL: rolling 3/6/12-month review windows and peer-relative volume, one row per restaurant-quarter.
--
-- The same features as jobs/gold_model_table.py (review_features + build), written as one Spark SQL query.
-- Run with queries/run_q1_spark.py, which registers the two input views and compares the result with gold/model_table.
--
-- Input views
--   business_month      gold/business_month       one row per (gmap_id, month), months without reviews filled with 0
--   restaurant_summary  gold/restaurant_summary   one row per restaurant with the analysis flags
-- Output: gmap_id, state, month (quarterly scoring month), window features, peer-relative features.
--   about 1.79M rows over the 5 states, the same rows as gold/model_table.

WITH scope AS (                       -- 10+ reviews; open restaurants silent for 12+ months are likely unrecorded closures
  SELECT gmap_id, state,
         CASE WHEN count(*) OVER (PARTITION BY state, primary_category) >= 50 THEN primary_category
              ELSE 'Other' END AS category_group
  FROM restaurant_summary
  WHERE meets_min_10 AND NOT (closed = 0 AND silent_12m)
),

windows AS (                          -- trailing windows over each restaurant's full monthly history
  SELECT b.gmap_id, s.state, s.category_group, b.month,
         sum(b.n_reviews) OVER w3  AS reviews_3m,
         sum(b.n_reviews) OVER w6  AS reviews_6m,
         sum(b.n_reviews) OVER w12 AS reviews_12m,
         sum(b.n_reviews) OVER w3  / 3.0  AS avg_reviews_3m,
         sum(b.n_reviews) OVER w6  / 6.0  AS avg_reviews_6m,
         sum(b.n_reviews) OVER w12 / 12.0 AS avg_reviews_12m,
         CASE WHEN sum(b.n_rated) OVER w3  > 0 THEN sum(b.sum_rating) OVER w3  / sum(b.n_rated) OVER w3  END AS avg_rating_3m,
         CASE WHEN sum(b.n_rated) OVER w6  > 0 THEN sum(b.sum_rating) OVER w6  / sum(b.n_rated) OVER w6  END AS avg_rating_6m,
         CASE WHEN sum(b.n_rated) OVER w12 > 0 THEN sum(b.sum_rating) OVER w12 / sum(b.n_rated) OVER w12 END AS avg_rating_12m,
         sum(b.n_reviews) OVER prev6 AS reviews_prev6m,
         CASE WHEN sum(b.n_rated) OVER prev6 > 0 THEN sum(b.sum_rating) OVER prev6 / sum(b.n_rated) OVER prev6 END AS avg_rating_prev6m,
         CASE WHEN sum(b.n_rated) OVER w6 > 0 THEN sum(b.n_low) OVER w6 / sum(b.n_rated) OVER w6 END AS share_low_6m,
         CASE WHEN sum(b.n_reviews) OVER w6 > 0 THEN sum(b.n_resp) OVER w6 / sum(b.n_reviews) OVER w6 END AS resp_rate_6m,
         CASE WHEN sum(b.n_reviews) OVER prev6 > 0 THEN sum(b.n_resp) OVER prev6 / sum(b.n_reviews) OVER prev6 END AS resp_rate_prev6m,
         sum(b.n_reviews) OVER upto AS reviews_to_date,
         max(CASE WHEN b.n_reviews > 0 THEN b.month END) OVER upto AS last_review_so_far,
         b.first_review_month
  FROM business_month b
  JOIN scope s ON s.gmap_id = b.gmap_id AND s.state = b.state
  WINDOW w3    AS (PARTITION BY b.gmap_id ORDER BY b.month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
         w6    AS (PARTITION BY b.gmap_id ORDER BY b.month ROWS BETWEEN 5 PRECEDING AND CURRENT ROW),
         w12   AS (PARTITION BY b.gmap_id ORDER BY b.month ROWS BETWEEN 11 PRECEDING AND CURRENT ROW),
         prev6 AS (PARTITION BY b.gmap_id ORDER BY b.month ROWS BETWEEN 11 PRECEDING AND 6 PRECEDING),
         upto  AS (PARTITION BY b.gmap_id ORDER BY b.month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),

quarters AS (                         -- quarterly scoring months with at least 6 months of history
  SELECT *,
         CAST(months_between(month, last_review_so_far) AS INT) AS months_since_last_review,
         CAST(months_between(month, first_review_month) AS INT) AS age_months,
         ln((reviews_6m + 1) / (coalesce(reviews_prev6m, 0) + 1)) AS volume_trend_6m,
         avg_rating_6m - avg_rating_prev6m AS rating_change_6m,
         resp_rate_6m - resp_rate_prev6m AS resp_change_6m
  FROM windows
  WHERE month(month) IN (1, 4, 7, 10)
    AND month BETWEEN DATE'2008-01-01' AND DATE'2021-04-01'
    AND CAST(months_between(month, first_review_month) AS INT) >= 6
)

SELECT gmap_id, state, category_group, month,
       reviews_3m, reviews_6m, reviews_12m, avg_reviews_3m, avg_reviews_6m, avg_reviews_12m,
       avg_rating_3m, avg_rating_6m, avg_rating_12m, rating_change_6m, share_low_6m,
       resp_rate_6m, resp_change_6m, volume_trend_6m, months_since_last_review, age_months, reviews_to_date,
       -- peer-relative: compared with restaurants of the same category in the same month
       log1p(reviews_3m)  - avg(log1p(reviews_3m))  OVER peer AS rel_log_reviews_3m,
       log1p(reviews_6m)  - avg(log1p(reviews_6m))  OVER peer AS rel_log_reviews_6m,
       log1p(reviews_12m) - avg(log1p(reviews_12m)) OVER peer AS rel_log_reviews_12m,
       avg_rating_6m - avg(avg_rating_6m) OVER peer AS rel_rating_6m
FROM quarters
WINDOW peer AS (PARTITION BY state, category_group, month)
