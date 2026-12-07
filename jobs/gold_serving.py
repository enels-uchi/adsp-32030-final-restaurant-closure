"""
gold_serving.py: the serving layer for the Chicago app (Atlas, Claude via MCP, dashboard). Chicago restaurants only;
everything lands in <gold>/serving/ so loading the database means reading one folder.

    spark-submit --py-files jobs/model_common.py,jobs/train_lr.py jobs/gold_serving.py \
        --gold <path/gold> --silver <path/silver> --validation <path/validation> [--report-out <path/validation>]

Tables (one folder each under <gold>/serving/):
1. restaurant_risk_current  one row per in-scope Chicago restaurant: identity, latest score (as-of month, COVID flag,
                            model used, probability, within-month percentile, tier or "Not scored" + reason), the
                            three largest model contributions as plain-language reasons, key features in plain units,
                            inspection summary and city closure status.
2. restaurant_risk_history  restaurant x month for the last 36 months of data: reviews, average rating, and the
                            score / percentile / tier on scoring months (quarterly).
3. inspection_history       one row per inspection of a linked restaurant, violations parsed into
                            {number, title, comment, tags} with keyword tags (pests, temperature, cleanliness, plumbing).
4. recent_reviews           reviews from the last 24 months with text or an owner response (for search and Claude).
                            Reviewer ids are the salted hashes from silver; no names.
5. area_summary             per ZIP code: restaurants, open / closed, tiers of open scored restaurants, median rating,
                            recent closures.
6. model_card               small reference table: models, ROC-AUC, tier definitions and back-test closure rates,
                            feature descriptions, caveats, City of Chicago disclaimer.

Model per restaurant: restaurants linked to city inspections are scored by the reviews + inspections model
(lr_reviews_insp_chicago); the others by the 5-state reviews-only model (lr_reviews_all). Their percentile is relative to
the population each model scores in that month (linked Chicago restaurants, or all 5 states).
Data end: April 2021. Scores from March 2020 on fall in the COVID period (flagged).
"""

import argparse
import json

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

import model_common as mc
from train_lr import prepare

CHI_BOX = dict(lat_lo=41.644, lat_hi=42.023, lon_lo=-87.940, lon_hi=-87.524)
DATA_END = "2021-04-01"
COVID_START = "2020-03-01"
HISTORY_MONTHS = 36
REVIEW_MONTHS = 24
MODEL_CHI, MODEL_ALL = "lr_reviews_insp_chicago", "lr_reviews_all"
TIER_ORDER = {"At risk": 1, "OK": 2, "Successful": 3, "Not scored": 4}
# shown when no reason group is material and statable and no warning rule fires
NEUTRAL = {"At risk": "several small signals add up; no single factor stands out",
           "OK": "close to a typical restaurant; no single factor stands out",
           "Successful": "no warning signals; overall profile like lower-risk restaurants"}

# feature -> (description, reason when the value is LOW, reason when the value is HIGH)
FEATURES = {
    "avg_reviews_3m": ("average reviews per month, last 3 months", "few reviews in the last 3 months", "many reviews in the last 3 months"),
    "avg_reviews_6m": ("average reviews per month, last 6 months", "few reviews in the last 6 months", "many reviews in the last 6 months"),
    "avg_reviews_12m": ("average reviews per month, last 12 months", "few reviews in the last year", "many reviews in the last year"),
    "rel_log_reviews_3m": ("review volume vs similar restaurants (same category, same month), 3 months", "review volume below similar restaurants (3 months)", "review volume above similar restaurants (3 months)"),
    "rel_log_reviews_6m": ("review volume vs similar restaurants, 6 months", "review volume below similar restaurants", "review volume above similar restaurants"),
    "rel_log_reviews_12m": ("review volume vs similar restaurants, 12 months", "review volume below similar restaurants (12 months)", "review volume above similar restaurants (12 months)"),
    "volume_trend_6m": ("reviews in the last 6 months vs the 6 before", "reviews falling", "reviews rising"),
    "avg_rating_3m": ("average star rating, last 3 months", "low recent rating", "high recent rating"),
    "avg_rating_6m": ("average star rating, last 6 months", "low rating (6 months)", "high rating (6 months)"),
    "avg_rating_12m": ("average star rating, last 12 months", "low rating (12 months)", "high rating (12 months)"),
    "rating_change_6m": ("rating, last 6 months vs the 6 before", "rating dropping", "rating improving"),
    "rel_rating_6m": ("rating vs similar restaurants, 6 months", "rating below similar restaurants", "rating above similar restaurants"),
    "share_low_6m": ("share of 1-2 star reviews, last 6 months", "few 1-2 star reviews", "many 1-2 star reviews"),
    "resp_rate_6m": ("share of reviews with an owner response, last 6 months", "owner rarely responds", "owner responds often"),
    "resp_change_6m": ("owner response rate, last 6 months vs the 6 before", "owner responding less", "owner responding more"),
    "photo_rate_6m": ("share of reviews with photos, last 6 months", "few reviews with photos", "many reviews with photos"),
    "text_rate_6m": ("share of reviews with text, last 6 months", "few reviews with text", "many reviews with text"),
    "log_reviews_to_date": ("total reviews so far (log)", "few reviews in total", "many reviews in total"),
    "months_since_last_review": ("months since the last review", "reviewed recently", "no recent reviews"),
    "age_months": ("months since the first review", "relatively new on Google", "long history on Google"),
    "price_level": ("Google price level (1-4)", "low price level", "high price level"),
    "insp_12m": ("city inspections, last 12 months", "few inspections", "many inspections"),
    "fail_rate_12m": ("share of failed inspections (canvass + complaint), last 12 months", "rarely fails inspections", "fails inspections often"),
    "fail_rate_rel_12m": ("fail rate vs the citywide rate, last 12 months", "fails less than the city average", "fails more than the city average"),
    "complaints_12m": ("complaint-driven inspections, last 12 months", "no complaint inspections", "repeated complaint inspections"),
    "complaint_trend": ("complaint inspections, last 12 months vs the 12 before", "complaints falling", "complaints rising"),
    "no_entry_12m": ("inspector could not get in (No Entry / Not Ready), last 12 months", "inspector always got in", "inspector unable to get in"),
    "months_since_last_insp": ("months since the last city inspection", "inspected recently", "not inspected for a long time"),
    "ever_inspected": ("has any city inspection on record", "no inspection on record", "has inspection history"),
    "risk_level": ("city risk category of the license (1 = high, 3 = low)", "high-risk license category", "low-risk license category"),
}
TAGS = {
    "pests": r"rodent|roach|insect|pest|mouse|mice|dropping|flies|fly |vermin|rat ",
    "temperature": r"temperature|cold holding|hot holding|thermometer|refrigerat|cooling|reheat|thaw",
    "cleanliness": r"clean|sanitiz|dirty|debris|grease|soil|dust|mold",
    "plumbing": r"plumbing|sewage|drain|leak|toilet|backflow|sink|water heater|hot water",
}


# ---------------------------------------------------------------------------
# Scope and model routing
# ---------------------------------------------------------------------------
def chicago_restaurants(business: DataFrame, rs: DataFrame) -> DataFrame:
    """In-scope Chicago restaurants (same scope as gold restaurant_summary, inside the city)."""
    in_box = (F.col("latitude").between(CHI_BOX["lat_lo"], CHI_BOX["lat_hi"]) &
              F.col("longitude").between(CHI_BOX["lon_lo"], CHI_BOX["lon_hi"]))
    b = (business.where((F.col("city") == "Chicago") | (F.col("city").isNull() & in_box))
         .select("gmap_id", "name", "address", F.coalesce("zip", F.lit("Unknown")).alias("zip"), "latitude", "longitude",
                 "primary_category", "price", "price_level", F.col("avg_rating").alias("google_rating"),
                 F.col("num_of_reviews").alias("google_review_count"), F.col("status").alias("google_status"),
                 "description"))
    return b.join(rs.select("gmap_id", "closed", "total_reviews", "meets_min_10", "silent_12m", "first_review_month",
                            "last_review_month", "last_any_review_month", "closure_period"), "gmap_id")


def routed_scores(risk_chi: DataFrame, risk_all: DataFrame, linked: DataFrame, chi_ids: DataFrame) -> DataFrame:
    """All scored restaurant-months for Chicago restaurants, one model per restaurant."""
    a = risk_chi.join(linked, "gmap_id").withColumn("model_used", F.lit(MODEL_CHI))
    b = (risk_all.join(chi_ids, "gmap_id").join(a.select("gmap_id").distinct(), "gmap_id", "left_anti")
         .withColumn("model_used", F.lit(MODEL_ALL)))
    cols = ["gmap_id", "month", "prob", "risk_pct", "tier", "reasons", "model_used"]
    return a.select(*cols).unionByName(b.select(*cols))


# ---------------------------------------------------------------------------
# Model contributions, grouped. Logistic regression contribution of a feature = coefficient x standardised value
# (relative to an average restaurant). Correlated features (e.g. the review-count windows) can get opposite signs in
# a regression, so single features make poor explanations; contributions are summed by GROUP and each group's
# reason text is chosen from the restaurant's actual values. A missing-value flag counts only when the value is
# actually missing.
# ---------------------------------------------------------------------------
GROUPS = {
    "review volume": ["avg_reviews_3m", "avg_reviews_6m", "avg_reviews_12m", "rel_log_reviews_3m", "rel_log_reviews_6m",
                      "rel_log_reviews_12m", "volume_trend_6m", "log_reviews_to_date", "months_since_last_review"],
    "ratings": ["avg_rating_3m", "avg_rating_6m", "avg_rating_12m", "rating_change_6m", "rel_rating_6m", "share_low_6m"],
    "engagement": ["resp_rate_6m", "resp_change_6m", "photo_rate_6m", "text_rate_6m"],
    "track record": ["age_months", "price_level"],
    "city inspections": ["insp_12m", "fail_rate_12m", "fail_rate_rel_12m", "complaints_12m", "complaint_trend",
                         "no_entry_12m", "months_since_last_insp", "ever_inspected", "risk_level"],
}
# (SQL condition on the raw values, text): the first true condition describes the group
RISK_TEXT = {
    "review volume": [("raw_months_since_last_review >= 3", "no recent reviews"),
                      ("raw_rel_log_reviews_6m < -0.3", "review volume below similar restaurants"),
                      ("raw_volume_trend_6m < -0.2", "reviews falling over the last 6 months")],
    "ratings": [("raw_avg_rating_3m IS NULL", "no ratings in the last 3 months"),
                ("raw_rating_change_6m < -0.3", "rating dropping"),
                ("raw_avg_rating_3m < 3.5", "low recent rating"),
                ("raw_share_low_6m > 0.3", "many 1-2 star reviews"),
                ("raw_rel_rating_6m < -0.2", "rating below similar restaurants")],
    "engagement": [("raw_resp_change_6m < -0.2", "owner responding to reviews less"),
                   ("raw_resp_rate_6m = 0", "owner does not respond to reviews"),
                   ("raw_text_rate_6m < 0.5", "few reviews with written comments")],
    "track record": [("raw_age_months < 24", "relatively new on Google")],
    "city inspections": [("raw_fail_rate_rel_12m > 0.15", "fails inspections more than the city average"),
                         ("raw_complaints_12m >= 2", "repeated complaint inspections"),
                         ("raw_no_entry_12m >= 1", "inspector unable to get in"),
                         ("raw_months_since_last_insp > 18", "not inspected recently"),
                         ("raw_ever_inspected = 0", "no inspection on record")],
}
STRENGTH_TEXT = {
    "review volume": [("raw_rel_log_reviews_6m > 0.3", "review volume above similar restaurants"),
                      ("raw_volume_trend_6m > 0.2", "reviews rising"),
                      ("raw_months_since_last_review = 0", "reviewed every month")],
    "ratings": [("raw_avg_rating_3m >= 4.3", "strong recent rating"),
                ("raw_rating_change_6m > 0.3", "rating improving"),
                ("raw_share_low_6m < 0.1", "few 1-2 star reviews"),
                ("raw_rel_rating_6m > 0.2", "rating above similar restaurants")],
    "engagement": [("raw_resp_rate_6m >= 0.3", "owner responds to reviews"),
                   ("raw_photo_rate_6m >= 0.3", "customers often post photos")],
    "track record": [("raw_age_months >= 60", "long track record on Google")],
    "city inspections": [("raw_insp_12m > 0 AND raw_fail_rate_12m = 0", "passed recent inspections"),
                         ("raw_complaints_12m = 0", "no complaint inspections"),
                         ("raw_fail_rate_rel_12m < -0.1", "fails inspections less than the city average")],
}
MIN_CONTRIBUTION = 0.1        # smaller group contributions are noise and are not shown as reasons


def _group_text(group, table):
    """Text of the first condition that holds; NULL when none does (the group is then not shown as a reason:
    a reason must be statable from the restaurant's own values)."""
    expr = F.lit(None).cast("string")
    for cond, text in reversed(table.get(group, [])):
        expr = F.when(F.coalesce(F.expr(cond), F.lit(False)), F.lit(text)).otherwise(expr)
    return expr


def _category_text(more):
    cat = F.coalesce(F.col("category_group"), F.lit("Other"))
    word = "more" if more else "less"
    return F.when(cat == "Other", F.lit(f"restaurants in smaller categories close {word} often than average")) \
            .otherwise(F.concat(cat, F.lit(f"s close {word} often than average")))


def contributions(model: PipelineModel, rows: DataFrame, feats, top=3) -> DataFrame:
    """Per (gmap_id, month): risk_factors (groups raising the score) and strengths (groups lowering it), as text.
    Includes the restaurant category (one-hot), measured against the average category coefficient."""
    coefs = [float(c) for c in model.stages[-1].coefficients]
    names = feats + [f"{c}__missing" for c in feats]
    cat_coefs = coefs[len(names):]                           # one-hot category part of the feature vector
    cat_mean = sum(cat_coefs + [0.0]) / (len(cat_coefs) + 1)  # + the dropped reference category (coefficient 0)
    raw_cols = sorted({c for g in GROUPS.values() for c in g} & set(rows.columns))
    rows = rows.select("*", *[F.col(c).cast("double").alias(f"raw_{c}") for c in raw_cols])
    scored = model.transform(prepare(rows, feats)).withColumn("z", vector_to_array("num_scaled"))
    groups = {g: [f for f in members if f in feats] for g, members in GROUPS.items()}
    groups = {g: m for g, m in groups.items() if m}
    items = []
    for g, members in groups.items():
        parts = []
        for f in members:
            j = names.index(f)
            parts.append(F.col("z")[j] * F.lit(coefs[j]))
            k = names.index(f"{f}__missing")                # flag counts only when the value is missing
            parts.append(F.when(F.col(f"{f}__missing") == 1, F.col("z")[k] * F.lit(coefs[k])).otherwise(F.lit(0.0)))
        total = sum(parts[1:], parts[0])
        items.append(F.struct(total.alias("contribution"), F.lit(g).alias("group"),
                              _group_text(g, RISK_TEXT).alias("risk_text"),
                              _group_text(g, STRENGTH_TEXT).alias("strength_text")))
    if cat_coefs:
        cat_arr = vector_to_array("cat_vec")
        cat_c = F.aggregate(F.zip_with(cat_arr, F.array(*[F.lit(c) for c in cat_coefs]), lambda x, c: x * c),
                            F.lit(0.0), lambda acc, x: acc + x) - F.lit(cat_mean)
        items.append(F.struct(cat_c.alias("contribution"), F.lit("category").alias("group"),
                              _category_text(True).alias("risk_text"), _category_text(False).alias("strength_text")))
    arr = F.array(*items)
    up = F.array_sort(F.filter(arr, lambda s: (s["contribution"] >= MIN_CONTRIBUTION) & s["risk_text"].isNotNull()),
                      lambda l, r: F.when(l["contribution"] > r["contribution"], -1)
                      .when(l["contribution"] < r["contribution"], 1).otherwise(0))
    down = F.array_sort(F.filter(arr, lambda s: (s["contribution"] <= -MIN_CONTRIBUTION) & s["strength_text"].isNotNull()),
                        lambda l, r: F.when(l["contribution"] < r["contribution"], -1)
                        .when(l["contribution"] > r["contribution"], 1).otherwise(0))
    return scored.select("gmap_id", "month",
                         F.transform(F.slice(up, 1, top), lambda s: s["risk_text"]).alias("risk_factors"),
                         F.transform(F.slice(down, 1, top), lambda s: s["strength_text"]).alias("strengths"),
                         F.transform(arr, lambda s: F.struct(s["group"].alias("group"),
                                                             s["contribution"].alias("contribution"))).alias("group_contributions"))


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------
def build_current(chi: DataFrame, scores: DataFrame, mt: DataFrame, im: DataFrame, cv: DataFrame,
                  contrib: DataFrame, last_insp: DataFrame) -> DataFrame:
    latest = (scores.withColumn("_rn", F.row_number().over(Window.partitionBy("gmap_id").orderBy(F.desc("month"))))
              .where("_rn = 1").drop("_rn").withColumnRenamed("month", "score_month")
              .withColumnRenamed("reasons", "rule_reasons"))
    feat_cols = ["avg_reviews_3m", "avg_reviews_12m", "reviews_12m", "avg_rating_3m", "avg_rating_12m",
                 "rating_change_6m", "share_low_6m", "resp_rate_6m", "months_since_last_review", "reviews_to_date",
                 "rel_log_reviews_6m", "volume_trend_6m", "category_group"]
    f = mt.select("gmap_id", F.col("month").alias("score_month"), *[c for c in feat_cols if c in mt.columns])
    peer = Window.partitionBy("score_month")
    f = f.withColumn("volume_vs_peers_pct", F.percent_rank().over(peer.orderBy("rel_log_reviews_6m")))
    insp = im.select("gmap_id", F.col("month").alias("score_month"), "insp_12m", "fail_rate_12m", "complaints_12m",
                     "no_entry_12m", "months_since_last_insp", "risk_level")
    c = contrib.withColumnRenamed("month", "score_month")
    cur = (chi.join(latest, "gmap_id", "left")
           .join(f, ["gmap_id", "score_month"], "left")
           .join(insp, ["gmap_id", "score_month"], "left")
           .join(c, ["gmap_id", "score_month"], "left")
           .join(cv.select("gmap_id", "city_status", "final_oob_date", "lag_months"), "gmap_id", "left")
           .join(last_insp, "gmap_id", "left"))
    not_scored = (F.when(F.col("total_reviews") < 10, "fewer than 10 reviews")
                   .when((F.col("closed") == 0) & F.col("silent_12m"), "open on Google but no reviews for 12+ months")
                   .otherwise("not enough review history before the data end"))
    return (cur
        .withColumn("tier", F.coalesce("tier", F.lit("Not scored")))
        .withColumn("tier_order", F.element_at(F.create_map(*[x for k, v in TIER_ORDER.items()
                                                              for x in (F.lit(k), F.lit(v))]), F.col("tier")))
        .withColumn("not_scored_reason", F.when(F.col("prob").isNull(), not_scored))
        .withColumn("_chosen", F.when(F.col("tier") == "Successful", F.col("strengths")).otherwise(F.col("risk_factors")))
        .withColumn("reasons", F.when(F.col("prob").isNotNull(),
                                      F.when(F.size(F.coalesce("_chosen", F.array())) > 0, F.col("_chosen"))
                                       .when(F.size(F.coalesce("rule_reasons", F.array())) > 0, F.col("rule_reasons"))
                                       .otherwise(F.array(F.element_at(F.create_map(*[x for k, v in NEUTRAL.items()
                                                                                     for x in (F.lit(k), F.lit(v))]),
                                                                       F.col("tier"))))))
        .withColumnRenamed("rule_reasons", "watch_signals")
        .withColumn("risk_percentile", F.when(F.col("risk_pct").isNotNull(), F.lit(1.0) - F.col("risk_pct")))
        .withColumn("covid_period", F.col("score_month") >= F.lit(COVID_START).cast("date"))
        .withColumn("data_as_of", F.lit(DATA_END).cast("date"))
        .withColumn("status", F.when(F.col("closed") == 1, "Closed (Google)").otherwise("Open (Google)"))
        .withColumn("linked_to_inspections", F.col("model_used") == MODEL_CHI)
        .withColumnRenamed("final_oob_date", "city_out_of_business_date")
        .drop("_chosen"))


def build_history(chi_ids: DataFrame, bm: DataFrame, scores: DataFrame) -> DataFrame:
    start = F.add_months(F.lit(DATA_END).cast("date"), -(HISTORY_MONTHS - 1))
    h = (bm.join(chi_ids, "gmap_id").where((F.col("month") >= start) & (F.col("month") <= F.lit(DATA_END).cast("date")))
         .select("gmap_id", "month", "n_reviews", "avg_rating", "share_low", "resp_rate"))
    return (h.join(scores.select("gmap_id", "month", "prob", "risk_pct", "tier", "model_used"), ["gmap_id", "month"], "left")
             .withColumn("risk_percentile", F.when(F.col("risk_pct").isNotNull(), F.lit(1.0) - F.col("risk_pct")))
             .withColumn("is_scoring_month", F.col("prob").isNotNull()))


def parse_violations(col):
    """'32. TITLE - Comments: text | 33. ...' -> array<struct<number, title, comment, tags>>."""
    parts = F.filter(F.split(F.coalesce(col, F.lit("")), r"\s*\|\s*"), lambda x: F.length(F.trim(x)) > 0)
    def one(x):
        num = F.regexp_extract(x, r"^\s*(\d+)\.", 1)
        body = F.regexp_replace(x, r"^\s*\d+\.\s*", "")
        title = F.trim(F.regexp_replace(body, r"\s*-\s*Comments:.*$", ""))
        comment = F.nullif(F.trim(F.regexp_extract(body, r"-\s*Comments:\s*(.*)$", 1)), F.lit(""))
        low = F.lower(F.concat_ws(" ", title, F.coalesce(comment, F.lit(""))))
        tags = F.filter(F.array(*[F.when(low.rlike(rx), F.lit(t)) for t, rx in TAGS.items()]), lambda t: t.isNotNull())
        return F.struct(F.when(num != "", num.cast("int")).alias("number"), title.alias("title"),
                        comment.alias("comment"), tags.alias("tags"))
    return F.transform(parts, one)


def build_inspection_history(insp: DataFrame, keys: DataFrame, links: DataFrame, chi_ids: DataFrame) -> DataFrame:
    li = links.where("credible").select("gmap_id", "estab_key").distinct().join(chi_ids, "gmap_id")
    ri = (insp.join(keys.select("inspection_id", "estab_key"), "inspection_id").join(li, "estab_key")
          .dropDuplicates(["gmap_id", "inspection_id"]))
    v = parse_violations(F.col("violations"))
    return (ri.select("gmap_id", "inspection_id", "inspection_date", "inspection_type", "inspection_kind",
                      "results", "risk", "dba_name", "address", "license_no", "after_jul_2018", v.alias("violation_list"))
              .withColumn("violation_count", F.size("violation_list"))
              .withColumn("tags", F.array_distinct(F.flatten(F.transform("violation_list", lambda s: s["tags"]))))
              .withColumn("after_data_end", F.col("inspection_date") > F.lit(DATA_END).cast("date")))


def last_inspection(ih: DataFrame) -> DataFrame:
    """Inspection summary AS OF the data end (April 2021), matching the scores; inspections after that date are
    counted separately (the city data continues to the pull date)."""
    end = F.lit(DATA_END).cast("date")
    w = Window.partitionBy("gmap_id").orderBy(F.desc("inspection_date"), F.desc("inspection_id"))
    graded = ih.where(F.col("results").isin("Pass", "Pass w/ Conditions", "Fail") & (F.col("inspection_date") <= end))
    last = (graded.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select("gmap_id", F.col("inspection_date").alias("last_inspection_date"),
                    F.col("results").alias("last_inspection_result"),
                    F.col("violation_count").alias("last_inspection_violations"),
                    F.slice(F.array_distinct(F.transform("violation_list", lambda s: s["title"])), 1, 3)
                     .alias("last_inspection_top_violations")))
    one_year = F.add_months(end, -12)
    tags12 = (ih.where((F.col("inspection_date") > one_year) & (F.col("inspection_date") <= end))
              .select("gmap_id", F.explode("tags").alias("tag"))
              .groupBy("gmap_id").pivot("tag", list(TAGS)).count())
    for t in TAGS:
        tags12 = tags12.withColumnRenamed(t, f"{t}_violations_12m")
    later = (ih.where(F.col("inspection_date") > end)
             .withColumn("_rn", F.row_number().over(w))
             .groupBy("gmap_id").agg(F.count(F.lit(1)).alias("inspections_after_data_end"),
                                     F.max("inspection_date").alias("latest_inspection_on_record"),
                                     F.max(F.when(F.col("_rn") == 1, F.col("results"))).alias("latest_inspection_result")))
    return last.join(tags12, "gmap_id", "left").join(later, "gmap_id", "full")


def build_recent_reviews(reviews: DataFrame, chi_ids: DataFrame) -> DataFrame:
    start = F.add_months(F.lit(DATA_END).cast("date"), -(REVIEW_MONTHS - 1))
    return (reviews.join(chi_ids, "gmap_id")
            .where((F.col("review_month") >= start) & (F.col("review_month") <= F.lit(DATA_END).cast("date"))
                   & ((F.col("text_len") > 0) | F.col("has_resp")))
            .select("review_key", "gmap_id", "user_hash", "review_ts", "review_month", "rating", "text",
                    "has_resp", "resp_text", "resp_ts", "n_pics"))


def build_area_summary(cur: DataFrame) -> DataFrame:
    two_years = F.add_months(F.lit(DATA_END).cast("date"), -(REVIEW_MONTHS - 1))
    open_scored = (F.col("closed") == 0) & (F.col("tier") != "Not scored")
    return (cur.groupBy("zip").agg(
        F.count(F.lit(1)).alias("restaurants"),
        F.sum((F.col("closed") == 0).cast("int")).alias("open"),
        F.sum((F.col("closed") == 1).cast("int")).alias("closed"),
        F.sum(((F.col("closed") == 1) & (F.col("last_review_month") >= two_years)).cast("int")).alias("closed_last_24m"),
        F.sum(open_scored.cast("int")).alias("open_scored"),
        *[F.sum((open_scored & (F.col("tier") == t)).cast("int")).alias(f"open_{t.lower().replace(' ', '_')}")
          for t in ("At risk", "OK", "Successful")],
        F.percentile_approx("google_rating", 0.5).alias("median_google_rating"),
        F.avg("latitude").alias("latitude"), F.avg("longitude").alias("longitude"))
        .withColumn("share_open_at_risk", F.when(F.col("open_scored") > 0, F.col("open_at_risk") / F.col("open_scored"))))


DISCLAIMER = ("This site provides applications using data that has been modified for use from its original source, "
              "www.cityofchicago.org, the official website of the City of Chicago. The City of Chicago makes no claims "
              "as to the content, accuracy, timeliness, or completeness of any of the data provided at this site. The "
              "data provided at this site is subject to change at any time. It is understood that the data provided at "
              "this site is being used at one's own risk.")
CAVEATS = [
    ("data_end", "Google Local reviews end in April 2021; every score is 'as of' its scoring month, at the latest April 2021."),
    ("covid", "Scores from March 2020 on fall in the COVID period, when closures and review patterns were unusual."),
    ("drift", "Review volume on Google grew sharply from 2017, which shifts scores upward over time; tiers are therefore "
              "ranked within each month rather than set by a fixed probability."),
    ("closure_label", "A closure means Google marks the restaurant permanently closed; the closure date is the last review, "
                      "which can trail the real closure."),
    ("coverage", "Chicago restaurants not matched to a city inspection record are scored by the reviews-only model."),
    ("inspections", "Violation numbers and titles follow the city's list in use at the time (the list changed in July 2018). "
                    "Inspector comments are shown as recorded. Inspection summaries are as of April 2021 like the scores; "
                    "city inspections after that date are flagged (after_data_end) and counted separately."),
    ("reasons", "Reasons group the model's inputs (review volume, ratings, engagement, track record, category, city "
                "inspections): risk factors for At risk / OK restaurants, strengths for Successful ones. A group is shown "
                "only when its effect is material and can be stated from the restaurant's own values; all group "
                "contributions are kept in group_contributions. 'Watch signals' are simple rule-based warnings shown "
                "regardless of tier."),
    ("percentile", "risk_percentile: share of restaurants scored in the same month with a LOWER predicted risk "
                   "(0.95 = riskier than 95%). Predicted probabilities come from class-weighted models and run high; "
                   "use the percentile and tier, not the probability."),
    ("not_advice", "Scores are statistical estimates for research; they are not a judgment about any business."),
]


def build_model_card(spark, gold: str, validation: str) -> DataFrame:
    rows = []
    for m, who in [(MODEL_CHI, "Chicago restaurants linked to city inspections"),
                   (MODEL_ALL, "Chicago restaurants not linked to inspections (model trained on IL, IN, MI, OH, WI)")]:
        met = json.loads(spark.read.text(f"{gold}/models/{m}/metrics", wholetext=True).first().value)
        rows.append(("model", m, f"Logistic regression ({met['features']}); scores {who}.",
                     json.dumps({k: met.get(k) for k in ("train_auc", "valid_auc", "test_auc", "test_auc_chicago_rows",
                                                          "n_features", "chosen")}, default=str)))
        try:
            t = json.loads(spark.read.text(f"{validation}/tiers/{m}", wholetext=True).first().value)
            bt = t["backtest_test"]["tiers"]
            rows.append(("backtest", m, "Share of restaurant-quarters in the 2017 test year that closed 13-24 months later, by tier.",
                         json.dumps({k: round(v["closed_rate"], 4) for k, v in bt.items()})))
        except Exception:                                    # tiers report not written yet
            pass
    rows.append(("tiers", "definition", "Restaurants are ranked by predicted risk against all restaurants scored in the same "
                 "month: At risk = riskiest 20%, OK = next 40%, Successful = remaining 40%. Target: Google marks the "
                 "restaurant closed 13-24 months later.", json.dumps({"At risk": 0.2, "OK": 0.4, "Successful": 0.4})))
    rows += [("feature", k, d, None) for k, (d, _, _) in FEATURES.items()]
    rows += [("caveat", k, txt, None) for k, txt in CAVEATS]
    rows.append(("disclaimer", "city_of_chicago", DISCLAIMER, None))
    return spark.createDataFrame(rows, "section string, item string, text string, value string")


# ---------------------------------------------------------------------------
def size_report(name: str, df: DataFrame) -> dict:
    r = df.agg(F.count(F.lit(1)).alias("rows"), F.sum(F.length(F.to_json(F.struct(*df.columns)))).alias("json_bytes")).first()
    return {"rows": r["rows"], "approx_json_mb": round((r["json_bytes"] or 0) / 1e6, 1)}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--gold", required=True)
    p.add_argument("--silver", required=True)
    p.add_argument("--validation", required=True, help="where the tiers reports were written (score_tiers --report-out)")
    p.add_argument("--report-out")
    p.add_argument("--partitions", type=int, default=32)
    a = p.parse_args()
    spark = (SparkSession.builder.appName("gold_serving").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", a.partitions).getOrCreate())
    S, G, city = a.silver, a.gold, "chicago"
    business = spark.read.parquet(f"{S}/business/state=IL")
    rs = spark.read.parquet(f"{G}/restaurant_summary").where("state = 'IL'")
    chi = chicago_restaurants(business, rs).localCheckpoint()
    chi_ids = chi.select("gmap_id")
    links = spark.read.parquet(f"{S}/restaurant_link/city={city}")
    linked = links.where("credible").select("gmap_id").distinct()
    risk_chi = spark.read.parquet(f"{G}/restaurant_risk/model={MODEL_CHI}")
    risk_all = spark.read.parquet(f"{G}/restaurant_risk/model={MODEL_ALL}").where("state = 'IL'")
    scores = routed_scores(risk_chi, risk_all, linked, chi_ids).localCheckpoint()

    mt = spark.read.parquet(f"{G}/model_table/state=IL").join(chi_ids, "gmap_id")
    im = spark.read.parquet(f"{G}/inspection_month/city={city}")
    cv = spark.read.parquet(f"{G}/closure_validation/city={city}")
    insp = spark.read.parquet(f"{S}/food_inspections/city={city}")
    keys = spark.read.parquet(f"{S}/inspection_estab/city={city}")

    # model contributions for each restaurant's latest scoring month
    latest = (scores.withColumn("_rn", F.row_number().over(Window.partitionBy("gmap_id").orderBy(F.desc("month"))))
              .where("_rn = 1").select("gmap_id", "month", "model_used"))
    contrib = None
    for m, feats_name in [(MODEL_CHI, "reviews_insp"), (MODEL_ALL, "reviews")]:
        feats = mc.FEATURE_SETS[feats_name]
        rows = (latest.where(F.col("model_used") == m).select("gmap_id", "month")
                .join(mt, ["gmap_id", "month"]))              # model table already carries the inspection features
        part = contributions(PipelineModel.load(f"{G}/models/{m}/model"), rows, feats)
        contrib = part if contrib is None else contrib.unionByName(part)

    ih = build_inspection_history(insp, keys, links, chi_ids).localCheckpoint()
    cur = build_current(chi, scores, mt, im, cv, contrib, last_inspection(ih)).localCheckpoint()
    tables = {
        "restaurant_risk_current": cur,
        "restaurant_risk_history": build_history(chi_ids, spark.read.parquet(f"{G}/business_month").where("state = 'IL'"), scores),
        "inspection_history": ih,
        "recent_reviews": build_recent_reviews(spark.read.parquet(f"{S}/reviews/state=IL"), chi_ids),
        "area_summary": build_area_summary(cur),
        "model_card": build_model_card(spark, G, a.validation),
    }
    report = {"tables": {}}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(f"{G}/serving/{name}")
        report["tables"][name] = size_report(name, spark.read.parquet(f"{G}/serving/{name}"))
    c = spark.read.parquet(f"{G}/serving/restaurant_risk_current")
    report["current_by_tier"] = {r["tier"]: r["count"] for r in c.groupBy("tier").count().collect()}
    report["current_by_model"] = {str(r["model_used"]): r["count"] for r in c.groupBy("model_used").count().collect()}
    report["not_scored_reasons"] = {r["not_scored_reason"]: r["count"]
                                    for r in c.where("not_scored_reason IS NOT NULL").groupBy("not_scored_reason").count().collect()}
    report["total_approx_json_mb"] = round(sum(t["approx_json_mb"] for t in report["tables"].values()), 1)
    checks = {
        "one_row_per_restaurant": c.select("gmap_id").distinct().count() == c.count(),
        "every_scored_row_has_reasons": c.where("prob IS NOT NULL AND (reasons IS NULL OR size(reasons) = 0)").count() == 0,
        "unscored_rows_have_reason": c.where("prob IS NULL AND not_scored_reason IS NULL").count() == 0,
        "fits_atlas_free_tier_512mb": report["total_approx_json_mb"] < 450,
    }
    report["checks"], report["checks_passed"] = checks, all(checks.values())
    text = json.dumps(report, indent=2, default=str, sort_keys=True)
    print(text)
    spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
        .text(f"{a.report_out or G + '/_reports'}/serving_chicago")
    spark.stop()
    if not checks["one_row_per_restaurant"] or not checks["unscored_rows_have_reason"]:
        raise SystemExit(f"Hard checks failed: {[k for k, v in checks.items() if not v]}")


if __name__ == "__main__":
    main()
