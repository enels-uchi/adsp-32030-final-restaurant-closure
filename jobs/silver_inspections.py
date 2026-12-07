"""
silver_inspections.py: Chicago Food Inspections bronze -> silver, and links to Google restaurants.

    spark-submit jobs/silver_inspections.py \
        --inspections <path/bronze/food_inspections/city=chicago/food_inspections_YYYY-MM-DD.json.gz> \
        --silver      <path/silver> \
        [--report-out <path/validation>] [--city chicago]

On Dataproc:
    gcloud dataproc jobs submit pyspark gs://<bucket>/code/silver_inspections.py --cluster <c> --region us-central1 \
        -- --inspections gs://<bucket>/bronze/food_inspections/city=chicago/food_inspections_2026-11-29.json.gz \
           --silver gs://<bucket>/silver --report-out gs://<bucket>/validation

Reads   <inspections>                          bronze JSON lines (all values strings, as pulled)
        <silver>/business/state=IL/            Google businesses (parse_raw.py)
        <silver>/reviews/state=IL/             Google reviews, only gmap_id / review_ts / review_month
Writes  (zstd Parquet, Hive-partitioned by city; other cities' partitions are left alone)
        <silver>/food_inspections/city=<c>/        one row per inspection report (exact duplicates dropped)
        <silver>/establishments/city=<c>/          one row per business (license, split on name changes)
        <silver>/inspection_estab/city=<c>/        inspection_id -> estab_key (which business each inspection belongs to)
        <silver>/restaurant_link/city=<c>/         Google restaurant <-> establishment name-matched candidates
                                                   (credible = time overlap and <= 500 m; latest license flagged)
        <silver>/link_review_candidates/city=<c>/  pairs for the match QC agent, with a reason code
        <report-out>/silver_inspections_<c>/       JSON report + checks (default <silver>/_reports)

Rules (from notebooks/03_eda_rest_inspections_chi.ipynb, section 9, plus the additions marked NEW)
- Exact duplicate reports (same license, address, date, type, result, violations text): keep lowest inspection_id.
- facility_group: restaurant / other food service (whole-word list, "golden diner" excluded) / missing / other.
- inspection_kind: canvass / complaint_driven (Complaint, Short Form Complaint, Suspected Food Poisoning) /
  re_inspection / license / administrative (Non-Inspection) / other.
- Establishment = license number (address when the license is 0 or null), NEW: split into separate establishments
  when the business name changes (name clusters within a license, similarity < 0.85 = different business).
- City closure window per establishment: last_active_insp -> final_oob_date ("Out of Business" with no regular
  inspection after it); first_oob_date and reopened_after_oob kept.
- Google Chicago restaurants come from silver (business + review months), matching restaurant_summary's scope:
  is_restaurant, status open / permanently_closed, at least one review 2005-01 .. 2021-04; city "Chicago" or
  unparsed city inside the Chicago box.
- Address parts: number range (spaces around "-" allowed; high < low or span > 200 -> single number), direction
  (N/S/E/W words only in the direction slot), street = first word, or "AVENUE x" / "ST x"; units ignored.
  Address match: same street, same direction or direction missing on one side, numbers overlap.
- Proximity: within 75 m, only for restaurants without an address + name match.
- Names: accents stripped, upper case, filler words removed. Similarity (name_sim): equal = 1; containment = 1 if the
  shorter is >= 4 chars and >= half the longer; NEW whole-word containment and distinctive-word match; else
  Jaro-Winkler. >= 0.85 = name match. NEW: Google name suffixes after " - ", " | ", " · ", ": " or "(" stripped.
- NEW: chains (name without digits at 5+ Chicago restaurants or establishments) get no proximity links when the
  Google address has no street number; those pairs go to review instead.
- Credible link = name match + time overlap (inspected within the review window +/- 12 months) + <= 500 m.
- Determinism: every single-value pick has a complete sort key (no first()/any_value), so the same input always
  gives the same output.
- Memory: only small intermediate tables are checkpointed (Chicago restaurants, candidate pairs, links) so the name
  similarity is computed once; the large Google reviews table is only scanned for its month range, never cached.
"""

import argparse
import json
import unicodedata

from pyspark.sql import SparkSession, DataFrame, Window, functions as F, types as T

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
BRONZE_COLS = ["inspection_id", "dba_name", "aka_name", "license_", "facility_type", "risk", "address", "city",
               "state", "zip", "inspection_date", "inspection_type", "results", "violations", "latitude", "longitude"]
FOOD_RE = (r"\b(restaurant|bakery|tavern|bar|cafe|coffee|deli|catering|banquet|ice cream|juice|tea|donut|pizza|"
           r"grill|kitchen|diner|brewery|lounge|night ?club)\b")
CHI_BOX = dict(lat_lo=41.644, lat_hi=42.023, lon_lo=-87.940, lon_hi=-87.524)
MIN_DATE, EFFECTIVE_END, PROC_CHANGE = "2005-01-01", "2021-04-01", "2018-07-01"
NAME_MATCH, GRAY_LO = 0.85, 0.70
PROX_M, FAR_M, OVERLAP_MONTHS = 75.0, 500.0, 12
CHAIN_MIN = 5
AUDIT_N = 100
FILLER = {"THE", "INC", "LLC", "L", "C", "CORP", "CORPORATION", "CO", "LTD", "RESTAURANT", "RESTAURANTS", "AND",
          "OF", "CHICAGO"}
# words too common to identify a business on their own (distinctive-word rule ignores them)
GENERIC = {"PIZZA", "PIZZERIA", "GRILL", "CAFE", "COFFEE", "KITCHEN", "TAQUERIA", "TACOS", "TACO", "BAR", "PUB",
           "TAVERN", "LOUNGE", "BAKERY", "DELI", "FOOD", "FOODS", "EXPRESS", "HOUSE", "SHOP", "CUISINE", "BBQ",
           "BURGER", "BURGERS", "CHICKEN", "FISH", "SUSHI", "THAI", "CHINESE", "MEXICAN", "ITALIAN", "INDIAN",
           "ASIAN", "FUSION", "AMERICAN", "BISTRO", "DINER", "EATERY", "TAP", "STEAKHOUSE", "WINGS", "SUBS", "SUB",
           "DONUTS", "DONUT", "ICE", "CREAM", "JUICE", "TEA", "MARKET", "STORE", "GROCERY", "BREAKFAST", "BRUNCH",
           "PLACE", "SPOT", "STATION", "CORNER", "CENTER", "BUFFET", "CATERING", "BANQUET", "HALL", "SPORTS",
           "BREWING", "BREWERY", "WINE", "COCKTAIL", "NOODLE", "NOODLES", "RAMEN", "PHO", "BAKESHOP", "GYROS",
           "HOT", "DOG", "DOGS", "BEEF", "SANDWICH", "SANDWICHES", "SALAD", "SOUP", "NEW", "LITTLE", "BIG",
           "GOLDEN", "ORIGINAL", "FAMOUS", "BEST", "CHI", "TOWN", "CITY", "WEST", "EAST", "NORTH", "SOUTH",
           # Chicago neighborhood / place words: shared place names don't identify a business
           "LINCOLN", "PARK", "LOGAN", "SQUARE", "WICKER", "PILSEN", "LOOP", "RIVER", "LAKEVIEW", "UPTOWN",
           "ANDERSONVILLE", "BUCKTOWN", "BRIDGEPORT", "HYDE", "STREETERVILLE", "GOLD", "COAST", "WRIGLEYVILLE",
           "ROGERS", "EDGEWATER", "AVONDALE", "HUMBOLDT", "BACK", "YARDS", "CHINATOWN", "GREEKTOWN", "VILLAGE",
           "UKRAINIAN", "PORTAGE", "IRVING", "ALBANY", "JEFFERSON", "BEVERLY", "SOUTHTOWN", "LITTLE", "ITALY",
           "WESTLOOP", "SOUTHLOOP", "LAKE", "SHORE", "MAGNIFICENT", "MILE", "NAVY", "PIER", "MIDWAY", "OHARE"}

ACCENTS_FROM = "ÁÀÂÄÃÅÉÈÊËÍÌÎÏÓÒÔÖÕÚÙÛÜÑÇáàâäãåéèêëíìîïóòôöõúùûüñç’‘´`"
ACCENTS_TO = "AAAAAAEEEEIIIIOOOOOUUUUNCaaaaaaeeeeiiiiooooouuuunc''''"


# ---------------------------------------------------------------------------
# Plain-Python matching helpers (also called directly by the tests)
# ---------------------------------------------------------------------------
def strip_accents(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def name_tokens(name) -> list:
    """Upper-case words of a business name, accents stripped, filler words removed."""
    if not name:
        return []
    s = strip_accents(name).upper().replace("&", " AND ")
    s = "".join(ch if ch.isalnum() or ch.isspace() else (" " if ch in "-/|.,:;()" else "") for ch in s)
    return [w for w in s.split() if w not in FILLER]


def norm_name(name) -> str:
    return "".join(name_tokens(name))


def clean_google_name(name) -> str:
    """Drop Google listing suffixes: 'Si-Pie Pizzeria - Lake View East' -> 'Si-Pie Pizzeria'."""
    if not name:
        return name
    cut = len(name)
    for sep in (" - ", " | ", " · ", ": ", " – ", " — "):
        i = name.find(sep)
        if i > 0:
            cut = min(cut, i)
    i = name.find("(")
    if i > 0:
        cut = min(cut, i)
    out = name[:cut].strip()
    return out if out else name


def jaro_winkler(a: str, b: str, prefix_scale: float = 0.1, max_prefix: int = 4, boost_threshold: float = 0.7) -> float:
    """Jaro-Winkler similarity, identical to DuckDB's jaro_winkler_similarity (boost when Jaro >= 0.7)."""
    if a == b:
        return 1.0
    la, lb = len(a), len(b)
    if la == 0 or lb == 0:
        return 0.0
    window = max(max(la, lb) // 2 - 1, 0)
    a_flags, b_flags = [False] * la, [False] * lb
    matches = 0
    for i, ch in enumerate(a):
        lo, hi = max(0, i - window), min(lb, i + window + 1)
        for j in range(lo, hi):
            if not b_flags[j] and b[j] == ch:
                a_flags[i] = b_flags[j] = True
                matches += 1
                break
    if matches == 0:
        return 0.0
    transpositions, k = 0, 0
    for i in range(la):
        if a_flags[i]:
            while not b_flags[k]:
                k += 1
            if a[i] != b[k]:
                transpositions += 1
            k += 1
    m = float(matches)
    # transpositions counted as whole pairs (integer half), as in Winkler's reference code and DuckDB's
    # jaro_winkler_similarity, so scores match notebook 03 exactly
    jaro = (m / la + m / lb + (m - transpositions // 2) / m) / 3.0
    if jaro < boost_threshold:
        return jaro
    prefix = 0
    for ca, cb in zip(a[:max_prefix], b[:max_prefix]):
        if ca != cb:
            break
        prefix += 1
    return jaro + prefix * prefix_scale * (1.0 - jaro)


def name_sim(name_a, name_b):
    """(score, rule) for two raw business names. Rules: exact, containment, whole_word, distinctive_words,
    jaro_winkler, empty. score >= NAME_MATCH = same name."""
    ta, tb = name_tokens(name_a), name_tokens(name_b)
    a, b = "".join(ta), "".join(tb)
    if not a or not b:
        return 0.0, "empty"
    if a == b:
        return 1.0, "exact"
    (s, ts), (l, tl) = sorted([(a, ta), (b, tb)], key=lambda x: (len(x[0]), x[0]))
    if len(s) >= 4 and len(s) >= 0.5 * len(l) and s in l:
        return 1.0, "containment"
    ds, dl = [w for w in ts if w not in GENERIC], [w for w in tl if w not in GENERIC]
    # whole-word containment: every word of the shorter name appears as a word in the longer one,
    # and the shorter name has at least one distinctive word ("DUNKIN" in "BASKIN ROBBINS DUNKIN DONUTS")
    if len(s) >= 4 and ds and set(ts) <= set(tl):
        return 1.0, "whole_word"
    # distinctive words: same set of non-generic words, at least one of 4+ characters
    # ("STANLEY'S KITCHEN & TAP" vs "STANLEY'S RESTAURANT")
    if ds and set(ds) == set(dl) and max(len(w) for w in ds) >= 4:
        return 0.9, "distinctive_words"
    return jaro_winkler(a, b), "jaro_winkler"


def cluster_names(names_with_counts):
    """Deterministic name clusters within one license. Input: [(name, n_inspections, last_date_str)].
    Names are visited by (count desc, last date desc, name asc); each joins the first existing cluster whose
    representative it matches (name_sim >= NAME_MATCH), else starts a new one. Returns {name: cluster_no}."""
    order = sorted(names_with_counts, key=lambda x: (-x[1], "" if x[2] is None else _neg_date(x[2]), x[0] or ""))
    reps, out = [], {}
    for name, _, _ in order:
        for k, rep in enumerate(reps):
            if name_sim(name, rep)[0] >= NAME_MATCH:
                out[name] = k
                break
        else:
            out[name] = len(reps)
            reps.append(name)
    return out


def _neg_date(d: str) -> str:
    # sort helper: later dates first, as strings
    return "".join(chr(255 - ord(c)) for c in d)


# ---------------------------------------------------------------------------
# Spark column helpers
# ---------------------------------------------------------------------------
def c_upper_clean(col):
    return F.nullif(F.upper(F.trim(F.translate(col, ACCENTS_FROM, ACCENTS_TO))), F.lit(""))


def addr_parts(col):
    """Address -> struct(num_lo, num_hi, dir, street). Same rules as notebook 03, 7.2."""
    s = F.upper(F.translate(F.coalesce(col, F.lit("")), ACCENTS_FROM, ACCENTS_TO))
    s = F.regexp_replace(s, r"[^A-Z0-9 -]", " ")
    s = F.regexp_replace(s, r"\s*-\s*", "-")
    s = F.regexp_replace(s, r"\bSAINT\b", "ST")
    s = F.trim(F.regexp_replace(s, r"\s+", " "))
    pat = r"^(\d+)(?:-(\d+))?\s+(?:(N|S|E|W|NORTH|SOUTH|EAST|WEST)\s+)?(AVENUE [A-Z]\b|ST [A-Z]+|[A-Z0-9]+)"
    lo = F.regexp_extract(s, pat, 1)
    hi = F.regexp_extract(s, pat, 2)
    d = F.regexp_extract(s, pat, 3)
    st = F.regexp_extract(s, pat, 4)
    lo_i = F.when(lo != "", lo.cast("int"))
    hi_i = F.when(hi != "", hi.cast("int"))
    hi_i = F.when(hi_i.isNull() | (hi_i < lo_i) | (hi_i - lo_i > 200), lo_i).otherwise(hi_i)
    return F.struct(lo_i.alias("num_lo"), hi_i.alias("num_hi"),
                    F.when(d != "", F.substring(d, 1, 1)).alias("dir"),
                    F.when(st != "", st).alias("street"))


def dist_m(lat1, lon1, lat2, lon2):
    r = F.lit(6371000.0)
    dlat, dlon = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2), 2)
    return 2 * r * F.asin(F.sqrt(a))


SIM_TYPE = T.StructType([T.StructField("sim", T.DoubleType()), T.StructField("sim_rule", T.StringType())])


@F.udf(SIM_TYPE)
def name_sim_udf(a, b, a2, b2):
    """Best of (google name vs dba) and (google name vs aka); exact/containment rules win ties via score order."""
    best = (0.0, "empty")
    for x in (a, a2):
        for y in (b, b2):
            if x and y:
                r = name_sim(x, y)
                if (r[0], r[1]) > best:
                    best = r
    return best


@F.udf(T.StringType())
def norm_name_udf(name):
    return norm_name(name)


@F.udf(T.MapType(T.StringType(), T.IntegerType()))
def cluster_udf(rows):
    return cluster_names([(r["name"], r["n"], r["last"]) for r in rows])


def pick(df: DataFrame, key: str, col: str, alias: str) -> DataFrame:
    """Most common non-null value of `col` per `key`; ties -> most recent date, then highest inspection_id."""
    g = (df.where(F.col(col).isNotNull()).groupBy(key, col)
         .agg(F.count(F.lit(1)).alias("_n"), F.max("inspection_date").alias("_d"), F.max("inspection_id").alias("_i")))
    w = Window.partitionBy(key).orderBy(F.desc("_n"), F.desc("_d"), F.desc("_i"), F.asc(col))
    return g.withColumn("_rk", F.row_number().over(w)).where("_rk = 1").select(key, F.col(col).alias(alias))


# ---------------------------------------------------------------------------
# Transforms
# ---------------------------------------------------------------------------
def read_bronze(spark, path) -> DataFrame:
    schema = T.StructType([T.StructField(c, T.StringType()) for c in BRONZE_COLS])
    return spark.read.schema(schema).json(path)


DUP_KEY = ["license_no", "address", "inspection_date", "inspection_type", "results", "_vh"]


def type_inspections(raw: DataFrame) -> DataFrame:
    """Bronze strings -> typed, trimmed columns (no rows dropped)."""
    return raw.select(
        F.col("inspection_id").cast("long").alias("inspection_id"),
        F.nullif(F.trim("dba_name"), F.lit("")).alias("dba_name"),
        F.nullif(F.trim("aka_name"), F.lit("")).alias("aka_name"),
        F.col("license_").cast("double").cast("long").alias("license_no"),
        F.nullif(F.trim("facility_type"), F.lit("")).alias("facility_type_raw"),
        F.lower(F.nullif(F.trim("facility_type"), F.lit(""))).alias("facility_norm"),
        F.nullif(F.trim("risk"), F.lit("")).alias("risk"),
        c_upper_clean(F.col("address")).alias("address"),
        c_upper_clean(F.col("city")).alias("city_raw"),
        c_upper_clean(F.col("state")).alias("state_raw"),
        F.nullif(F.trim("zip"), F.lit("")).alias("zip"),
        F.to_date(F.substring("inspection_date", 1, 10)).alias("inspection_date"),
        F.nullif(F.trim("inspection_type"), F.lit("")).alias("inspection_type"),
        F.col("results"),
        F.col("violations"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
    ).withColumn("_vh", F.md5(F.coalesce("violations", F.lit(""))))


def clean_inspections(raw: DataFrame, city: str) -> DataFrame:
    # exact duplicate reports: keep the lowest inspection_id
    df = (type_inspections(raw)
            .withColumn("_rn", F.row_number().over(Window.partitionBy(*DUP_KEY).orderBy("inspection_id")))
            .where("_rn = 1").drop("_rn", "_vh"))
    f = F.col("facility_norm")
    t = F.lower(F.coalesce(F.col("inspection_type"), F.lit("")))
    return (df
        .withColumn("facility_group",
                    F.when(f.like("%restaurant%"), "restaurant")
                     .when(f.like("%golden diner%"), "other")
                     .when(F.coalesce(f, F.lit("")).rlike(FOOD_RE), "other food service")
                     .when(f.isNull(), "missing").otherwise("other"))
        .withColumn("inspection_kind",
                    F.when(t.rlike(r"re-?\s?inspection|reinspection"), "re_inspection")
                     .when(t.startswith("canvas"), "canvass")
                     .when(t.contains("complaint") | t.contains("food poisoning"), "complaint_driven")
                     .when(t.contains("task force"), "other")
                     .when(t.startswith("license"), "license")
                     .when(t.contains("non-inspection") | t.contains("non inspection"), "administrative")
                     .otherwise("other"))
        .withColumn("is_graded", F.col("results").isin("Pass", "Pass w/ Conditions", "Fail"))
        .withColumn("is_oob", F.col("results") == "Out of Business")
        .withColumn("after_jul_2018", F.col("inspection_date") >= F.lit(PROC_CHANGE).cast("date"))
        .withColumn("city", F.lit(city)))


def dropped_have_twin(typed_all: DataFrame, kept: DataFrame) -> bool:
    kept = kept.withColumn("_vh", F.md5(F.coalesce("violations", F.lit(""))))
    dropped = typed_all.join(kept.select("inspection_id"), "inspection_id", "left_anti")
    k = kept.select(*[F.col(c).alias(f"k_{c}") for c in DUP_KEY], F.col("inspection_id").alias("k_id"))
    cond = [dropped[c].eqNullSafe(k[f"k_{c}"]) for c in DUP_KEY] + [k["k_id"] < dropped["inspection_id"]]
    twins = dropped.join(k, cond, "left_semi").count()
    return twins == dropped.count()


def key_inspections(insp: DataFrame) -> DataFrame:
    """Each inspection with its establishment key: license (address if 0/null) + name cluster within the license."""
    base = insp.withColumn(
        "base_key", F.when(F.col("license_no") > 0, F.col("license_no").cast("string"))
                     .otherwise(F.concat(F.lit("ADDR:"), F.coalesce("address", F.lit("?")))))
    # name clusters within each license (split when the business name changes)
    names = (base.withColumn("_name", F.coalesce("dba_name", F.lit("")))
             .groupBy("base_key", "_name")
             .agg(F.count(F.lit(1)).alias("n"), F.max("inspection_date").cast("string").alias("last")))
    cmap = (names.groupBy("base_key")
            .agg(F.collect_list(F.struct(F.col("_name").alias("name"), "n", "last")).alias("rows"))
            .select("base_key", cluster_udf("rows").alias("cmap")))
    base = (base.withColumn("_name", F.coalesce("dba_name", F.lit("")))
            .join(cmap, "base_key")
            .withColumn("cluster_no", F.element_at("cmap", F.col("_name")))
            .withColumn("estab_key", F.concat_ws("-", "base_key", F.col("cluster_no").cast("string")))
            .drop("cmap", "_name"))
    return base


def build_establishments(insp: DataFrame, keyed: DataFrame = None) -> DataFrame:
    base = keyed if keyed is not None else key_inspections(insp)
    k = "estab_key"
    agg = base.groupBy(k).agg(
        F.min("base_key").alias("base_key"),
        F.min("license_no").alias("license_no"),
        F.min("cluster_no").alias("cluster_no"),
        F.avg("latitude").alias("lat"),
        F.avg("longitude").alias("lon"),
        F.countDistinct("address").alias("n_addresses"),
        F.min("inspection_date").alias("first_insp"),
        F.max("inspection_date").alias("last_insp"),
        F.count(F.lit(1)).alias("n_insp"),
        F.sum((F.col("results") == "Fail").cast("int")).alias("n_fail"),
        F.sum(F.col("is_graded").cast("int")).alias("n_graded"),
        F.min(F.when(F.col("is_oob"), F.col("inspection_date"))).alias("first_oob_date"),
        F.max(F.when(F.col("is_oob"), F.col("inspection_date"))).alias("last_oob_date"),
        F.max(F.when(~F.col("is_oob"), F.col("inspection_date"))).alias("last_active_insp"),
        F.min("city").alias("city"),            # constant per run
    )
    for col, alias in [("dba_name", "dba_name"), ("aka_name", "aka_name"), ("address", "address"),
                       ("facility_group", "facility_group"), ("facility_norm", "facility_norm"), ("risk", "risk")]:
        agg = agg.join(pick(base, k, col, alias), k, "left")
    n_clusters = base.groupBy("base_key").agg(F.countDistinct("cluster_no").alias("n_names_in_license"))
    return (agg.join(n_clusters, "base_key", "left")
        .withColumn("final_oob_date", F.when(F.col("last_oob_date").isNotNull() &
                                             (F.col("last_active_insp").isNull() |
                                              (F.col("last_oob_date") > F.col("last_active_insp"))),
                                             F.col("last_oob_date")))
        .withColumn("reopened_after_oob", F.col("first_oob_date").isNotNull() &
                    (F.coalesce(F.col("last_active_insp"), F.lit("1900-01-01").cast("date")) > F.col("first_oob_date")))
        .withColumn("p", addr_parts(F.col("address")))
        .select("*", "p.*").drop("p")
        .withColumn("nname", norm_name_udf("dba_name")))


def google_chicago(business: DataFrame, reviews: DataFrame) -> DataFrame:
    """In-scope Chicago restaurants with their review window (same scope as gold restaurant_summary)."""
    rv = (reviews.where(F.col("review_ts") >= F.lit(MIN_DATE).cast("timestamp"))
          .groupBy("gmap_id").agg(
              F.min(F.when(F.col("review_month") <= F.lit(EFFECTIVE_END).cast("date"), F.col("review_month")))
               .alias("first_review_month"),
              F.max("review_month").alias("last_rev"),
              F.sum((F.col("review_month") <= F.lit(EFFECTIVE_END).cast("date")).cast("int")).alias("reviews_in_window"))
          .where("reviews_in_window > 0"))
    b = business.where(F.col("is_restaurant") & F.col("status").isin("open", "permanently_closed"))
    in_box = (F.col("latitude").between(CHI_BOX["lat_lo"], CHI_BOX["lat_hi"]) &
              F.col("longitude").between(CHI_BOX["lon_lo"], CHI_BOX["lon_hi"]))
    g = (b.join(rv, "gmap_id")
         .where((F.col("city") == "Chicago") | (F.col("city").isNull() & in_box))
         .select("gmap_id", "name", "address", "city", F.col("latitude").alias("lat"),
                 F.col("longitude").alias("lon"), "primary_category",
                 (F.col("status") == "permanently_closed").cast("int").alias("closed"),
                 "first_review_month", "last_rev", "reviews_in_window"))
    street = F.coalesce(
        F.nullif(F.regexp_extract("address", r",\s*([^,]+),\s*[^,]+,\s*[A-Z]{2}\s+\d{5}", 1), F.lit("")),
        F.nullif(F.trim(F.regexp_extract("address", r"^[^,]+,\s*([^,]+)", 1)), F.lit("")))
    clean = F.udf(clean_google_name, T.StringType())
    return (g.withColumn("g_street", street)
             .withColumn("p", addr_parts(F.col("g_street"))).select("*", "p.*").drop("p")
             .withColumn("name_clean", clean("name"))
             .withColumn("nname", norm_name_udf("name_clean"))
             .localCheckpoint())        # small (one row per Chicago restaurant); reused several times


def chain_keys(g: DataFrame, e: DataFrame) -> DataFrame:
    key = lambda c: F.regexp_replace(c, r"[0-9]", "")
    a = g.select(key(F.col("nname")).alias("chain_key"), "gmap_id").groupBy("chain_key").agg(F.count("*").alias("n"))
    b = e.select(key(F.col("nname")).alias("chain_key"), "estab_key").groupBy("chain_key").agg(F.count("*").alias("n"))
    return (a.unionByName(b).groupBy("chain_key").agg(F.max("n").alias("n"))
            .where((F.col("n") >= CHAIN_MIN) & (F.length("chain_key") >= 3)).select("chain_key"))


def candidates(g: DataFrame, e: DataFrame) -> DataFrame:
    gcols = ["gmap_id", "name", "name_clean", "g_street", "lat", "lon", "closed", "primary_category",
             "first_review_month", "last_rev", F.col("num_lo").alias("g_lo"), F.col("num_hi").alias("g_hi"),
             F.col("dir").alias("g_dir"), F.col("street").alias("g_street_key")]
    ecols = ["estab_key", "dba_name", "aka_name", "address", "facility_group", "first_insp", "last_insp",
             "n_insp", F.col("lat").alias("e_lat"), F.col("lon").alias("e_lon"),
             F.col("num_lo").alias("e_lo"), F.col("num_hi").alias("e_hi"), F.col("dir").alias("e_dir"),
             F.col("street").alias("e_street_key")]
    gs, es = g.select(*gcols), e.select(*ecols)
    addr = (gs.join(es, gs.g_street_key == es.e_street_key)
            .where((F.col("g_dir") == F.col("e_dir")) | F.col("g_dir").isNull() | F.col("e_dir").isNull())
            .where((F.col("g_lo") <= F.col("e_hi")) & (F.col("g_hi") >= F.col("e_lo")))
            .withColumn("method", F.lit("address")))
    # proximity: grid cells of ~0.001 deg; each restaurant looks at its 3 x 3 neighbourhood
    cell = 0.001
    ge = (gs.where(F.col("lat").isNotNull())
          .withColumn("cy", F.floor(F.col("lat") / cell)).withColumn("cx", F.floor(F.col("lon") / cell))
          .withColumn("dy", F.explode(F.array(F.lit(-1), F.lit(0), F.lit(1))))
          .withColumn("dx", F.explode(F.array(F.lit(-1), F.lit(0), F.lit(1))))
          .withColumn("cy", F.col("cy") + F.col("dy")).withColumn("cx", F.col("cx") + F.col("dx")).drop("dy", "dx"))
    ee = (es.where(F.col("e_lat").isNotNull())
          .withColumn("cy", F.floor(F.col("e_lat") / cell)).withColumn("cx", F.floor(F.col("e_lon") / cell)))
    prox = (ge.join(ee, ["cy", "cx"]).drop("cy", "cx")
            .withColumn("method", F.lit("proximity")))
    both = addr.unionByName(prox)
    both = (both.withColumn("dist", dist_m(F.col("lat"), F.col("lon"), F.col("e_lat"), F.col("e_lon")))
            .where((F.col("method") == "address") | (F.col("dist") <= PROX_M)))
    s = name_sim_udf(F.col("name_clean"), F.col("dba_name"), F.col("name"), F.col("aka_name"))
    overlap = ((F.col("first_insp") <= F.add_months("last_rev", OVERLAP_MONTHS)) &
               (F.col("last_insp") >= F.add_months("first_review_month", -OVERLAP_MONTHS)))
    return (both.withColumn("s", s).select("*", "s.*").drop("s")
            .withColumn("overlap", overlap)
            .withColumn("far", (F.col("method") == "address") & F.coalesce(F.col("dist") > FAR_M, F.lit(False)))
            .localCheckpoint())         # small (candidate pairs); scored once, reused by links and review


def build_links(cand: DataFrame, chains: DataFrame):
    """-> (restaurant_link, review_candidates, stats dict-able DataFrames)."""
    ck = F.regexp_replace(F.col("_nn"), r"[0-9]", "")
    cand = (cand.withColumn("_nn", norm_name_udf("name_clean")).withColumn("chain_key", ck).drop("_nn")
            .join(chains.withColumn("is_chain", F.lit(True)), "chain_key", "left")
            .withColumn("is_chain", F.coalesce("is_chain", F.lit(False))))
    named = cand.where(F.col("sim") >= NAME_MATCH)
    addr_named = named.where("method = 'address'").select("gmap_id").distinct().withColumn("_has_addr", F.lit(True))
    chain_block = (F.col("method") == "proximity") & F.col("is_chain") & F.col("g_lo").isNull()
    links = (named.join(addr_named, "gmap_id", "left")
             .where((F.col("method") == "address") | F.col("_has_addr").isNull())
             .drop("_has_addr"))
    blocked = links.where(chain_block)
    links = links.where(~chain_block).withColumn("credible", F.col("overlap") & ~F.col("far"))
    w = Window.partitionBy("gmap_id").orderBy(F.desc("last_insp"), F.desc("first_insp"), F.asc("estab_key"))
    latest = (links.where("credible").withColumn("_rk", F.row_number().over(w)).where("_rk = 1")
              .select("gmap_id", "estab_key").withColumn("is_latest", F.lit(True)))
    links = (links.join(latest, ["gmap_id", "estab_key"], "left")
             .withColumn("is_latest", F.coalesce("is_latest", F.lit(False)))
             .localCheckpoint())        # reused by the review reasons below

    linked = links.where("credible").select("gmap_id").distinct().withColumn("_linked", F.lit(True))
    c = cand.join(linked, "gmap_id", "left").withColumn("_linked", F.coalesce("_linked", F.lit(False)))
    rev = [
        c.where(~F.col("_linked") & (F.col("method") == "address") &
                (F.col("sim") >= GRAY_LO) & (F.col("sim") < NAME_MATCH)).withColumn("reason", F.lit("near_miss_same_address")),
        blocked.withColumn("reason", F.lit("chain_no_street_number")),
        links.where(~F.col("overlap") & ~F.col("far")).join(linked, "gmap_id", "left_anti")
             .withColumn("reason", F.lit("name_match_no_overlap")),
        links.where("far").join(linked, "gmap_id", "left_anti").withColumn("reason", F.lit("name_match_far")),
    ]
    wb = Window.partitionBy("gmap_id").orderBy(F.desc("sim"), F.asc("dist"), F.asc("estab_key"))
    rev.append(c.where(~F.col("_linked")).withColumn("_rk", F.row_number().over(wb)).where("_rk <= 3")
               .drop("_rk").withColumn("reason", F.lit("unlinked_best_candidates")))
    audit = (links.where("is_latest")
             .withColumn("_h", F.xxhash64("gmap_id", F.lit("audit-v1")))
             .withColumn("_rk", F.row_number().over(Window.orderBy("_h", "gmap_id"))).where(F.col("_rk") <= AUDIT_N)
             .drop("_h", "_rk").withColumn("reason", F.lit("audit_sample")))
    rev.append(audit)
    keep = ["gmap_id", "estab_key", "reason", "method", "sim", "sim_rule", "dist", "overlap", "far", "is_chain",
            "name", "name_clean", "g_street", "primary_category", "closed", "first_review_month", "last_rev",
            "dba_name", "aka_name", "address", "facility_group", "first_insp", "last_insp", "n_insp"]
    review = rev[0].select(*keep)
    for r in rev[1:]:
        review = review.unionByName(r.select(*keep))
    # one row per pair: the first reason in priority order
    order = ["near_miss_same_address", "chain_no_street_number", "name_match_no_overlap", "name_match_far",
             "unlinked_best_candidates", "audit_sample"]
    prio = F.create_map(*[x for i, r in enumerate(order) for x in (F.lit(r), F.lit(i))])[F.col("reason")]
    review = (review.withColumn("_p", prio)
              .withColumn("_rk", F.row_number().over(Window.partitionBy("gmap_id", "estab_key").orderBy("_p")))
              .where("_rk = 1").drop("_p", "_rk"))
    link_cols = ["gmap_id", "estab_key", "method", "sim", "sim_rule", "dist", "overlap", "far", "credible",
                 "is_latest", "is_chain", "closed", "first_review_month", "last_rev", "first_insp", "last_insp"]
    return links.select(*link_cols), review


def merge_agent(links: DataFrame, cand: DataFrame, agent: DataFrame, min_conf: float):
    """Add pairs the match QC agent accepted (same_business, confidence >= min_conf) as method = 'agent' links.
    Audit-sample pairs (already rule links) are only measured, never changed. Latest license recomputed.
    Returns (links, stats DataFrame of the agent decisions with how each was used)."""
    a = agent.select("gmap_id", "estab_key", F.col("reason").alias("agent_review_reason"),
                     F.col("same_business").alias("agent_same"), F.col("confidence").alias("agent_conf"))
    best = Window.partitionBy("gmap_id", "estab_key").orderBy(F.asc(F.col("method") == "proximity"), F.asc("dist"))
    c = (cand.withColumn("_rk", F.row_number().over(best)).where("_rk = 1").drop("_rk")
         .select("gmap_id", "estab_key", "sim", "sim_rule", "dist", "overlap", "far", "closed",
                 "first_review_month", "last_rev", "first_insp", "last_insp"))
    joined = a.join(c, ["gmap_id", "estab_key"], "left")
    use = (F.col("agent_same") & (F.col("agent_conf") >= min_conf) & (F.col("agent_review_reason") != "audit_sample")
           & F.col("sim").isNotNull())
    stats = joined.withColumn("used", F.when(F.col("sim").isNull(), "pair_not_found")
                                       .when(F.col("agent_review_reason") == "audit_sample", "audit_only")
                                       .when(~F.col("agent_same"), "rejected")
                                       .when(F.col("agent_conf") < min_conf, "low_confidence")
                                       .when(use, "added").otherwise("other"))
    new = (joined.where(use)
           .join(links.select("gmap_id", "estab_key"), ["gmap_id", "estab_key"], "left_anti")
           .select("gmap_id", "estab_key", F.lit("agent").alias("method"), "sim", "sim_rule", "dist", "overlap",
                   "far", F.lit(True).alias("credible"), F.lit(False).alias("is_latest"),
                   F.lit(None).cast("boolean").alias("is_chain"), "closed", "first_review_month", "last_rev",
                   "first_insp", "last_insp"))
    allk = links.unionByName(new).drop("is_latest")
    w = Window.partitionBy("gmap_id").orderBy(F.desc("last_insp"), F.desc("first_insp"), F.asc("estab_key"))
    latest = (allk.where("credible").withColumn("_rk", F.row_number().over(w)).where("_rk = 1")
              .select("gmap_id", "estab_key").withColumn("is_latest", F.lit(True)))
    allk = (allk.join(latest, ["gmap_id", "estab_key"], "left")
            .withColumn("is_latest", F.coalesce("is_latest", F.lit(False))).localCheckpoint())
    return allk, stats.select("gmap_id", "estab_key", "agent_review_reason", "agent_same", "agent_conf", "used")


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------
def write_city(df: DataFrame, path: str):
    df.write.mode("overwrite").partitionBy("city").parquet(path)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--inspections", required=True, help="bronze inspections file (or glob) for one city")
    p.add_argument("--silver", required=True, help="silver base path (reads business/ and reviews/, writes the rest)")
    p.add_argument("--report-out", help="base path for the JSON report (default: <silver>/_reports)")
    p.add_argument("--city", default="chicago")
    p.add_argument("--state", default="IL", help="Google state partition holding the city's restaurants")
    p.add_argument("--partitions", type=int, default=16)
    p.add_argument("--agent-review", help="match QC agent decisions (link_review.parquet file); adds accepted pairs")
    p.add_argument("--agent-min-confidence", type=float, default=0.75,
                   help="agent 'same business' answers below this confidence go to manual review, not into links")
    args = p.parse_args()

    spark = (SparkSession.builder.appName(f"silver_inspections_{args.city}")
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", args.partitions)
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")   # leave other cities alone
             .getOrCreate())
    out = lambda t: f"{args.silver}/{t}"
    rd = lambda t: spark.read.option("basePath", out(t)).parquet(f"{out(t)}/city={args.city}")

    raw = read_bronze(spark, args.inspections).repartition(args.partitions)
    raw_rows = raw.count()
    raw_ids = raw.select(F.col("inspection_id").cast("long").alias("inspection_id"))
    raw_ids_unique = raw_ids.distinct().count() == raw_rows
    write_city(clean_inspections(raw, args.city), out("food_inspections"))
    insp = rd("food_inspections")

    keyed = key_inspections(insp).localCheckpoint()            # name clusters computed once
    write_city(keyed.select("inspection_id", "estab_key", "city"), out("inspection_estab"))
    write_city(build_establishments(insp, keyed), out("establishments"))
    est = rd("establishments")

    business = spark.read.parquet(f"{args.silver}/business").where(F.col("state") == args.state)
    reviews = (spark.read.parquet(f"{args.silver}/reviews").where(F.col("state") == args.state)
               .select("gmap_id", "review_ts", "review_month"))
    g = google_chicago(business, reviews)
    cand = candidates(g, est)
    links, review = build_links(cand, chain_keys(g, est))
    agent_stats = None
    if args.agent_review:
        agent = spark.read.parquet(args.agent_review)
        links, agent_stats = merge_agent(links, cand, agent, args.agent_min_confidence)
        agent_stats = agent_stats.localCheckpoint()
    write_city(links.withColumn("city", F.lit(args.city)), out("restaurant_link"))
    write_city(review.withColumn("city", F.lit(args.city)), out("link_review_candidates"))
    links, review = rd("restaurant_link"), rd("link_review_candidates")

    # ---- report + checks (computed from what was written) ----
    def counts(df, col):
        return {str(r[col]): r["count"] for r in df.groupBy(col).count().orderBy(col).collect()}
    n_insp = insp.count()
    g_cnt = g.groupBy("closed").count().collect()
    linked = links.where("credible").select("gmap_id", "closed").distinct()
    lk = {r["closed"]: r["count"] for r in linked.groupBy("closed").count().collect()}
    gk = {r["closed"]: r["count"] for r in g_cnt}
    has_cand = cand.select("gmap_id").distinct()
    report = {
        "city": args.city,
        "bronze_rows": raw_rows,
        "inspections": n_insp,
        "duplicates_dropped": raw_rows - n_insp,
        "facility_group": counts(insp, "facility_group"),
        "inspection_kind": counts(insp, "inspection_kind"),
        "establishments": est.count(),
        "licenses_split_on_name_change": est.where("n_names_in_license > 1").select("base_key").distinct().count(),
        "google_chicago_restaurants": sum(gk.values()),
        "google_chicago_closed": gk.get(1, 0),
        "linked_restaurants": sum(lk.values()),
        "link_rate": sum(lk.values()) / max(sum(gk.values()), 1),
        "link_rate_closed": lk.get(1, 0) / max(gk.get(1, 0), 1),
        "link_rate_open": lk.get(0, 0) / max(gk.get(0, 0), 1),
        "links_by_method": counts(links.where("is_latest"), "method"),
        "links_by_rule": counts(links.where("is_latest"), "sim_rule"),
        "review_candidates_by_reason": counts(review, "reason"),
        "agent_min_confidence": args.agent_min_confidence if args.agent_review else None,
        "agent_decisions_used": counts(agent_stats, "used") if agent_stats is not None else None,
        "agent_audit_confirmed": (agent_stats.where("used = 'audit_only'").agg(F.avg(F.col("agent_same").cast("double")))
                                  .first()[0] if agent_stats is not None else None),
        "no_candidate_restaurants": g.select("gmap_id").join(has_cand, "gmap_id", "left_anti").count(),
    }
    checks = {
        "inspection_id_unique": insp.select("inspection_id").distinct().count() == n_insp,
        "raw_inspection_id_unique": raw_ids_unique,
        # every dropped report has a kept twin with the same license, address, date, type, result and violations
        "dropped_rows_have_kept_twin": dropped_have_twin(type_inspections(raw), insp),
        "estab_key_unique": est.select("estab_key").distinct().count() == report["establishments"],
        "links_point_to_establishments": links.join(est, "estab_key", "left_anti").count() == 0,
        "one_latest_per_linked_restaurant":
            links.where("is_latest").groupBy("gmap_id").count().where("count > 1").count() == 0,
        "dates_in_range": insp.where((F.col("inspection_date") < "2009-01-01") |
                                     (F.col("inspection_date") > F.current_date())).count() == 0,
    }
    report["checks"] = checks
    report["checks_passed"] = all(checks.values())
    text = json.dumps(report, indent=2, default=str, sort_keys=True)
    print(text)
    base = args.report_out or f"{args.silver}/_reports"
    spark.createDataFrame([(text,)], "json string").coalesce(1).write.mode("overwrite") \
        .text(f"{base}/silver_inspections_{args.city}")
    spark.stop()
    if not report["checks_passed"]:
        raise SystemExit(f"Hard checks failed: {[k for k, v in checks.items() if not v]}")


if __name__ == "__main__":
    main()
