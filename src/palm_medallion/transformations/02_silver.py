# Databricks notebook source
# MAGIC %md
# MAGIC #### Silver: cleaned, typed, deduplicated
# MAGIC Two steps, so data-quality checks run on every source row *before* deduplication:
# MAGIC
# MAGIC | Table | Grain | What it does |
# MAGIC |---|---|---|
# MAGIC | `branded_food_clean` | one row per source row | joins in the product description, fixes types, normalizes barcodes, tags palm evidence, drops bad rows |
# MAGIC | `product_release` | one row per barcode per release | keeps the most recently modified row when a barcode appears more than once in a release |
# MAGIC
# MAGIC **Rules**
# MAGIC - **Barcode:** digits only, left-padded to 14 digits (GTIN-14). The raw data has 8-14 digit
# MAGIC   barcodes, so the same product can otherwise appear under two lengths.
# MAGIC - **Brand:** `brand_name`, falling back to `brand_owner` when it's blank
# MAGIC   (the 2019 release has no `brand_name` column at all).
# MAGIC - **Palm evidence:** every ingredient list is checked against `PALM_TERMS` below. The
# MAGIC   strongest group found becomes `palm_evidence` (1 = strongest):
# MAGIC
# MAGIC   | Rank | `palm_evidence` | Examples | Meaning |
# MAGIC   |---|---|---|---|
# MAGIC   | 1 | `named palm` | palm oil, palm kernel oil, palmolein, *Elaeis guineensis* | Certainly palm oil |
# MAGIC   | 2 | `palm derivative` | vitamin A palmitate, ascorbyl palmitate, palmitic acid | Palm-sourced, tiny amounts (mostly vitamins) |
# MAGIC   | 3 | `possible palm` | mono- and diglycerides, unnamed vegetable oil/fat, interesterified fat | Often palm, can't be confirmed |
# MAGIC
# MAGIC   `has_palm_oil` = rank 1 only. That's the headline measure.
# MAGIC - **Cut-off ingredient lists:** some labels (mostly in the 2019 release) stop at exactly
# MAGIC   255 characters, mid-word. Palm oil later in the list is then invisible, so these rows
# MAGIC   are flagged with `ingredients_cut_off` and gold treats them with care.
# MAGIC
# MAGIC **Materialized view** (used for both tables): a table the pipeline fully recalculates
# MAGIC from its source tables on each run, like `CREATE OR REPLACE TABLE ... AS SELECT`.

# COMMAND ----------

# ---------------------------------------------------------------------------
# IMPORTS AND SETTINGS
# ---------------------------------------------------------------------------
from pyspark import pipelines as dp     # pipeline toolkit: @dp.materialized_view, @dp.expect...
from pyspark.sql import Window          # for "per group" calculations, like SQL's OVER (PARTITION BY ...)
from pyspark.sql import functions as F  # Spark's SQL functions, used as F.trim(...), F.lower(...), etc.

# Settings from databricks.yml, passed in by the pipeline (see resources/palm_medallion.pipeline.yml).
CATALOG = spark.conf.get("palm.catalog")                         # "palm"
BRONZE = f"{CATALOG}.{spark.conf.get('palm.bronze_schema')}"     # "palm.bronze"
SILVER = f"{CATALOG}.{spark.conf.get('palm.silver_schema')}"     # "palm.silver"
OLD_RELEASE = spark.conf.get("palm.old_release")                 # "2019-12"
NEW_RELEASE = spark.conf.get("palm.new_release")                 # "2026-10"

# COMMAND ----------

# ---------------------------------------------------------------------------
# PALM TERM LIST
# Palm oil's other names on labels, in three groups. The group number is the
# evidence rank: 1 = strongest evidence.
#
# Each term is a "regular expression" (regex): a text pattern. The ones used here:
#   \b        a word boundary, so \bpalm\b matches "palm" as a whole word but
#             not inside "palmitate"
#   (a|b)     either a or b
#   ?         the thing before it is optional ("oils?" = "oil" or "oils")
#   \s*       any number of spaces
#   (?!\s*\() "NOT followed by a bracket": used for "vegetable oil" so that
#             "vegetable oil (canola, soybean)", where the oils are named, doesn't count
#
# The patterns are matched against ingredient text that has already been
# lower-cased and had repeated spaces squeezed to one (see ingredients_norm below).
#
# scripts/filter_palm_release.py keeps a broader version of this list. If you add
# a term here that doesn't contain "palm", add it there too.
# ---------------------------------------------------------------------------
PALM_TERMS = {
    1: {  # named palm: the label says palm oil outright
        "palm": r"\bpalm\b",  # palm oil, palm kernel oil, palm fruit oil, palm stearin...
        "palmolein": r"palmolein",  # palm olein written as one word
        "palmkernel/palmfruit": r"palm(kernel|fruit)",  # "palmkernel", "palmfruit" written as one word
        "elaeis guineensis": r"elaeis",  # the oil palm's scientific name
    },
    2: {  # palm derivative: made from palm oil, usually in tiny amounts
        "palmitate": r"palmitate",  # vitamin A palmitate, ascorbyl palmitate
        "palmitic acid": r"palmitic",
        "palmityl": r"palmityl",
        "palmate": r"\bpalmate\b",  # e.g. sodium palmate
    },
    3: {  # possible palm: often made from palm oil, but the label doesn't say
        "mono- and diglycerides": r"mono[- ]?\s*(and|&)?\s*di-?\s*glycerides|monoglycerides|diglycerides",
        "unnamed vegetable oil/fat": r"vegetable (oil|fat|shortening)s?\b(?!\s*\()",
        "interesterified/fractionated fat": r"interesterified|fractionated",
        "stearic acid": r"stearic acid",
        "sodium stearoyl lactylate": r"stearoyl lactylate",
    },
}


def palm_terms_found(text):
    """
    Returns a list (array) of the names of every PALM_TERMS term found in the text,
    e.g. ["palm", "mono- and diglycerides"], or an empty list if none.
    Saved in the palm_terms column, so any product's result can be checked by eye.
    """
    # One check per term: if the pattern matches, give the term's name, otherwise NULL.
    found = [
        F.when(text.rlike(pattern), F.lit(name))  # rlike = "matches this regex"
        for group in PALM_TERMS.values()
        for name, pattern in group.items()
    ]
    # Put all the results in one list, then drop the NULLs (the terms not found).
    return F.filter(F.array(*found), lambda x: x.isNotNull())


def palm_evidence_rank(text):
    """
    Returns the strongest evidence group found in the text: 1, 2 or 3,
    or NULL when no palm term is found.

    Works like this SQL:
        CASE WHEN text matches any group 1 term THEN 1
             WHEN text matches any group 2 term THEN 2
             WHEN text matches any group 3 term THEN 3
        END
    """
    rank = F.lit(None).cast("int")  # start with NULL (= nothing found)
    # Build the CASE from the weakest group up (3, then 2, then 1), wrapping each
    # new WHEN around the previous one, so group 1 ends up checked first and wins.
    for group in sorted(PALM_TERMS, reverse=True):
        # "|" joins the group's patterns into one: "matches term A OR term B OR ..."
        any_term_in_group = "|".join(PALM_TERMS[group].values())
        rank = F.when(text.rlike(any_term_in_group), F.lit(group)).otherwise(rank)
    return rank


def clean_text(column: str):
    """
    Trims spaces from both ends of a text column and turns empty text into NULL.
    SQL equivalent: NULLIF(TRIM(column), '')
    """
    return F.nullif(F.trim(F.col(column)), F.lit(""))

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: branded_food_clean
# One row per bronze row: typed, cleaned, with palm evidence added.
# ---------------------------------------------------------------------------

# Creates the table palm.silver.branded_food_clean from this function's result.
@dp.materialized_view(
    name=f"{SILVER}.branded_food_clean",
    comment="Cleaned USDA branded food rows with palm evidence. One row per source row per release.",
)
# Data quality checks. expect_or_drop REMOVES rows that fail and counts them;
# plain expect keeps the rows and only counts them. Counts show in the pipeline UI.
@dp.expect_or_drop("has_barcode", "gtin14 IS NOT NULL")                 # no barcode -> can't compare releases
@dp.expect_or_drop("barcode_is_14_digits", "gtin14 RLIKE '^[0-9]{14}$'")  # exactly 14 digits, nothing else
@dp.expect_or_drop("release_in_scope", f"release IN ('{OLD_RELEASE}', '{NEW_RELEASE}')")  # only the two releases compared
@dp.expect("has_ingredients", "ingredients IS NOT NULL")   # kept, but worth knowing how many are blank
@dp.expect("has_description", "description IS NOT NULL")  # kept: product name missing in food.csv
def branded_food_clean():
    # Read the two bronze tables. usda_food is narrowed to the columns needed.
    branded = spark.read.table(f"{BRONZE}.usda_branded_food")
    food = spark.read.table(f"{BRONZE}.usda_food").select(
        "fdc_id", "release", "description", "publication_date"
    )

    # Ingredient text prepared for matching: trimmed, lower-case, and every run of
    # spaces/line breaks squeezed to a single space.
    # SQL: REGEXP_REPLACE(LOWER(TRIM(ingredients)), '\\s+', ' ')
    ingredients_norm = F.regexp_replace(F.lower(clean_text("ingredients")), r"\s+", " ")

    # The barcode with everything except digits removed (spaces, dashes...).
    digits = F.regexp_replace(F.col("gtin_upc"), "[^0-9]", "")

    # Palm evidence rank (1, 2, 3 or NULL), and its label.
    evidence_rank = palm_evidence_rank(ingredients_norm)
    evidence_label = (
        F.when(evidence_rank == 1, "named palm")
        .when(evidence_rank == 2, "palm derivative")
        .when(evidence_rank == 3, "possible palm")
    )

    return (
        # LEFT JOIN: keep every label row, and add the product name from usda_food
        # where the same fdc_id + release exists there.
        branded.join(food, ["fdc_id", "release"], "left")
        # The output columns. .alias("x") = SQL's "AS x".
        .select(
            # USDA's ID for this version of the product, as a number.
            F.col("fdc_id").cast("bigint").alias("fdc_id"),
            # Release label, e.g. "2026-10", and the same as a real date (2026-10-01).
            F.col("release"),
            F.to_date(F.concat(F.col("release"), F.lit("-01"))).alias("release_date"),
            # Barcode as GTIN-14: digits padded with zeros on the left to 14 digits,
            # so "51651092197" and "00051651092197" become the same value.
            # NULL when the barcode had no digits at all.
            F.when(digits != "", F.lpad(digits, 14, "0")).alias("gtin14"),
            # The barcode exactly as USDA wrote it, kept for checking.
            F.col("gtin_upc").alias("gtin_upc_raw"),
            # Brand: brand_name if present, otherwise brand_owner (SQL: COALESCE).
            F.coalesce(clean_text("brand_name"), clean_text("brand_owner")).alias("brand"),
            # Text columns, trimmed and with blanks turned into NULL.
            clean_text("brand_owner").alias("brand_owner"),
            clean_text("subbrand_name").alias("subbrand_name"),
            clean_text("description").alias("description"),
            clean_text("branded_food_category").alias("branded_food_category"),
            clean_text("data_source").alias("data_source"),
            clean_text("market_country").alias("market_country"),
            clean_text("ingredients").alias("ingredients"),
            ingredients_norm.alias("ingredients_normalized"),
            # TRUE when the ingredient text is exactly 255 characters long: USDA cut the
            # list off there, so anything after that point (maybe palm oil) is missing.
            # Measured on the raw text, before trimming.
            (F.length(F.col("ingredients")) == 255).alias("ingredients_cut_off"),
            # TRUE only when palm oil is named on the label (evidence rank 1).
            # COALESCE turns "nothing found" (NULL) into 0, so the result is FALSE, not NULL.
            (F.coalesce(evidence_rank, F.lit(0)) == 1).alias("has_palm_oil"),
            # Strongest evidence found (1/2/3), its label, and which terms matched.
            evidence_rank.alias("palm_evidence_rank"),
            evidence_label.alias("palm_evidence"),
            palm_terms_found(ingredients_norm).alias("palm_terms"),
            # Date text ("2020-10-02") turned into real DATE values.
            F.to_date("modified_date").alias("modified_date"),
            F.to_date("available_date").alias("available_date"),
            F.to_date("discontinued_date").alias("discontinued_date"),
            F.to_date("publication_date").alias("publication_date"),
            # Which file the row came from (from bronze).
            F.col("source_file"),
        )
    )

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: product_release
# One row per product (gtin14) per release. Some barcodes appear several times
# in one release; this keeps only the most recently modified label.
#
# SQL equivalent:
#   SELECT * FROM (
#     SELECT *, ROW_NUMBER() OVER (
#                 PARTITION BY gtin14, release
#                 ORDER BY modified_date DESC NULLS LAST, fdc_id DESC) AS _row
#     FROM branded_food_clean)
#   WHERE _row = 1
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{SILVER}.product_release",
    comment="One row per product (GTIN-14) per USDA release: the most recently modified label.",
)
def product_release():
    # For each barcode in each release, sort its rows newest first:
    # latest modified_date first (rows with no date last), then the highest
    # fdc_id as a tie-breaker (USDA gives newer records higher IDs).
    latest_first = Window.partitionBy("gtin14", "release").orderBy(
        F.col("modified_date").desc_nulls_last(), F.col("fdc_id").desc()
    )
    return (
        spark.read.table(f"{SILVER}.branded_food_clean")
        # Number the rows within each barcode + release: 1 = newest.
        .withColumn("_row", F.row_number().over(latest_first))
        # Keep only the newest row, then remove the helper column.
        .filter("_row = 1")
        .drop("_row")
    )
