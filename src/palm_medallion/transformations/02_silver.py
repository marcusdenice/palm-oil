# Databricks notebook source
# MAGIC %md
# MAGIC #### Silver: cleaned, typed, deduplicated
# MAGIC Two steps, so data-quality checks run on every source row *before* deduplication:
# MAGIC
# MAGIC | Table | Grain | What it does |
# MAGIC |---|---|---|
# MAGIC | `branded_food_clean` | one row per source row | joins in the product description, fixes types, normalizes barcodes, flags palm oil, drops bad rows |
# MAGIC | `product_release` | one row per barcode per release | keeps the most recently modified row when a barcode appears more than once in a release |
# MAGIC
# MAGIC **Rules**
# MAGIC - **Barcode:** digits only, left-padded to 14 digits (GTIN-14). Bronze has 8-14 digit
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

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("palm.catalog")
BRONZE = f"{CATALOG}.{spark.conf.get('palm.bronze_schema')}"
SILVER = f"{CATALOG}.{spark.conf.get('palm.silver_schema')}"
OLD_RELEASE = spark.conf.get("palm.old_release")
NEW_RELEASE = spark.conf.get("palm.new_release")


# Palm oil's other names on labels. Group number = palm_evidence_rank (1 = strongest).
# Java regular expressions, matched against lower-case, single-spaced ingredient text.
# scripts/filter_palm_release.py keeps a broader superset of these: keep it in step
# if you add a term that doesn't contain "palm".
PALM_TERMS = {
    1: {  # named palm
        "palm": r"\bpalm\b",  # palm oil, palm kernel oil, palm fruit oil, palm stearin...
        "palmolein": r"palmolein",
        "palmkernel/palmfruit": r"palm(kernel|fruit)",
        "elaeis guineensis": r"elaeis",  # the oil palm's scientific name
    },
    2: {  # palm derivative
        "palmitate": r"palmitate",  # vitamin A palmitate, ascorbyl palmitate
        "palmitic acid": r"palmitic",
        "palmityl": r"palmityl",
        "palmate": r"\bpalmate\b",
    },
    3: {  # possible palm
        "mono- and diglycerides": r"mono[- ]?\s*(and|&)?\s*di-?\s*glycerides|monoglycerides|diglycerides",
        # "vegetable oil" NOT followed by a bracket naming the oils, e.g. "(canola, soybean)"
        "unnamed vegetable oil/fat": r"vegetable (oil|fat|shortening)s?\b(?!\s*\()",
        "interesterified/fractionated fat": r"interesterified|fractionated",
        "stearic acid": r"stearic acid",
        "sodium stearoyl lactylate": r"stearoyl lactylate",
    },
}
EVIDENCE_LABELS = {1: "named palm", 2: "palm derivative", 3: "possible palm"}


def palm_terms_found(text):
    """Array of the PALM_TERMS names found in the text (empty array if none)."""
    found = [
        F.when(text.rlike(pattern), F.lit(name))
        for group in PALM_TERMS.values()
        for name, pattern in group.items()
    ]
    return F.filter(F.array(*found), lambda x: x.isNotNull())


def palm_evidence_rank(text):
    """Strongest PALM_TERMS group found: 1, 2 or 3, or NULL when none."""
    rank = F.lit(None).cast("int")
    for group in sorted(PALM_TERMS, reverse=True):  # 3, 2, 1: the strongest wins
        rank = F.when(text.rlike("|".join(PALM_TERMS[group].values())), F.lit(group)).otherwise(rank)
    return rank


def clean_text(column: str):
    """Trim spaces; turn empty strings into NULL."""
    return F.nullif(F.trim(F.col(column)), F.lit(""))

# COMMAND ----------

@dp.materialized_view(
    name=f"{SILVER}.branded_food_clean",
    comment="Cleaned USDA branded food rows with palm oil flags. One row per source row per release.",
)
@dp.expect_or_drop("has_barcode", "gtin14 IS NOT NULL")
@dp.expect_or_drop("barcode_is_14_digits", "gtin14 RLIKE '^[0-9]{14}$'")
@dp.expect_or_drop("release_in_scope", f"release IN ('{OLD_RELEASE}', '{NEW_RELEASE}')")
@dp.expect("has_ingredients", "ingredients IS NOT NULL")
@dp.expect("has_description", "description IS NOT NULL")
def branded_food_clean():
    branded = spark.read.table(f"{BRONZE}.usda_branded_food")
    food = spark.read.table(f"{BRONZE}.usda_food").select(
        "fdc_id", "release", "description", "publication_date"
    )

    ingredients_norm = F.regexp_replace(F.lower(clean_text("ingredients")), r"\s+", " ")
    digits = F.regexp_replace(F.col("gtin_upc"), "[^0-9]", "")

    evidence_rank = palm_evidence_rank(ingredients_norm)
    evidence_label = F.element_at(
        F.create_map(*[F.lit(x) for kv in EVIDENCE_LABELS.items() for x in kv]), evidence_rank
    )

    return (
        branded.join(food, ["fdc_id", "release"], "left")
        .select(
            F.col("fdc_id").cast("bigint").alias("fdc_id"),
            F.col("release"),
            F.to_date(F.concat(F.col("release"), F.lit("-01"))).alias("release_date"),
            F.when(digits != "", F.lpad(digits, 14, "0")).alias("gtin14"),
            F.col("gtin_upc").alias("gtin_upc_raw"),
            F.coalesce(clean_text("brand_name"), clean_text("brand_owner")).alias("brand"),
            clean_text("brand_owner").alias("brand_owner"),
            clean_text("subbrand_name").alias("subbrand_name"),
            clean_text("description").alias("description"),
            clean_text("branded_food_category").alias("branded_food_category"),
            clean_text("data_source").alias("data_source"),
            clean_text("market_country").alias("market_country"),
            clean_text("ingredients").alias("ingredients"),
            ingredients_norm.alias("ingredients_normalized"),
            (F.coalesce(evidence_rank, F.lit(0)) == 1).alias("has_palm_oil"),
            evidence_rank.alias("palm_evidence_rank"),
            evidence_label.alias("palm_evidence"),
            palm_terms_found(ingredients_norm).alias("palm_terms"),
            F.to_date("modified_date").alias("modified_date"),
            F.to_date("available_date").alias("available_date"),
            F.to_date("discontinued_date").alias("discontinued_date"),
            F.to_date("publication_date").alias("publication_date"),
            F.col("source_file"),
        )
    )

# COMMAND ----------

@dp.materialized_view(
    name=f"{SILVER}.product_release",
    comment="One row per product (GTIN-14) per USDA release: the most recently modified label.",
)
def product_release():
    latest_first = Window.partitionBy("gtin14", "release").orderBy(
        F.col("modified_date").desc_nulls_last(), F.col("fdc_id").desc()
    )
    return (
        spark.read.table(f"{SILVER}.branded_food_clean")
        .withColumn("_row", F.row_number().over(latest_first))
        .filter("_row = 1")
        .drop("_row")
    )
