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
# MAGIC **Rules (from `docs/data_exploration` and `notebooks/01_bronze/03_bronze_profile`)**
# MAGIC - **Barcode:** digits only, left-padded to 14 digits (GTIN-14). Bronze has 8-14 digit
# MAGIC   barcodes, so the same product can otherwise appear under two lengths.
# MAGIC - **Brand:** `brand_name`, falling back to `brand_owner` when it's blank.
# MAGIC - **Palm oil:** the *word* "palm" (palm oil, palm kernel oil, palm fruit oil, palm stearin...).
# MAGIC   A plain `LIKE '%palm%'` also matches "palmitate" and "palmitic", which are vitamins and
# MAGIC   preservatives, not palm oil.
# MAGIC - **Unspecified oil:** "vegetable oil" without a named oil could hide palm oil, so it's
# MAGIC   flagged separately rather than counted as "no palm".

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("palm.catalog")
BRONZE = f"{CATALOG}.{spark.conf.get('palm.bronze_schema')}"
SILVER = f"{CATALOG}.{spark.conf.get('palm.silver_schema')}"
CATEGORIES = [c.strip() for c in spark.conf.get("palm.categories").split(",")]
CATEGORY_LIST_SQL = ", ".join("'" + c.replace("'", "''") + "'" for c in CATEGORIES)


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
@dp.expect_or_drop("category_in_scope", f"branded_food_category IN ({CATEGORY_LIST_SQL})")
@dp.expect("has_ingredients", "ingredients IS NOT NULL")
@dp.expect("has_description", "description IS NOT NULL")
def branded_food_clean():
    branded = spark.read.table(f"{BRONZE}.usda_branded_food")
    food = spark.read.table(f"{BRONZE}.usda_food").select(
        "fdc_id", "release", "description", "publication_date"
    )

    ingredients_norm = F.regexp_replace(F.lower(clean_text("ingredients")), r"\s+", " ")
    digits = F.regexp_replace(F.col("gtin_upc"), "[^0-9]", "")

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
            ingredients_norm.rlike(r"\bpalm\b").alias("has_palm_oil"),
            (
                ~ingredients_norm.rlike(r"\bpalm\b")
                & ingredients_norm.rlike(r"\bvegetable oils?\b")
            ).alias("has_unspecified_vegetable_oil"),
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
