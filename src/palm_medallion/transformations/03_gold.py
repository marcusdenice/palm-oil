# Databricks notebook source
# MAGIC %md
# MAGIC #### Gold: palm products in the newest release, compared with the old release
# MAGIC **Question:** of the products with palm in their ingredients today, which ones
# MAGIC *added* it since the old release?
# MAGIC
# MAGIC Every product with any palm evidence in the **new** release (see `02_silver` for the
# MAGIC evidence levels) gets one `palm_status`, judged at its new evidence level:
# MAGIC
# MAGIC | `palm_status` | Meaning |
# MAGIC |---|---|
# MAGIC | `added` | in the old release with **weaker or no** palm evidence (e.g. no palm then, named palm oil now) |
# MAGIC | `unclear` | like `added`, but the old ingredient list was **cut off** at 255 characters, so palm oil may have been there, just not visible |
# MAGIC | `had already` | in the old release with the same or stronger evidence |
# MAGIC | `new product` | barcode not in the old release at all |
# MAGIC
# MAGIC | Table | Grain |
# MAGIC |---|---|
# MAGIC | `palm_products` | one row per product (GTIN-14) with palm evidence in the new release |
# MAGIC | `palm_added_products` | **the main result:** products that added palm |
# MAGIC | `palm_summary` | counts per evidence level and status |
# MAGIC | `palm_status_by_category` | counts per category, evidence level and status, for charts |
# MAGIC
# MAGIC **Headline number:** `palm_added_products` where `palm_evidence = 'named palm'`.
# MAGIC Most `palm derivative` additions are vitamin A palmitate (cereal, ice cream, yogurt).
# MAGIC
# MAGIC **Caveats:** many 2019 ingredient lists were cut off at 255 characters; without the
# MAGIC `unclear` status, most of them would be wrongly counted as `added`. USDA carries old labels forward into new releases (`new_label_modified_date`
# MAGIC shows how fresh each label is). A product relaunched under a *new* barcode shows as
# MAGIC `new product`; a company + product name check found few such cases.

# COMMAND ----------

# ---------------------------------------------------------------------------
# IMPORTS AND SETTINGS
# ---------------------------------------------------------------------------
from pyspark import pipelines as dp     # pipeline toolkit: @dp.materialized_view, @dp.expect...
from pyspark.sql import functions as F  # Spark's SQL functions, used as F.col(...), F.when(...), etc.

# Settings from databricks.yml, passed in by the pipeline.
CATALOG = spark.conf.get("palm.catalog")                       # "palm"
SILVER = f"{CATALOG}.{spark.conf.get('palm.silver_schema')}"   # "palm.silver"
GOLD = f"{CATALOG}.{spark.conf.get('palm.gold_schema')}"       # "palm.gold"
OLD_RELEASE = spark.conf.get("palm.old_release")               # "2019-12"
NEW_RELEASE = spark.conf.get("palm.new_release")               # "2026-10"

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: palm_products
# Every product with palm evidence in the new release, side by side with what
# the same barcode looked like in the old release, plus a palm_status.
#
# SQL equivalent (simplified):
#   SELECT new.*, old.*,
#          CASE WHEN old.gtin14 IS NULL                      THEN 'new product'
#               WHEN old.palm_evidence_rank IS NULL
#                 OR old.palm_evidence_rank > new.palm_evidence_rank
#               THEN CASE WHEN old.ingredients_cut_off THEN 'unclear' ELSE 'added' END
#               ELSE 'had already' END AS palm_status
#   FROM      product_release AS new
#   LEFT JOIN product_release AS old
#          ON old.gtin14 = new.gtin14 AND old.release = '2019-12'
#   WHERE new.release = '2026-10' AND new.palm_evidence_rank IS NOT NULL
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD}.palm_products",
    comment=f"Products with palm evidence in release {NEW_RELEASE}, compared with {OLD_RELEASE}.",
)
# Check that every row got a status (it always should: this guards against logic mistakes).
@dp.expect("has_status", "palm_status IS NOT NULL")
def palm_products():
    products = spark.read.table(f"{SILVER}.product_release")

    # NEW: products in the new release that have any palm evidence (rank 1, 2 or 3).
    new = products.filter(F.col("release") == NEW_RELEASE).filter(
        F.col("palm_evidence_rank").isNotNull()
    )

    # OLD: every product in the old release, palm or not. Columns get an "old_"
    # prefix so they don't clash with the new release's columns after the join.
    old = products.filter(F.col("release") == OLD_RELEASE).select(
        "gtin14",
        F.lit(True).alias("in_old_release"),  # marker: TRUE whenever the barcode was found
        F.col("palm_evidence_rank").alias("old_palm_evidence_rank"),
        F.col("palm_evidence").alias("old_palm_evidence"),
        F.col("palm_terms").alias("old_palm_terms"),
        F.col("ingredients").alias("old_ingredients"),
        F.col("ingredients_cut_off").alias("old_ingredients_cut_off"),
        F.col("modified_date").alias("old_label_modified_date"),
    )

    return (
        # LEFT JOIN on the barcode: keep every new palm product. When the barcode
        # wasn't in the old release, all the old_ columns are NULL.
        new.join(old, "gtin14", "left")
        # Decide each product's status (the CASE WHEN above). A lower rank number
        # is stronger evidence, so old rank > new rank means the evidence got stronger,
        # e.g. 3 "possible palm" in 2019 -> 1 "named palm" in 2026.
        # If the old ingredient list was cut off, the missing part may have named
        # palm oil, so "got stronger" can't be confirmed: the status is "unclear".
        .withColumn(
            "evidence_got_stronger",
            F.col("old_palm_evidence_rank").isNull()
            | (F.col("old_palm_evidence_rank") > F.col("palm_evidence_rank")),  # | means OR
        )
        .withColumn(
            "palm_status",
            F.when(F.col("in_old_release").isNull(), "new product")
            .when(F.col("evidence_got_stronger") & F.col("old_ingredients_cut_off"), "unclear")
            .when(F.col("evidence_got_stronger"), "added")
            .otherwise("had already"),
        )
        # The output columns, in a readable order: product, status, then new vs old evidence.
        .select(
            "gtin14",
            "brand",
            "brand_owner",
            "description",
            "branded_food_category",
            "palm_status",
            "palm_evidence_rank",
            "palm_evidence",
            "palm_terms",
            "old_palm_evidence",
            "old_palm_terms",
            F.col("ingredients").alias("new_ingredients"),
            "old_ingredients",
            "old_ingredients_cut_off",
            F.col("modified_date").alias("new_label_modified_date"),
            "old_label_modified_date",
        )
    )

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: palm_added_products  (the main result)
# Only the products whose palm evidence got stronger since the old release.
# SQL: SELECT * EXCEPT (palm_status) FROM palm_products WHERE palm_status = 'added'
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD}.palm_added_products",
    comment=f"The main result: products whose palm evidence got stronger between {OLD_RELEASE} and {NEW_RELEASE}.",
)
def palm_added_products():
    return (
        spark.read.table(f"{GOLD}.palm_products")
        .filter(F.col("palm_status") == "added")
        .drop("palm_status")  # every row here is "added", so the column adds nothing
    )

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: palm_summary
# How many products per evidence level and status: the results table in the README.
# SQL: SELECT palm_evidence_rank, palm_evidence, palm_status, COUNT(*) AS products
#      FROM palm_products GROUP BY ALL
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD}.palm_summary",
    comment="Products per palm evidence level and palm_status.",
)
def palm_summary():
    return (
        spark.read.table(f"{GOLD}.palm_products")
        .groupBy("palm_evidence_rank", "palm_evidence", "palm_status")
        .agg(F.count("*").alias("products"))
    )

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: palm_status_by_category
# The same counts, split by food category. Ready to use for charts.
# SQL: SELECT branded_food_category, palm_evidence, palm_status, COUNT(*) AS products
#      FROM palm_products GROUP BY ALL
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=f"{GOLD}.palm_status_by_category",
    comment="Products per category, palm evidence level and palm_status.",
)
def palm_status_by_category():
    return (
        spark.read.table(f"{GOLD}.palm_products")
        .groupBy("branded_food_category", "palm_evidence", "palm_status")
        .agg(F.count("*").alias("products"))
    )
