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
# MAGIC | `had already` | in the old release with the same or stronger evidence |
# MAGIC | `new product` | barcode not in the old release at all |
# MAGIC
# MAGIC | Table | Grain |
# MAGIC |---|---|
# MAGIC | `palm_products` | one row per product (GTIN-14) with palm evidence in the new release |
# MAGIC | `palm_added_products` | **the main result:** products that added palm, strongest evidence first |
# MAGIC | `palm_summary` | counts per evidence level and status |
# MAGIC | `palm_status_by_category` | counts per category, evidence level and status, for charts |
# MAGIC
# MAGIC **Headline number:** `palm_added_products` where `palm_evidence = 'named palm'`.
# MAGIC Most `palm derivative` additions are vitamin A palmitate (cereal, ice cream, yogurt).
# MAGIC
# MAGIC **Caveats:** USDA carries old labels forward into new releases (`new_label_modified_date`
# MAGIC shows how fresh each label is). A product relaunched under a *new* barcode shows as
# MAGIC `new product`; a company + product name check found few such cases.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("palm.catalog")
SILVER = f"{CATALOG}.{spark.conf.get('palm.silver_schema')}"
GOLD = f"{CATALOG}.{spark.conf.get('palm.gold_schema')}"
OLD_RELEASE = spark.conf.get("palm.old_release")
NEW_RELEASE = spark.conf.get("palm.new_release")

# COMMAND ----------

@dp.materialized_view(
    name=f"{GOLD}.palm_products",
    comment=f"Products with palm evidence in release {NEW_RELEASE}, compared with {OLD_RELEASE}.",
)
@dp.expect("has_status", "palm_status IS NOT NULL")
def palm_products():
    products = spark.read.table(f"{SILVER}.product_release")
    new = products.filter(F.col("release") == NEW_RELEASE).filter(
        F.col("palm_evidence_rank").isNotNull()
    )
    old = products.filter(F.col("release") == OLD_RELEASE).select(
        "gtin14",
        F.lit(True).alias("in_old_release"),
        F.col("palm_evidence_rank").alias("old_palm_evidence_rank"),
        F.col("palm_evidence").alias("old_palm_evidence"),
        F.col("palm_terms").alias("old_palm_terms"),
        F.col("ingredients").alias("old_ingredients"),
        F.col("modified_date").alias("old_label_modified_date"),
    )
    return (
        new.join(old, "gtin14", "left")
        .withColumn(
            "palm_status",
            F.when(F.col("in_old_release").isNull(), "new product")
            .when(
                F.col("old_palm_evidence_rank").isNull()
                | (F.col("old_palm_evidence_rank") > F.col("palm_evidence_rank")),
                "added",
            )
            .otherwise("had already"),
        )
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
            F.col("modified_date").alias("new_label_modified_date"),
            "old_label_modified_date",
        )
    )

# COMMAND ----------

@dp.materialized_view(
    name=f"{GOLD}.palm_added_products",
    comment=f"The main result: products whose palm evidence got stronger between {OLD_RELEASE} and {NEW_RELEASE}.",
)
def palm_added_products():
    return (
        spark.read.table(f"{GOLD}.palm_products")
        .filter(F.col("palm_status") == "added")
        .drop("palm_status")
    )

# COMMAND ----------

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
