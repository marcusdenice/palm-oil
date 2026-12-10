# Databricks notebook source
# MAGIC %md
# MAGIC #### Gold: palm oil products in the newest release, compared with the old release
# MAGIC **Question:** of the products that contain palm oil today, which ones added it
# MAGIC since the old release?
# MAGIC
# MAGIC Every product with palm oil in the **new** release gets one status:
# MAGIC
# MAGIC | `palm_status` | Meaning |
# MAGIC |---|---|
# MAGIC | `added palm oil` | in the old release **without** palm oil, has it now |
# MAGIC | `had palm oil already` | had palm oil in the old release too |
# MAGIC | `new product` | barcode not in the old release at all |
# MAGIC
# MAGIC | Table | Grain |
# MAGIC |---|---|
# MAGIC | `palm_products` | one row per product (GTIN-14) with palm oil in the new release |
# MAGIC | `palm_added_products` | **the main result:** only the products that added palm oil |
# MAGIC | `palm_status_by_category` | one row per category per status, for charts |
# MAGIC
# MAGIC **Caveat:** USDA carries old labels forward into new releases, so "had palm oil
# MAGIC already" can include labels nobody has re-checked since 2019. `new_label_modified_date`
# MAGIC shows how fresh each label is. A product relaunched under a *new* barcode shows as
# MAGIC `new product`; checking by company + product name found at most ~150 such cases
# MAGIC (vs. 806 same-barcode additions), so barcode matching is kept as the rule.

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
    comment=f"Products with palm oil in release {NEW_RELEASE}, and whether they had it in {OLD_RELEASE}.",
)
@dp.expect("has_status", "palm_status IS NOT NULL")
def palm_products():
    products = spark.read.table(f"{SILVER}.product_release")
    new = products.filter(F.col("release") == NEW_RELEASE).filter("has_palm_oil")
    old = products.filter(F.col("release") == OLD_RELEASE).select(
        "gtin14",
        F.col("has_palm_oil").alias("old_has_palm_oil"),
        F.col("ingredients").alias("old_ingredients"),
        F.col("modified_date").alias("old_label_modified_date"),
    )
    return (
        new.join(old, "gtin14", "left")
        .withColumn(
            "palm_status",
            F.when(F.col("old_has_palm_oil").isNull(), "new product")
            .when(F.col("old_has_palm_oil"), "had palm oil already")
            .otherwise("added palm oil"),
        )
        .select(
            "gtin14",
            "brand",
            "brand_owner",
            "description",
            "branded_food_category",
            "palm_status",
            F.col("ingredients").alias("new_ingredients"),
            "old_ingredients",
            F.col("modified_date").alias("new_label_modified_date"),
            "old_label_modified_date",
        )
    )

# COMMAND ----------

@dp.materialized_view(
    name=f"{GOLD}.palm_added_products",
    comment=f"The main result: products that had no palm oil in {OLD_RELEASE} and have it in {NEW_RELEASE}.",
)
def palm_added_products():
    return (
        spark.read.table(f"{GOLD}.palm_products")
        .filter(F.col("palm_status") == "added palm oil")
        .drop("palm_status")
    )

# COMMAND ----------

@dp.materialized_view(
    name=f"{GOLD}.palm_status_by_category",
    comment=f"Count of {NEW_RELEASE} palm oil products per category and palm_status.",
)
def palm_status_by_category():
    return (
        spark.read.table(f"{GOLD}.palm_products")
        .groupBy("branded_food_category", "palm_status")
        .agg(F.count("*").alias("products"))
    )
