# Databricks notebook source
# MAGIC %md
# MAGIC #### Gold: reporting tables
# MAGIC | Table | Grain | Answers |
# MAGIC |---|---|---|
# MAGIC | `palm_share_by_release` | one row per release | What share of spreads list palm oil, and is it changing? |
# MAGIC | `palm_changes` | one row per product per change | Which products added or removed palm oil, and when? |
# MAGIC
# MAGIC Starter tables. Next step: a `dim_product` with SCD Type 2 history (see the gap and
# MAGIC fdc_id profiling in `notebooks/01_bronze/03_bronze_profile`).

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("palm.catalog")
SILVER = f"{CATALOG}.{spark.conf.get('palm.silver_schema')}"
GOLD = f"{CATALOG}.{spark.conf.get('palm.gold_schema')}"

# COMMAND ----------

@dp.materialized_view(
    name=f"{GOLD}.palm_share_by_release",
    comment="Products per USDA release, and how many list palm oil or an unspecified vegetable oil.",
)
def palm_share_by_release():
    return (
        spark.read.table(f"{SILVER}.product_release")
        .groupBy("release", "release_date")
        .agg(
            F.count("*").alias("products"),
            F.count_if("has_palm_oil").alias("products_with_palm_oil"),
            F.count_if("has_unspecified_vegetable_oil").alias("products_unspecified_oil"),
        )
        .withColumn(
            "pct_with_palm_oil",
            F.round(100 * F.col("products_with_palm_oil") / F.col("products"), 1),
        )
        .orderBy("release")
    )

# COMMAND ----------

@dp.materialized_view(
    name=f"{GOLD}.palm_changes",
    comment="Products whose palm oil status changed since the previous release they appeared in.",
)
def palm_changes():
    by_product = Window.partitionBy("gtin14").orderBy("release")
    return (
        spark.read.table(f"{SILVER}.product_release")
        .withColumn("previous_release", F.lag("release").over(by_product))
        .withColumn("previous_has_palm_oil", F.lag("has_palm_oil").over(by_product))
        .filter(F.col("previous_has_palm_oil") != F.col("has_palm_oil"))
        .select(
            "gtin14",
            "brand",
            "description",
            "previous_release",
            "release",
            F.when(F.col("has_palm_oil"), "added palm oil")
            .otherwise("removed palm oil")
            .alias("change"),
            "ingredients",
        )
    )
