# Databricks notebook source
# MAGIC %md
# MAGIC #### Bronze: raw USDA files, loaded as-is
# MAGIC - **Source:** `<raw_path>/release=YYYY-MM/branded_food.csv.gz` and `food.csv.gz`,
# MAGIC   made by `scripts/filter_palm_release.py` (palm products from every category)
# MAGIC - **Tables:** `usda_branded_food`, `usda_food` (streaming tables)
# MAGIC - **Grain:** one row per source row per release
# MAGIC - **How it loads:** Auto Loader keeps track of which files it has already read, so
# MAGIC   dropping a new `release=` folder into the volume loads only the new files on the next run.
# MAGIC - **Why new names?** The older notebooks in `notebooks/01_bronze` built `branded_food`
# MAGIC   and `food` with CREATE OR REPLACE. A pipeline can't take over tables it didn't create,
# MAGIC   so the pipeline's tables use the `usda_` prefix.
# MAGIC
# MAGIC This notebook runs as part of the pipeline, not cell by cell.

# COMMAND ----------

from pyspark import pipelines as dp
from pyspark.sql import functions as F

RAW_PATH = spark.conf.get("palm.raw_path")

# The release label comes from the folder name, e.g. .../release=2026-10/branded_food.csv.gz
RELEASE_PATTERN = r"release=([0-9]{4}-[0-9]{2})"


def read_release_files(file_name: str):
    """Stream every release's copy of one USDA file, with every column kept as text."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column as text in bronze
        .option("header", "true")
        .option("multiLine", "true")  # ingredient text can contain line breaks
        .option("escape", '"')  # USDA escapes quotes by doubling them: "" inside a quoted value
        .option("rescuedDataColumn", "_rescued_data")  # catches values that don't fit a column
        .option("pathGlobFilter", file_name)
        .load(f"{RAW_PATH}/release=*/")
        .withColumn("release", F.regexp_extract(F.col("_metadata.file_path"), RELEASE_PATTERN, 1))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("loaded_at", F.current_timestamp())
    )

# COMMAND ----------

@dp.table(
    name="usda_branded_food",
    comment="USDA Branded Foods label rows (brand, barcode, ingredients, category), as loaded.",
)
@dp.expect("release_parsed_from_path", "release <> ''")
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def usda_branded_food():
    return read_release_files("branded_food.csv.gz")

# COMMAND ----------

@dp.table(
    name="usda_food",
    comment="USDA food rows (product description, publication date), as loaded.",
)
@dp.expect("release_parsed_from_path", "release <> ''")
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def usda_food():
    return read_release_files("food.csv.gz")
