# Databricks notebook source
# MAGIC %md
# MAGIC #### Bronze: raw USDA files, loaded as-is
# MAGIC - **Source:** `<raw_path>/release=YYYY-MM/branded_food.csv.gz` and `food.csv.gz`,
# MAGIC   made by `scripts/filter_palm_release.py` (palm products from every category)
# MAGIC - **Tables:** `usda_branded_food`, `usda_food` (streaming tables)
# MAGIC - **Grain:** one row per source row per release
# MAGIC - **How it loads:** Auto Loader keeps track of which files it has already read, so
# MAGIC   rerunning the pipeline only loads files it hasn't seen.
# MAGIC
# MAGIC This notebook runs as part of the pipeline, not cell by cell.
# MAGIC
# MAGIC **How a pipeline notebook works:** instead of running SQL or Python step by step,
# MAGIC each function below *describes* a table. The `@dp.table` line above a function says
# MAGIC "this function's result is a table". The pipeline reads every notebook, works out
# MAGIC which table depends on which, and builds them in the right order.

# COMMAND ----------

# ---------------------------------------------------------------------------
# IMPORTS AND SETTINGS
# ---------------------------------------------------------------------------

# dp = Databricks' pipeline toolkit. It provides @dp.table, @dp.expect, etc.
from pyspark import pipelines as dp

# F = Spark's built-in functions (the Python versions of SQL functions such as
# TRIM, LOWER, CONCAT). Used below as F.col(...), F.regexp_extract(...), etc.
from pyspark.sql import functions as F

# The volume folder to read from. The value is set in databricks.yml
# (variable raw_path) and handed to the pipeline as a setting, so the path is not
# typed into the code. spark.conf.get reads a pipeline setting by its name.
RAW_PATH = spark.conf.get("palm.raw_path")

# A pattern that finds the release label in a file's path.
# Example path:  .../usda_palm/release=2026-10/branded_food.csv.gz
#   release=     the literal text "release="
#   ([0-9]{4}-[0-9]{2})  four digits, a dash, two digits -> captured as "2026-10"
RELEASE_PATTERN = r"release=([0-9]{4}-[0-9]{2})"

# COMMAND ----------

# ---------------------------------------------------------------------------
# HELPER: READ ONE KIND OF FILE FROM EVERY RELEASE FOLDER
# Both bronze tables are loaded the same way, just from a different file name,
# so the shared steps live in this one function.
# ---------------------------------------------------------------------------
def read_release_files(file_name: str):
    """Stream every release's copy of one USDA file, with every column kept as text."""
    return (
        # readStream + "cloudFiles" = Auto Loader. It remembers which files it has
        # already loaded, so each run picks up only new files.
        spark.readStream.format("cloudFiles")
        # The files are CSV (comma-separated text).
        .option("cloudFiles.format", "csv")
        # Don't guess column types: keep everything as text (STRING), exactly as
        # USDA wrote it. Types are fixed later, in silver. This keeps barcodes'
        # leading zeros, which would be lost if they were read as numbers.
        .option("cloudFiles.inferColumnTypes", "false")
        # The first line of each file holds the column names.
        .option("header", "true")
        # A value can span several lines (some ingredient lists contain line breaks).
        .option("multiLine", "true")
        # USDA writes a quote mark inside a quoted value as two quote marks ("").
        # This tells the reader to treat "" as one literal quote, not the end of a value.
        .option("escape", '"')
        # Any value that doesn't fit the expected columns goes into an extra
        # column called _rescued_data, instead of being lost silently.
        .option("rescuedDataColumn", "_rescued_data")
        # Only read files with this exact name (e.g. "branded_food.csv.gz").
        .option("pathGlobFilter", file_name)
        # Read from every release folder: release=2019-12, release=2026-10, ...
        .load(f"{RAW_PATH}/release=*/")
        # Add a "release" column, e.g. "2026-10", taken from the folder name.
        # _metadata.file_path is a hidden column holding each row's source file path.
        .withColumn("release", F.regexp_extract(F.col("_metadata.file_path"), RELEASE_PATTERN, 1))
        # Keep the full source file path, so any row can be traced back to its file.
        .withColumn("source_file", F.col("_metadata.file_path"))
        # Record when this row was loaded.
        .withColumn("loaded_at", F.current_timestamp())
    )

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: usda_branded_food
# One row per product label per release: brand, barcode, ingredients, category.
# ---------------------------------------------------------------------------

# @dp.table: the function's result becomes a streaming table with this name.
@dp.table(
    name="usda_branded_food",
    comment="USDA Branded Foods label rows (brand, barcode, ingredients, category), as loaded.",
)
# @dp.expect = a data quality check. Rows that fail are KEPT, but the pipeline
# counts them, and the counts show in the pipeline's data quality tab.
#   - release_parsed_from_path: the release label was found in the folder name
#   - no_rescued_data: every value fitted into a column
@dp.expect("release_parsed_from_path", "release <> ''")
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def usda_branded_food():
    return read_release_files("branded_food.csv.gz")

# COMMAND ----------

# ---------------------------------------------------------------------------
# TABLE: usda_food
# One row per product per release: the product's name (description) and
# publication date. Joins to usda_branded_food on fdc_id + release.
# ---------------------------------------------------------------------------
@dp.table(
    name="usda_food",
    comment="USDA food rows (product description, publication date), as loaded.",
)
@dp.expect("release_parsed_from_path", "release <> ''")
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
def usda_food():
    return read_release_files("food.csv.gz")
