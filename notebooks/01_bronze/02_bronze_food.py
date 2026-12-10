# Databricks notebook source
# MAGIC %md
# MAGIC #### Bronze: food
# MAGIC - **Purpose:** Raw USDA Foods product rows, loaded as-is.
# MAGIC - **Grain:** One row per source row per release.
# MAGIC - **Source:** `/Volumes/palm/bronze/raw_files/usda_branded/release=*/food.csv.gz`
# MAGIC - **Filtered before upload:** Project categories only (see `scripts/filter_release.py`).
# MAGIC - **Reruns:** CREATE OR REPLACE rebuilds the table from all files, so reruns never create duplicates.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- BRONZE: FOOD
# MAGIC -- Reads every release's food.csv.gz from the volume into one table.
# MAGIC -- All columns stay as text, exactly as USDA wrote them.
# MAGIC -- Load metadata records which release and file each row came from.
# MAGIC -- CREATE OR REPLACE: rebuilds the table from all files on every run.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC CREATE OR REPLACE TABLE palm.bronze.food
# MAGIC COMMENT 'USDA product names and publication dates as loaded. One row per source row per release.'
# MAGIC AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC    _metadata.file_path                                       AS source_file,
# MAGIC   current_timestamp()                                       AS loaded_at
# MAGIC FROM read_files(
# MAGIC   '/Volumes/palm/bronze/raw_files/usda_branded/release=*/food.csv.gz',
# MAGIC   format            => 'csv',
# MAGIC   header            => true,
# MAGIC   multiLine         => true,
# MAGIC   inferSchema       => false,
# MAGIC   rescuedDataColumn => '_rescued_data'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- CHECK: ROWS AND FILLED COLUMNS PER RELEASE
# MAGIC -- row_count should match the "food" count printed by filter_release.py.
# MAGIC -- A key column at or near 0 for one release means values may have landed
# MAGIC -- in the wrong column. rescued_rows should be 0.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC SELECT
# MAGIC   release,
# MAGIC   COUNT(*)                 AS row_count,
# MAGIC   COUNT(fdc_id)            AS has_fdc_id,
# MAGIC   COUNT(description)       AS has_description,
# MAGIC   COUNT(publication_date)  AS has_publication_date,
# MAGIC   COUNT(_rescued_data)     AS rescued_rows
# MAGIC FROM palm.bronze.food
# MAGIC GROUP BY release
# MAGIC ORDER BY release;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- CHECK: BRANDED_FOOD TO FOOD MATCH
# MAGIC -- Each product version (fdc_id) should appear in both tables for the same
# MAGIC -- release. Both "missing" columns should be 0.
# MAGIC --   missing_in_food:    in branded_food but has no product name in food
# MAGIC --   missing_in_branded: in food but has no label data in branded_food
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC SELECT
# MAGIC   COALESCE(b.release, f.release)                      AS release,
# MAGIC   COUNT(b.fdc_id)                                     AS branded_rows,
# MAGIC   COUNT(f.fdc_id)                                     AS food_rows,
# MAGIC   COUNT_IF(f.fdc_id IS NULL)                          AS missing_in_food,
# MAGIC   COUNT_IF(b.fdc_id IS NULL)                          AS missing_in_branded
# MAGIC FROM palm.bronze.branded_food AS b
# MAGIC FULL OUTER JOIN palm.bronze.food AS f
# MAGIC   ON  b.fdc_id        = f.fdc_id
# MAGIC   AND b.release = f.release
# MAGIC GROUP BY COALESCE(b.release, f.release)
# MAGIC ORDER BY release;

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct data_type from palm.bronze.food 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from palm.bronze.food limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- COLUMN COMMENTS
# MAGIC -- Describes each column in Catalog Explorer.
# MAGIC -- Rerun after every load to update.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN fdc_id
# MAGIC   COMMENT 'ID of the food in the food table';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN data_type
# MAGIC   COMMENT 'Branded Food for this project';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN description
# MAGIC   COMMENT 'Title description of the food';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN publication_date
# MAGIC   COMMENT 'Date when the food was published to FoodData Central';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN release
# MAGIC   COMMENT 'This is the the YYYY-MM of the data release';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN _rescued_data
# MAGIC   COMMENT 'Any values that did not fit into a column on bronze load';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN source_file
# MAGIC   COMMENT 'The exact file name and location in the bronze volume';
# MAGIC ALTER TABLE palm.bronze.food ALTER COLUMN loaded_at
# MAGIC   COMMENT 'The timestamp that the row was loaded into the bronze table from volumn';
# MAGIC