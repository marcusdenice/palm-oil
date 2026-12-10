# Databricks notebook source
# MAGIC %md
# MAGIC #### Bronze: branded_food
# MAGIC - **Purpose:** Raw USDA Branded Foods product rows, loaded as-is.
# MAGIC - **Grain:** One row per source row per release.
# MAGIC - **Source:** `/Volumes/palm/bronze/raw_files/usda_branded/release=*/branded_food.csv.gz`
# MAGIC - **Filtered before upload:** Project categories only (see `scripts/filter_release.py`).
# MAGIC - **Reruns:** CREATE OR REPLACE rebuilds the table from all files, so reruns never create duplicates.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- BRONZE: BRANDED_FOOD
# MAGIC -- Reads every branded_food.csv.gz release from the volume into one table.
# MAGIC -- All columns stay as text, exactly as USDA wrote them.
# MAGIC -- Load metadata records with release date and file each row came from.
# MAGIC -- CREATE OR REPLACE: rebuilds the table from all files on every run.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC CREATE OR REPLACE TABLE palm.bronze.branded_food
# MAGIC COMMENT 'USDA Branded Foods product rows as downloaded for source'
# MAGIC AS
# MAGIC SELECT
# MAGIC   *,
# MAGIC   -- Full path of the source file, for tracing any row back to its file
# MAGIC   _metadata.file_path                                     AS source_file,
# MAGIC   -- When this load ran
# MAGIC   current_timestamp()                                     AS loaded_at
# MAGIC FROM read_files(
# MAGIC   '/Volumes/palm/bronze/raw_files/usda_branded/release=*/branded_food.csv.gz',
# MAGIC   format            => 'csv',
# MAGIC   header            => true,
# MAGIC   multiLine         => true,             -- ingredient text can contain line breaks
# MAGIC   inferSchema       => false,            -- keep every column as text in bronze
# MAGIC   rescuedDataColumn => '_rescued_data'   -- catches values that don't fit a column
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- CHECK: ROWS AND FILLED COLUMNS PER RELEASE
# MAGIC -- row_count:   total rows per release. Should match the "ROWS KEPT" number
# MAGIC --              printed by filter_release.py for that release.
# MAGIC -- has_<column>: rows where that column has a value (blanks are not counted).
# MAGIC --              A column at or near 0 for one release means values may
# MAGIC --              have landed in the wrong column. A column that didn't exist
# MAGIC --              in an older release is expected to be 0 (2019 does not have 
# MAGIC --              market_country data).
# MAGIC -- rescued_rows: rows with values Databricks couldn't place in any column.
# MAGIC --              Should be 0.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC SELECT
# MAGIC   release,
# MAGIC   COUNT(*)                      AS row_count,
# MAGIC   COUNT(gtin_upc)               AS has_barcode,
# MAGIC   COUNT(ingredients)            AS has_ingredients,
# MAGIC   COUNT(branded_food_category)  AS has_category,
# MAGIC   COUNT(brand_owner)            AS has_brand_owner,
# MAGIC   COUNT(data_source)            AS has_data_source,
# MAGIC   COUNT(market_country)         AS has_market_country,
# MAGIC   COUNT(_rescued_data)          AS rescued_rows
# MAGIC FROM palm.bronze.branded_food
# MAGIC GROUP BY release
# MAGIC ORDER BY release

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM palm.bronze.branded_food 
# MAGIC WHERE brand_name IS NOT NULL
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- COLUMN COMMENTS
# MAGIC -- Describes each column in Catalog Explorer.
# MAGIC -- Rerun to update.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN fdc_id
# MAGIC   COMMENT 'ID of the food in the food table';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN brand_owner
# MAGIC   COMMENT 'Brand owner for the food (e.g., General Mills or Kellogg Company US)';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN brand_name
# MAGIC   COMMENT 'The consumer-facing primary brand name printed on the food package (e.g., Cheerios';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN subbrand_name
# MAGIC   COMMENT 'The specific product line, sub-brand, or variation description (e.g., Honey Nut or Frosted)';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN gtin_upc
# MAGIC   COMMENT 'GTIN or UPC code identifying the food';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN ingredients
# MAGIC   COMMENT 'The list of ingredients as it appears on the product label';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN branded_food_category
# MAGIC   COMMENT 'The category of the branded food, assigned by GDSN or Label Insight';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN data_source
# MAGIC   COMMENT 'The source of the data for this food. GDSN (for GS1) or LI (for Label Insight';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN modified_date
# MAGIC   COMMENT 'This date reflects when the product data was last modified by the data provider, 
# MAGIC i.e., the manufacturer';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN available_date
# MAGIC   COMMENT 'This is the date when the product record was available for inclusion in the 
# MAGIC database';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN market_country
# MAGIC   COMMENT 'The primary country where the product is marketed.';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN discontinued_date
# MAGIC   COMMENT 'This is the date when the product was discontinued';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN release
# MAGIC   COMMENT 'This is the the YYYY-MM of the data release';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN _rescued_data
# MAGIC   COMMENT 'Any values that did not fit into a column on bronze load';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN source_file
# MAGIC   COMMENT 'The exact file name and location in the bronze volume';
# MAGIC ALTER TABLE palm.bronze.branded_food ALTER COLUMN loaded_at
# MAGIC   COMMENT 'The timestamp that the row was loaded into the bronze table from volumn';