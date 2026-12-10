# Databricks notebook source
# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PALM OIL ADDED OR REMOVED, 2019-12 vs 2026-10 (BROAD RULE)
# MAGIC -- Palm rule: any ingredient text containing "palm".
# MAGIC -- This also catches "palmitate" and "palmitic" (vitamin and preservative
# MAGIC -- ingredients), so it can overcount. See the stricter swap below.
# MAGIC -- Matches products by barcode, padded to 14 digits.
# MAGIC -- MAX() collapses duplicate rows for the same barcode within a release.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC WITH flagged AS (
# MAGIC   SELECT
# MAGIC     release,
# MAGIC     LPAD(gtin_upc, 14, '0') AS barcode,
# MAGIC     MAX(CASE WHEN LOWER(ingredients) LIKE '%palm%'
# MAGIC              THEN 1 ELSE 0 END) AS has_palm
# MAGIC   FROM palm.bronze.branded_food
# MAGIC   WHERE gtin_upc IS NOT NULL
# MAGIC     AND ingredients IS NOT NULL
# MAGIC     AND release IN ('2019-12', '2026-10')
# MAGIC   GROUP BY release, LPAD(gtin_upc, 14, '0')
# MAGIC )
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN a.has_palm = 0 AND b.has_palm = 1 THEN 'Added palm'
# MAGIC     WHEN a.has_palm = 1 AND b.has_palm = 0 THEN 'Removed palm'
# MAGIC     WHEN a.has_palm = 1 AND b.has_palm = 1 THEN 'Palm both years'
# MAGIC     ELSE 'No palm either year'
# MAGIC   END AS change_group,
# MAGIC   COUNT(*) AS products
# MAGIC FROM flagged AS a
# MAGIC JOIN flagged AS b
# MAGIC   ON  a.barcode = b.barcode
# MAGIC   AND a.release = '2019-12'
# MAGIC   AND b.release = '2026-10'
# MAGIC GROUP BY 1
# MAGIC ORDER BY products DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROFILE: COUNT RELEASES PER BARCODE
# MAGIC -- Counts how many releases each barcode appears in.
# MAGIC -- Products in all 8 releases have a complete history.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC WITH per_barcode AS (
# MAGIC   SELECT
# MAGIC     gtin_upc,
# MAGIC     COUNT(DISTINCT release) AS releases_present
# MAGIC   FROM palm.bronze.branded_food
# MAGIC   WHERE gtin_upc IS NOT NULL
# MAGIC   GROUP BY gtin_upc
# MAGIC )
# MAGIC SELECT
# MAGIC   releases_present,
# MAGIC   COUNT(*) AS barcode_count
# MAGIC FROM per_barcode
# MAGIC GROUP BY releases_present
# MAGIC ORDER BY releases_present;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROFILE: GAPS IN A PRODUCT'S HISTORY
# MAGIC -- A gap means a barcode is in one release, missing from the next, then back
# MAGIC -- later. SCD Type 2 needs a rule for this: is it the same version, or was the
# MAGIC -- product off the market in between?
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC WITH releases AS (
# MAGIC   SELECT DISTINCT release,
# MAGIC            -- Number the releases in order (oldest = 1, next = 2, ...)
# MAGIC            -- every row in the same release gets the same number
# MAGIC          DENSE_RANK() OVER (ORDER BY release) AS release_number
# MAGIC   FROM palm.bronze.branded_food
# MAGIC ),
# MAGIC per_barcode AS (
# MAGIC   SELECT
# MAGIC     b.gtin_upc,
# MAGIC     MIN(r.release_number)           AS first_release,
# MAGIC     MAX(r.release_number)           AS last_release,
# MAGIC     COUNT(DISTINCT r.release_number) AS releases_present
# MAGIC   FROM palm.bronze.branded_food AS b
# MAGIC   JOIN releases AS r USING (release)
# MAGIC   WHERE b.gtin_upc IS NOT NULL
# MAGIC   GROUP BY b.gtin_upc
# MAGIC )
# MAGIC SELECT
# MAGIC   COUNT(*)                                                    AS barcodes,
# MAGIC   COUNT_IF(last_release - first_release + 1 > releases_present) AS barcodes_with_gaps
# MAGIC FROM per_barcode;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROFILE: INGREDIENT CHANGES BETWEEN RELEASES
# MAGIC -- Compares each barcode's ingredients with the previous release it appeared in.
# MAGIC --   raw_changes:        text differs in any way
# MAGIC --   normalized_changes: text still differs after lowercasing and trimming spaces
# MAGIC -- The gap between the two is formatting-only "changes" that silver must ignore,
# MAGIC -- or SCD Type 2 would create versions for products that didn't really change.
# MAGIC -- Note: if Cell 2 finds several rows per barcode in a release, this picks one.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC WITH one_row_per_release AS (
# MAGIC   SELECT
# MAGIC     gtin_upc,
# MAGIC     release,
# MAGIC     MAX(ingredients) AS ingredients
# MAGIC   FROM palm.bronze.branded_food
# MAGIC   WHERE gtin_upc IS NOT NULL
# MAGIC   GROUP BY gtin_upc, release
# MAGIC ),
# MAGIC with_previous AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     LAG(ingredients) OVER (PARTITION BY gtin_upc ORDER BY release) AS prev_ingredients
# MAGIC   FROM one_row_per_release
# MAGIC )
# MAGIC SELECT
# MAGIC   release,
# MAGIC   COUNT(prev_ingredients) AS compared_to_previous,
# MAGIC   COUNT_IF(ingredients <> prev_ingredients) AS raw_changes,
# MAGIC   COUNT_IF(
# MAGIC     REGEXP_REPLACE(LOWER(TRIM(ingredients)), '\\s+', ' ')
# MAGIC     <> REGEXP_REPLACE(LOWER(TRIM(prev_ingredients)), '\\s+', ' ')
# MAGIC   ) AS normalized_changes
# MAGIC FROM with_previous
# MAGIC GROUP BY release
# MAGIC ORDER BY release;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROFILE: FDC_ID STABILITY
# MAGIC -- If a barcode has several fdc_ids across releases, USDA issues a new ID for
# MAGIC -- each version. That would make fdc_id a version ID, and gtin_upc the
# MAGIC -- product's natural key.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC WITH per_barcode AS (
# MAGIC   SELECT gtin_upc, COUNT(DISTINCT fdc_id) AS fdc_id_count
# MAGIC   FROM palm.bronze.branded_food
# MAGIC   WHERE gtin_upc IS NOT NULL
# MAGIC   GROUP BY gtin_upc
# MAGIC )
# MAGIC SELECT
# MAGIC   fdc_id_count,
# MAGIC   COUNT(*) AS barcode_count
# MAGIC FROM per_barcode
# MAGIC GROUP BY fdc_id_count
# MAGIC ORDER BY fdc_id_count;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM palm.bronze.branded_food
# MAGIC LEFT JOIN palm.bronze.food USING (fdc_id)
# MAGIC WHERE branded_food.gtin_upc = '051651092197'

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC select * from palm.bronze.food