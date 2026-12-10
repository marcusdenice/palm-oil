# Databricks notebook source
# MAGIC %md
# MAGIC #### Setup: catalog, schemas, and tables
# MAGIC Run once before any other notebook to create the Unity Catalog for the Palm Oil project.
# MAGIC
# MAGIC **Creates**
# MAGIC - Catalog: `palm`
# MAGIC - Schemas (medallion layers):
# MAGIC   - `palm.bronze`: raw USDA files, loaded as-is
# MAGIC   - `palm.silver`: cleaned and standardized data
# MAGIC   - `palm.gold`  : dimensional model for reporting
# MAGIC - Volume: `palm.bronze.raw`, raw downloaded USDA files

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROJECT SETUP: CATALOG
# MAGIC -- Creates `palm`, the top-level container for everything in the Palm Oil project.
# MAGIC --
# MAGIC -- The bronze, silver and gold schemas are created
# MAGIC -- inside the palm catalog in the next cells.
# MAGIC --
# MAGIC -- IF NOT EXISTS makes this safe to rerun: if the catalog is already there,
# MAGIC -- nothing happens, and nothing inside it is changed or deleted.
# MAGIC --
# MAGIC -- Note: creating a catalog needs the CREATE CATALOG permission on the
# MAGIC -- metastore. If this fails with a permissions error, a workspace admin
# MAGIC -- needs to grant it.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC CREATE CATALOG IF NOT EXISTS palm
# MAGIC COMMENT 'Palm oil in food catalog: USDA Branded Foods, 2019-2026'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROJECT SETUP: SCHEMAS (one per medallion layer)
# MAGIC -- Creates the three schemas inside the brp catalog. Each schema holds one
# MAGIC -- layer of the medallion architecture, and data flows bronze -> silver -> gold:
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC CREATE SCHEMA IF NOT EXISTS palm.bronze
# MAGIC COMMENT 'Raw USDA files loaded as-is, plus load metadata';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS palm.silver
# MAGIC COMMENT 'Cleaned, typed, and standardized data';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS palm.gold
# MAGIC COMMENT 'Dimensional model and reporting tables';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- PROJECT SETUP: BRONZE VOLUME
# MAGIC -- File storage for raw downloads (USDA Branded Food)
# MAGIC -- Files are filtered before load to reduce size.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC CREATE VOLUME IF NOT EXISTS palm.bronze.raw_files
# MAGIC COMMENT 'Landing zone for USDA Branded Foods files, filtered locally before upload';

# COMMAND ----------

# ---------------------------------------------------------------------------
# PROJECT SETUP: RELEASE FOLDERS
# One landing folder per USDA Branded Foods release (using about one per year).
# Folder names use the pattern release=YYYY-MM so the bronze load can read
# the release label straight from each file's path.
# mkdirs is safe to rerun: existing folders and files are left untouched.
# ---------------------------------------------------------------------------

# Releases in scope: one per year, 2019-2026.

RELEASES = [
    "2019-12", "2020-10", "2021-10", "2022-10",
    "2023-10", "2024-10", "2025-12", "2026-10",
]

base = "/Volumes/palm/bronze/raw_files/usda_branded"
for release in RELEASES:
    dbutils.fs.mkdirs(f"{base}/release={release}")

display(dbutils.fs.ls(base))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC -- SETUP CHECK: WHAT'S IN THE palm CATALOG
# MAGIC -- Lists every schema to confirm the medallion
# MAGIC -- setup (bronze, silver, gold) was created correctly.
# MAGIC --
# MAGIC -- Expected: bronze, silver and gold all appear.
# MAGIC -- ---------------------------------------------------------------------------
# MAGIC SELECT
# MAGIC     schemata.catalog_name AS table_catalog,   -- always palm here
# MAGIC     schemata.schema_name  AS table_schema     -- bronze, silver, gold
# MAGIC
# MAGIC -- information_schema is a built-in set of read-only views describing what's
# MAGIC -- in the catalog: `schemata` lists schemas.
# MAGIC FROM palm.information_schema.schemata
# MAGIC
# MAGIC -- Hide the two schemas Databricks creates automatically in every catalog:
# MAGIC --   information_schema = the built-in metadata views used above
# MAGIC --   default            = an empty starter schema this project doesn't use
# MAGIC WHERE schemata.schema_name NOT IN ('information_schema', 'default')
# MAGIC
# MAGIC -- Group the list by schema, then alphabetically by table.
# MAGIC ORDER BY schemata.schema_name