# palm-oil-spreads
Palm oil in packaged spreads: USDA Branded Foods, 2019-2026
- WORK IN PROGRESS -

Tracks which nut and seed butters list palm oil in their ingredients, across
eight yearly USDA FoodData Central Branded Foods releases (2019-12 to 2026-10),
and which products added or removed it over time.

Built on **Databricks Free Edition** (serverless) with a **Lakeflow Declarative
Pipeline** deployed by a **Databricks Asset Bundle**.

## Architecture

```
USDA download (~3 GB/release)
   │  scripts/filter_release.py  (local: keep project categories + columns)
   ▼
/Volumes/palm/bronze/raw_files/usda_branded/release=YYYY-MM/*.csv.gz
   │  Lakeflow pipeline: palm_medallion
   ▼
BRONZE  palm.bronze.usda_branded_food, usda_food     raw text, Auto Loader (incremental)
   ▼
SILVER  palm.silver.branded_food_clean                typed, GTIN-14 barcodes, palm flags, quality checks
        palm.silver.product_release                   one row per product per release
   ▼
GOLD    palm.gold.palm_share_by_release               % of products with palm oil, by release
        palm.gold.palm_changes                        products that added / removed palm oil
```

## Repo layout

| Path | What it is |
|---|---|
| `databricks.yml` | Bundle definition: variables (catalog, schemas, volume path, categories) and targets |
| `resources/palm_medallion.pipeline.yml` | The serverless Lakeflow pipeline |
| `src/palm_medallion/transformations/` | Pipeline notebooks: `01_bronze.py`, `02_silver.py`, `03_gold.py` |
| `notebooks/` | Setup and exploration notebooks, run by hand (catalog setup, bronze profiling) |
| `scripts/` | Local Python scripts that profile and filter USDA releases before upload |
| `docs/data_exploration/` | Notes and outputs from profiling the raw files |

Notebooks are stored in Databricks `.py` source format so diffs are readable on GitHub.

## Data quality rules
- **Barcodes** are normalized to 14-digit GTINs (bronze has 8-14 digit values).
- **Palm oil** is matched on the word "palm", so "palmitate"/"palmitic" are *not* counted.
- **"Vegetable oil"** with no named oil is flagged separately: it may hide palm oil.
- Rows with no barcode, a malformed barcode, or a category outside the project scope are
  dropped and counted by pipeline expectations (visible in the pipeline UI).

## Run it

Prerequisites: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
logged in to your workspace, and the `palm` catalog, schemas and volume created by
`notebooks/00_setup/01_create_catalog_and_schemas.py`.

```bash
databricks bundle validate                     # check the config
databricks bundle deploy                       # create/update the pipeline in the workspace
databricks bundle run palm_medallion           # run bronze -> silver -> gold
```

## Next steps
- `gold.dim_product` with SCD Type 2 history of ingredient changes
- Category mapping seed from `docs/data_exploration/2026-10/categories.csv`
- Dashboard on the gold tables
