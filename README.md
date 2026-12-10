# palm-oil-spreads
Palm oil in packaged spreads: USDA Branded Foods, 2019-2026
- WORK IN PROGRESS -

**Question:** of the packaged foods that list palm oil in USDA's newest Branded
Foods release (2026-10), which ones *added* it since 2019, which already had it,
and which are new products? All food categories are included.

Built on **Databricks Free Edition** (serverless) with a **Lakeflow Declarative
Pipeline** deployed by a **Databricks Asset Bundle**.

## First results (local preview, whole-word "palm" match)

| 2026-10 products with palm oil | Products | Share |
|---|---|---|
| Had palm oil in 2019 too | 39,937 | 60.6% |
| New product since 2019 | 25,129 | 38.1% |
| **Added palm oil since 2019** | **806** | **1.2%** |
| Total | 65,872 | |

Palm oil was added most often in snacks, ice cream, candy, cakes and cookies.

**Could "new products" be old products relaunched with a new barcode?** Rarely.
Matching on company + product name, only 72 "new" palm products share a name with a
2019 product that had no palm oil (plus 80 ambiguous), and many of those are generic
names like "CROISSANTS". USDA also keeps 99.4% of 2019 barcodes in the 2026 release,
so old products rarely disappear. Barcode matching stays the rule.

## Architecture

```
USDA downloads: 2019-12 (68 MB zip) and 2026-10 (432 MB zip)
   │  scripts/filter_palm_release.py  (local)
   │    2026-10: every product whose ingredients mention "palm"
   │    2019-12: the same barcodes, palm or not
   ▼
/Volumes/palm/bronze/raw_files/usda_palm/release=YYYY-MM/*.csv.gz   (~50 MB)
   │  Lakeflow pipeline: palm_medallion
   ▼
BRONZE  palm.bronze.usda_branded_food, usda_food     raw text, Auto Loader
   ▼
SILVER  palm.silver.branded_food_clean                typed, GTIN-14 barcodes, palm flag, quality checks
        palm.silver.product_release                   one row per product per release
   ▼
GOLD    palm.gold.palm_products                       each 2026 palm product + palm_status
        palm.gold.palm_added_products                 the main result: products that added palm oil
        palm.gold.palm_status_by_category             counts for charts
```

## Repo layout

| Path | What it is |
|---|---|
| `databricks.yml` | Bundle definition: variables (catalog, schemas, volume path, categories) and targets |
| `resources/palm_medallion.pipeline.yml` | The serverless Lakeflow pipeline |
| `src/palm_medallion/transformations/` | Pipeline notebooks: `01_bronze.py`, `02_silver.py`, `03_gold.py` |
| `notebooks/00_setup/` | One-time setup: catalog, schemas and volume |
| `scripts/filter_palm_release.py` | Local script that shrinks the two USDA releases before upload |

Notebooks are stored in Databricks `.py` source format so diffs are readable on GitHub.

## Data quality rules
- **Barcodes** are normalized to 14-digit GTINs (bronze has 8-14 digit values).
- **Palm oil** is matched on the word "palm", so "palmitate"/"palmitic" are *not* counted.
- **"Vegetable oil"** with no named oil is flagged separately: it may hide palm oil.
- **Caveat:** USDA carries old labels forward, so some 2026 labels were last updated
  years ago. Gold keeps each label's modified date so this stays visible.
- Rows with no barcode or a malformed barcode are
  dropped and counted by pipeline expectations (visible in the pipeline UI).

## Run it

Prerequisites: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
logged in to your workspace, and the `palm` catalog, schemas and volume created by
`notebooks/00_setup/01_create_catalog_and_schemas.py`.

```bash
# 1. Prepare the data (download the two zips into data/downloads first)
python3 scripts/filter_palm_release.py
databricks fs cp -r data/filtered_palm dbfs:/Volumes/palm/bronze/raw_files/usda_palm

# 2. Deploy and run the pipeline
databricks bundle validate                     # check the config
databricks bundle deploy                       # create/update the pipeline in the workspace
databricks bundle run palm_medallion           # run bronze -> silver -> gold
```

## Next steps
- Dashboard on the gold tables
- Split "had palm oil already" by how recently the label was updated
