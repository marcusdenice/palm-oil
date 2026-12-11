# palm-oil
Palm oil in US packaged foods: USDA Branded Foods, 2019-12 vs 2026-10
- WORK IN PROGRESS -

**Question:** of the packaged foods that list palm oil in USDA's newest Branded
Foods release (2026-10), which ones *added* it since 2019, which already had it,
and which are new products? All food categories are included.

Built on **Databricks Free Edition** (serverless) with a **Lakeflow Declarative
Pipeline** deployed by a **Databricks Asset Bundle**.

**Explore the findings: https://marcusdenice.github.io/palm-oil/** (filter by palm
level, category and brand, and compare each product's 2019 and 2026 ingredients).

## Results

Palm oil hides under several names on labels, so each product gets an **evidence level**:

| Evidence | Examples | Meaning |
|---|---|---|
| **named palm** | palm oil, palm kernel oil, palmolein, *Elaeis guineensis* | Certainly palm oil |
| palm derivative | vitamin A palmitate, ascorbyl palmitate, palmitic acid | Palm-sourced, tiny amounts |
| possible palm | mono- and diglycerides, unnamed vegetable oil/fat, interesterified fat | Often palm, unconfirmed |

2026-10 products by their evidence level and what they had in 2019-12. "Added" means
the 2026 evidence is stronger than in 2019, e.g. no palm then, named palm oil now.
"Unclear" means the 2019 ingredient list was cut off at 255 characters (see below):

| 2026 evidence | **Added** | Unclear | Had already | New product | Total |
|---|---|---|---|---|---|
| **named palm** | **714** | 179 | 39,653 | 25,100 | 65,646 |
| palm derivative | 288 | 125 | 9,815 | 4,953 | 15,181 |
| possible palm | 348 | 156 | 17,975 | 9,296 | 27,775 |

**Headline: 714 products added named palm oil since 2019**, most often snacks,
crackers, ice cream, candy, cookies and granola bars. Most "palm derivative"
additions are vitamin A palmitate in cereal, ice cream and yogurt.

**Cut-off 2019 ingredient lists.** About 2% of 2019 labels stop at exactly 255
characters, mid-word. If palm oil came after the cut, the product would wrongly look
like it added palm oil, so the pipeline marks these `unclear`. A check against the
October 2020 release, where these lists are complete, found that 171 of the 179
unclear named-palm products already contained palm oil and only 8 added it.

**Could "new products" be old products relaunched with a new barcode?** Rarely.
Matching on company + product name, only 72 "new" palm products share a name with a
2019 product that had no palm oil (plus 80 ambiguous), and many of those are generic
names like "CROISSANTS". USDA also keeps 99.4% of 2019 barcodes in the 2026 release,
so old products rarely disappear. Barcode matching stays the rule.

## Architecture

```
USDA downloads: 2019-12 (68 MB zip) and 2026-10 (432 MB zip)
   │  scripts/filter_palm_release.py  (local)
   │    2026-10: every product with any palm evidence in its ingredients
   │    2019-12: the same barcodes, palm or not
   ▼
/Volumes/palm/bronze/raw_files/usda_palm/release=YYYY-MM/*.csv.gz   (~75 MB)
   │  Lakeflow pipeline: palm_medallion
   ▼
BRONZE  palm.bronze.usda_branded_food, usda_food     raw text, Auto Loader
   ▼
SILVER  palm.silver.branded_food_clean                typed, GTIN-14 barcodes, palm evidence, quality checks
        palm.silver.product_release                   one row per product per release
   ▼
GOLD    palm.gold.palm_products                       each 2026 palm product + palm_status
        palm.gold.palm_added_products                 the main result: products that added palm
        palm.gold.palm_summary                        counts per evidence level and status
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
| `scripts/export_site_data.py` | Copies the gold tables into `docs/data.js` for the website |
| `docs/` | The findings website (GitHub Pages): `index.html` + `data.js` |

Notebooks are stored in Databricks `.py` source format so diffs are readable on GitHub.

## Data quality rules
- **Barcodes** are normalized to 14-digit GTINs (bronze has 8-14 digit values).
- **Palm evidence** comes from one term list (`PALM_TERMS` in `02_silver.py`); every
  product records which terms matched (`palm_terms`) so any result can be spot-checked.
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

# 3. Refresh the website's data
python3 scripts/export_site_data.py            # gold tables -> docs/data.js, then commit + push
```

## Next steps
- Split "had palm oil already" by how recently the label was updated
