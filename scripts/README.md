# Local Scripts

Runs on your own computer, **before** any data is uploaded to Databricks.
A full USDA Branded Foods release is about 3 GB unzipped, so it is shrunk first.

## filter_palm_release.py

### What it does
1. **New release (2026-10):** keeps every product, in any category, whose
   ingredients show any palm evidence: "palm" anywhere (palm oil, palmolein,
   palmitate...), *Elaeis guineensis*, mono- and diglycerides, unnamed vegetable
   oil/fat, interesterified or fractionated fat, stearic acid, sodium stearoyl lactylate.
2. **Old release (2019-12):** keeps the rows for those same barcodes, whether or
   not they mentioned palm then. This is what lets the pipeline tell
   "added palm oil since 2019" apart from "new product".
3. Keeps the matching rows of `food.csv` (product names), and saves everything as
   compressed CSVs.

The match here is deliberately broad. The pipeline's silver layer sorts each product
into an evidence level using `PALM_TERMS` in `02_silver.py`. If you add a term there
that doesn't contain "palm", add it to `PALM_FILTER` in this script too.

### Requirements
Python 3.10 or later. Standard library only: no pandas, nothing to install.
It reads the CSVs straight out of the zip files, so there's nothing to unzip.

### How to run (Linux / Chromebook / Mac)
From the repo root:
```bash
mkdir -p data/downloads && cd data/downloads
curl -LO https://fdc.nal.usda.gov/fdc-datasets/FoodData_Central_branded_food_csv_2019-12-17.zip
curl -LO https://fdc.nal.usda.gov/fdc-datasets/FoodData_Central_branded_food_csv_2026-10-29.zip
cd ../..
python3 scripts/filter_palm_release.py
```
Takes about a minute and a half.

### Output (about 75 MB)
```
data/filtered_palm/
├── release=2019-12/  branded_food.csv.gz, food.csv.gz
└── release=2026-10/  branded_food.csv.gz, food.csv.gz
```
Upload to the volume:
```bash
databricks fs cp -r data/filtered_palm dbfs:/Volumes/palm/bronze/raw_files/usda_palm
```

### Notes
- Every value is kept as text, so barcodes keep their leading zeros.
- The 2019 release has no `brand_name`, `subbrand_name`, `market_country` or
  `discontinued_date` columns. The script prints a note and carries on.
- The `data/` folder is in `.gitignore`: raw USDA files are never committed.

## export_site_data.py

### What it does
Reads the pipeline's gold tables in Databricks (`palm_summary`,
`palm_status_by_category`, `palm_added_products`) and writes them to
`docs/data.js`, the data file the findings website reads.

### How to run
After the pipeline has run, from the repo root:
```bash
python3 scripts/export_site_data.py
git add docs/data.js && git commit -m "Refresh site data" && git push
```
GitHub Pages updates the live site a minute or two after the push.

### Requirements
The Databricks CLI, logged in. Standard library only.
