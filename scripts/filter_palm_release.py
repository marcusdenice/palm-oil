# ---------------------------------------------------------------------------
# FILTER USDA BRANDED FOODS TO PALM PRODUCTS (ALL CATEGORIES)
# Shrinks two raw releases before upload to the Databricks bronze volume.
#
#   NEW release (2026-10): keep every product, in any category, whose
#                          ingredients show any palm evidence (see PALM_FILTER).
#   OLD release (2019-12): keep the rows for those SAME barcodes, whether or
#                          not they mentioned palm back then. That is what lets
#                          the pipeline tell "added palm since 2019" apart from
#                          "new product since 2019".
#
# The match here is deliberately broad. The pipeline's silver layer sorts each
# match into an evidence level (named palm / palm derivative / possible palm).
#
# Reads the CSVs straight out of the USDA zip files, row by row, so nothing is
# unzipped and memory stays low. Uses only Python's standard library.
#
# Output:  data/filtered_palm/release=<release>/branded_food.csv.gz
#          data/filtered_palm/release=<release>/food.csv.gz
# Usage:   python3 scripts/filter_palm_release.py     (run from the repo root)
# ---------------------------------------------------------------------------
import csv
import gzip
import io
import re
import sys
import zipfile
from pathlib import Path

# ---- Settings --------------------------------------------------------------
DOWNLOADS = Path("data") / "downloads"
OUTPUT_ROOT = Path("data") / "filtered_palm"

# Release label (matches the volume folder) -> USDA zip file
NEW_RELEASE = ("2026-10", DOWNLOADS / "FoodData_Central_branded_food_csv_2026-10-29.zip")
OLD_RELEASE = ("2019-12", DOWNLOADS / "FoodData_Central_branded_food_csv_2019-12-17.zip")

# Same columns as filter_release.py
BRANDED_FOOD_COLUMNS = [
    "fdc_id", "brand_owner", "brand_name", "subbrand_name", "gtin_upc",
    "ingredients", "branded_food_category", "data_source", "market_country",
    "modified_date", "available_date", "discontinued_date",
]
FOOD_COLUMNS = ["fdc_id", "data_type", "description", "publication_date"]

# Broad superset of PALM_TERMS in src/palm_medallion/transformations/02_silver.py.
# "palm" anywhere covers palm oil, palmolein, palmitate, palmitic, palmate...
# Add any new silver term that does NOT contain "palm" here too.
PALM_FILTER = re.compile(
    r"palm"
    r"|elaeis"                                      # Elaeis guineensis (oil palm)
    r"|glycerides"                                  # mono- and diglycerides
    r"|vegetable (oil|fat|shortening)"              # unnamed vegetable oil / fat
    r"|interesterified|fractionated"
    r"|stearic acid|stearoyl lactylate"
)

csv.field_size_limit(sys.maxsize)  # some ingredient lists are very long


# ---- Helpers ---------------------------------------------------------------
def normalize_barcode(value):
    """Digits only, left-padded to 14 (GTIN-14). Same rule as the silver layer."""
    digits = re.sub(r"[^0-9]", "", value or "")
    return digits.zfill(14) if digits else None


def open_csv_in_zip(zip_path, file_name):
    """Open a CSV inside a zip (top level or in one subfolder) as a DictReader."""
    archive = zipfile.ZipFile(zip_path)
    member = next(n for n in archive.namelist() if n.split("/")[-1] == file_name)
    text = io.TextIOWrapper(archive.open(member), encoding="utf-8", newline="")
    return csv.DictReader(text)


def filter_release(label, zip_path, keep_row):
    """Write the branded_food rows where keep_row(row) is True, plus matching food rows."""
    out = OUTPUT_ROOT / f"release={label}"
    out.mkdir(parents=True, exist_ok=True)
    print(f"\nRelease {label}: {zip_path.name}")

    # 1. branded_food.csv
    reader = open_csv_in_zip(zip_path, "branded_food.csv")
    columns = [c for c in BRANDED_FOOD_COLUMNS if c in reader.fieldnames]
    missing = sorted(set(BRANDED_FOOD_COLUMNS) - set(columns))
    if missing:
        print(f"  Note: branded_food.csv has no {missing}")

    kept_ids, barcodes, scanned = set(), set(), 0
    with gzip.open(out / "branded_food.csv.gz", "wt", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in reader:
            scanned += 1
            if keep_row(row):
                writer.writerow(row)
                kept_ids.add(row["fdc_id"])
                barcodes.add(normalize_barcode(row["gtin_upc"]))
    print(f"  branded_food: kept {len(kept_ids):,} of {scanned:,} rows")
    if not kept_ids:
        sys.exit("Error: no rows kept. Check the settings.")

    # 2. food.csv, for the same fdc_ids (product description)
    reader = open_csv_in_zip(zip_path, "food.csv")
    food_kept = 0
    with gzip.open(out / "food.csv.gz", "wt", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FOOD_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in reader:
            if row["fdc_id"] in kept_ids:
                writer.writerow(row)
                food_kept += 1
    print(f"  food:         kept {food_kept:,} rows")
    if food_kept != len(kept_ids):
        print("  Note: row counts differ between the two files.")
    return barcodes


# ---- Run -------------------------------------------------------------------
for _, path in (NEW_RELEASE, OLD_RELEASE):
    if not path.exists():
        sys.exit(f"Error: {path} not found. Download it from "
                 "https://fdc.nal.usda.gov/download-datasets")

# NEW release: any ingredient text with palm evidence
palm_barcodes = filter_release(
    *NEW_RELEASE,
    keep_row=lambda r: bool(PALM_FILTER.search(" ".join((r["ingredients"] or "").lower().split()))),
)
palm_barcodes.discard(None)
print(f"  distinct palm barcodes: {len(palm_barcodes):,}")

# OLD release: the same barcodes, palm or not
filter_release(
    *OLD_RELEASE,
    keep_row=lambda r: normalize_barcode(r["gtin_upc"]) in palm_barcodes,
)

print(f"\nDone. Upload each release=<release> folder in {OUTPUT_ROOT} to:")
print("  /Volumes/palm/bronze/raw_files/usda_palm/release=<release>/")
