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

# Python's built-in modules (nothing to install):
import csv        # read and write CSV files
import gzip       # write compressed .gz files
import io         # turn the raw bytes inside a zip into readable text
import re         # regular expressions (text patterns)
import sys        # stop the script with an error message
import zipfile    # read files inside a .zip without unzipping it
from pathlib import Path  # build file paths that work on any computer

# ---- Settings --------------------------------------------------------------

# Where the downloaded zips are, and where the filtered files are written.
# Both are inside data/, which .gitignore keeps out of git.
DOWNLOADS = Path("data") / "downloads"
OUTPUT_ROOT = Path("data") / "filtered_palm"

# Each release: (label used for the volume folder, path to USDA's zip file)
NEW_RELEASE = ("2026-10", DOWNLOADS / "FoodData_Central_branded_food_csv_2026-10-29.zip")
OLD_RELEASE = ("2019-12", DOWNLOADS / "FoodData_Central_branded_food_csv_2019-12-17.zip")

# Columns to keep from branded_food.csv (the label data). Everything else is dropped.
BRANDED_FOOD_COLUMNS = [
    "fdc_id",                 # USDA's ID for this version of the product
    "brand_owner",            # company that owns the brand
    "brand_name",             # brand shown on the package (not in the 2019 release)
    "subbrand_name",          # product line within the brand (not in 2019)
    "gtin_upc",               # barcode: links the same product across releases
    "ingredients",            # full ingredient text from the label
    "branded_food_category",  # USDA's food category
    "data_source",            # where USDA got the label data (GDSN or LI)
    "market_country",         # country where it's sold (not in 2019)
    "modified_date",          # when the label data was last changed
    "available_date",         # when the record became available to USDA
    "discontinued_date",      # when the product was discontinued (not in 2019)
]

# Columns to keep from food.csv (one row per product: its name and publish date).
FOOD_COLUMNS = [
    "fdc_id",            # joins to branded_food.csv
    "data_type",         # always "branded_food" here
    "description",       # product name
    "publication_date",  # when this version was published
]

# The palm filter: a product is kept if its ingredients contain ANY of these.
# It's a broad version of PALM_TERMS in src/palm_medallion/transformations/02_silver.py:
# "palm" anywhere already covers palm oil, palmolein, palmitate, palmitic, palmate...
# If you add a term to silver that does NOT contain "palm", add it here too.
# In a regex, "|" means OR.
PALM_FILTER = re.compile(
    r"palm"
    r"|elaeis"                                      # Elaeis guineensis (the oil palm)
    r"|glycerides"                                  # mono- and diglycerides
    r"|vegetable (oil|fat|shortening)"              # vegetable oil / fat / shortening
    r"|interesterified|fractionated"                # processed fats
    r"|stearic acid|stearoyl lactylate"             # stearic acid, sodium stearoyl lactylate
)

# Python's CSV reader refuses very long values by default; some ingredient
# lists are very long, so raise the limit as high as it goes.
csv.field_size_limit(sys.maxsize)


# ---- Helper functions ------------------------------------------------------
def normalize_barcode(value):
    """
    Turns a barcode into a 14-digit GTIN, the same rule the pipeline's silver
    layer uses: remove anything that isn't a digit, then pad with zeros on the left.
    Example: "051651092197" -> "00051651092197". Returns None if there are no digits.
    """
    digits = re.sub(r"[^0-9]", "", value or "")  # keep digits only
    return digits.zfill(14) if digits else None   # zfill = pad on the left with zeros


def open_csv_in_zip(zip_path, file_name):
    """
    Opens one CSV file inside a zip and returns a reader that gives one row at a
    time as a dictionary, e.g. row["ingredients"]. Rows are read one by one, so a
    3 GB file never has to fit in memory.
    """
    archive = zipfile.ZipFile(zip_path)
    # Find the file by name. In the 2026 zip it sits inside a subfolder, in the
    # 2019 zip it doesn't, so match on the last part of the path only.
    member = next(n for n in archive.namelist() if n.split("/")[-1] == file_name)
    text = io.TextIOWrapper(archive.open(member), encoding="utf-8", newline="")
    return csv.DictReader(text)


def filter_release(label, zip_path, keep_row):
    """
    Filters one release:
      1. Reads branded_food.csv and writes out only the rows where keep_row(row)
         says True.
      2. Reads food.csv and writes out the rows for the same products (same fdc_id).
    Both outputs are compressed CSVs in data/filtered_palm/release=<label>/.
    Returns the set of (14-digit) barcodes that were kept.
    """
    # Create the output folder, e.g. data/filtered_palm/release=2026-10
    out = OUTPUT_ROOT / f"release={label}"
    out.mkdir(parents=True, exist_ok=True)
    print(f"\nRelease {label}: {zip_path.name}")

    # ---- 1. branded_food.csv ----
    reader = open_csv_in_zip(zip_path, "branded_food.csv")

    # Keep only the wanted columns that this release actually has; older
    # releases lack a few. Print which ones are missing, rather than stopping.
    columns = [c for c in BRANDED_FOOD_COLUMNS if c in reader.fieldnames]
    missing = sorted(set(BRANDED_FOOD_COLUMNS) - set(columns))
    if missing:
        print(f"  Note: branded_food.csv has no {missing}")

    kept_ids = set()   # fdc_ids of kept rows (used for food.csv in step 2)
    barcodes = set()   # barcodes of kept rows (returned at the end)
    scanned = 0        # how many rows were read in total

    # Open the output file (compressed), write the header line, then go through
    # the input row by row and write each row that passes keep_row.
    with gzip.open(out / "branded_food.csv.gz", "wt", encoding="utf-8", newline="") as f:
        # extrasaction="ignore": silently drop columns that aren't in `columns`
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

    # ---- 2. food.csv: the product names for the same products ----
    reader = open_csv_in_zip(zip_path, "food.csv")
    food_kept = 0
    with gzip.open(out / "food.csv.gz", "wt", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FOOD_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in reader:
            if row["fdc_id"] in kept_ids:  # only products kept in step 1
                writer.writerow(row)
                food_kept += 1

    print(f"  food:         kept {food_kept:,} rows")
    # Every kept label should have a matching name row; flag it if not.
    if food_kept != len(kept_ids):
        print("  Note: row counts differ between the two files.")
    return barcodes


def has_palm_evidence(row):
    """
    Rule for the NEW release: True if the ingredients contain any PALM_FILTER term.
    The text is lower-cased and its spaces/line breaks squeezed to single spaces
    first, so "Vegetable   Oil" still matches "vegetable oil".
    """
    ingredients = " ".join((row["ingredients"] or "").lower().split())
    return bool(PALM_FILTER.search(ingredients))


# ---- Run -------------------------------------------------------------------

# Stop early, with a helpful message, if a zip hasn't been downloaded yet.
for _, path in (NEW_RELEASE, OLD_RELEASE):
    if not path.exists():
        sys.exit(f"Error: {path} not found. Download it from "
                 "https://fdc.nal.usda.gov/download-datasets")

# NEW release: keep every product with palm evidence, and remember their barcodes.
palm_barcodes = filter_release(*NEW_RELEASE, keep_row=has_palm_evidence)
palm_barcodes.discard(None)  # rows with no barcode can't be matched; drop them from the set
print(f"  distinct palm barcodes: {len(palm_barcodes):,}")


def is_new_palm_barcode(row):
    """Rule for the OLD release: True if this barcode is one of the new release's palm products."""
    return normalize_barcode(row["gtin_upc"]) in palm_barcodes


# OLD release: keep the same barcodes, palm or not.
filter_release(*OLD_RELEASE, keep_row=is_new_palm_barcode)

print(f"\nDone. Upload each release=<release> folder in {OUTPUT_ROOT} to:")
print("  /Volumes/palm/bronze/raw_files/usda_palm/release=<release>/")
