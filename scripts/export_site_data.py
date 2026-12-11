# ---------------------------------------------------------------------------
# EXPORT THE FINDINGS FOR THE WEBSITE
# Reads the pipeline's gold tables in Databricks and writes them into
# docs/data.js, the data file the GitHub Pages site (docs/index.html) reads.
#
# Run it after the pipeline has run, whenever you want the website to show
# the latest results:
#     python3 scripts/export_site_data.py      (run from the repo root)
# Then commit and push docs/data.js; GitHub Pages updates within a minute or two.
#
# Needs: the Databricks CLI, logged in (it is used to send the SQL queries).
# Uses only Python's standard library.
# ---------------------------------------------------------------------------

# Python's built-in modules (nothing to install):
import json        # read the CLI's answers, write the data file
import subprocess  # run the `databricks` command-line tool from Python
import sys         # stop with an error message
from datetime import date
from pathlib import Path

# ---- Settings --------------------------------------------------------------

# Where the website's data file is written.
OUTPUT_FILE = Path("docs") / "data.js"

# The gold tables (built by the pipeline).
GOLD = "palm.gold"

# Which products go in the website's searchable list: every product whose
# palm evidence got stronger since 2019 ("added"), at all three evidence levels.
# The page shows "named palm" by default; the other two are a click away.
PRODUCT_LIST_SQL = f"""
    SELECT brand, description, branded_food_category, palm_evidence,
           palm_terms, old_palm_evidence, old_palm_terms,
           new_ingredients, old_ingredients,
           CAST(new_label_modified_date AS STRING) AS new_label_modified_date,
           CAST(old_label_modified_date AS STRING) AS old_label_modified_date,
           gtin14
    FROM {GOLD}.palm_added_products
    ORDER BY palm_evidence_rank, branded_food_category, brand, description
"""

# Counts per evidence level and status (the results table).
SUMMARY_SQL = f"""
    SELECT palm_evidence_rank, palm_evidence, palm_status, products
    FROM {GOLD}.palm_summary
    ORDER BY palm_evidence_rank, palm_status
"""

# "Added" products per category, for each evidence level (the category chart).
CATEGORY_SQL = f"""
    SELECT palm_evidence, branded_food_category, products
    FROM {GOLD}.palm_status_by_category
    WHERE palm_status = 'added'
    ORDER BY palm_evidence, products DESC
"""


# ---- Helper functions ------------------------------------------------------
def databricks(*args):
    """Runs one `databricks ...` command and returns its JSON answer as Python data."""
    result = subprocess.run(
        ["databricks", *args, "-o", "json"], capture_output=True, text=True
    )
    if result.returncode != 0:
        sys.exit(f"Databricks CLI error:\n{result.stderr}")
    return json.loads(result.stdout)


def find_warehouse():
    """Returns the ID of the first SQL warehouse (Free Edition has one: the Serverless Starter Warehouse)."""
    warehouses = databricks("warehouses", "list")
    if not warehouses:
        sys.exit("No SQL warehouse found in the workspace.")
    return warehouses[0]["id"]


def run_sql(warehouse_id, sql):
    """
    Runs one SQL query on the warehouse and returns the rows as a list of
    dictionaries, e.g. [{"brand": "...", "products": 893}, ...].
    Large answers come back in several pieces ("chunks"); this collects them all.
    """
    request = {
        "warehouse_id": warehouse_id,
        "statement": sql,
        "wait_timeout": "50s",       # wait up to 50 seconds for the answer
        "format": "JSON_ARRAY",      # rows as lists of values
        "disposition": "INLINE",     # send the rows back directly
    }
    answer = databricks("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(request))
    if answer["status"]["state"] != "SUCCEEDED":
        sys.exit(f"Query failed: {answer['status']}\n{sql}")

    # Column names and types, from the answer's "manifest".
    columns = answer["manifest"]["schema"]["columns"]
    names = [c["name"] for c in columns]
    types = [c["type_name"] for c in columns]

    # Collect the rows from the first chunk, then follow the links to any later chunks.
    rows = []
    chunk = answer.get("result", {})
    while True:
        rows.extend(chunk.get("data_array", []) or [])
        next_link = chunk.get("next_chunk_internal_link")
        if not next_link:
            break
        chunk = databricks("api", "get", next_link)

    # Every value arrives as text; turn numbers back into numbers and
    # arrays (like palm_terms) back into lists.
    def convert(value, type_name):
        if value is None:
            return None
        if type_name in ("INT", "LONG", "BIGINT", "SHORT"):
            return int(value)
        if type_name == "ARRAY":
            return json.loads(value)
        return value

    return [
        {name: convert(value, t) for name, value, t in zip(names, row, types)}
        for row in rows
    ]


# ---- Run -------------------------------------------------------------------
warehouse = find_warehouse()
print("Querying the gold tables...")

data = {
    "exported_on": date.today().isoformat(),
    "old_release": "2019-12",
    "new_release": "2026-10",
    "summary": run_sql(warehouse, SUMMARY_SQL),
    "added_by_category": run_sql(warehouse, CATEGORY_SQL),
    "added_products": run_sql(warehouse, PRODUCT_LIST_SQL),
}

# Write the data as a JavaScript file (window.PALM_DATA = {...}). A .js file,
# rather than .json, lets the page work even when opened straight from disk.
OUTPUT_FILE.parent.mkdir(exist_ok=True)
OUTPUT_FILE.write_text(
    "// Generated by scripts/export_site_data.py - do not edit by hand.\n"
    "window.PALM_DATA = " + json.dumps(data, ensure_ascii=False) + ";\n",
    encoding="utf-8",
)

print(f"  summary rows:        {len(data['summary'])}")
print(f"  category rows:       {len(data['added_by_category'])}")
print(f"  added products:      {len(data['added_products']):,}")
print(f"Wrote {OUTPUT_FILE} ({OUTPUT_FILE.stat().st_size / 1e6:.1f} MB)")
