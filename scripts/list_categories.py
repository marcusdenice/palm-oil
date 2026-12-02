# ---------------------------------------------------------------------------
# LIST ALL CATEGORIES IN ONE USDA BRANDED FOODS RELEASE
# Reads only the branded_food_category column, counts the rows in each
# category, prints them, and saves the list to a CSV for review.
# ---------------------------------------------------------------------------
import pandas as pd

# Path to the full, unfiltered branded_food.csv
CSV_PATH = "FoodData_Central_branded_food_2026_10_29/branded_food.csv"

# Read just the one column, so this is much faster than loading the whole file
categories = pd.read_csv(CSV_PATH, usecols=["branded_food_category"], dtype=str)

# Count rows per category, largest first. dropna=False also counts blanks
category_counts = (
    categories["branded_food_category"]
    .value_counts(dropna=False)
    .rename_axis("branded_food_category")
    .reset_index(name="row_count")
)

# Print every category (to_string shows all rows, not a shortened list)
print(f"{len(category_counts):,} categories found\n")
print(category_counts.to_string(index=False))

# Save the list so you can open it and mark which categories to include
category_counts.to_csv("categories_2026-10.csv", index=False)
print("\nSaved to categories_2026-10.csv")