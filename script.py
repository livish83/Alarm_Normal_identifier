import pandas as pd
import os

# ==== CONFIGURATION ====
input_files = [
    "Event.xlsx",   # your first file name
    "Alarm.xlsx"    # your second file name
]
output_folder = "output"
os.makedirs(output_folder, exist_ok=True)

# ==== FUNCTION TO SPLIT POINTS COLUMN ====
def expand_points_column(df):
    if "Points" not in df.columns:
        print("⚠️ 'Points' column not found in sheet.")
        return df

    # Create dictionary columns from Points column
    expanded = []
    for value in df["Points"].fillna(""):
        kv_pairs = {}
        for item in value.split(","):
            item = item.strip()
            if ":" in item:
                key, val = item.split(":", 1)
                kv_pairs[key.strip()] = val.strip()
        expanded.append(kv_pairs)

    points_df = pd.DataFrame(expanded)
    # Merge the new columns with the original data (drop old Points column)
    merged = pd.concat([df.drop(columns=["Points"]), points_df], axis=1)
    return merged


# ==== PROCESS EACH FILE ====
for file in input_files:
    if not os.path.exists(file):
        print(f"❌ File not found: {file}")
        continue

    # Load all sheets (some Excel files may have multiple sheets)
    xls = pd.ExcelFile(file)
    for sheet_name in xls.sheet_names:
        print(f"Processing {file} → Sheet: {sheet_name}")
        df = pd.read_excel(file, sheet_name=sheet_name)
        result_df = expand_points_column(df)

        # Output file name
        base_name = os.path.splitext(os.path.basename(file))[0]
        output_file = os.path.join(output_folder, f"{base_name}_Done_{sheet_name}.xlsx")

        result_df.to_excel(output_file, index=False)
        print(f"✅ Saved cleaned file → {output_file}")

print("\n🎯 All files processed successfully!")
