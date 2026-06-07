# Databricks notebook source
# MAGIC %pip install openpyxl pandas xlrd

# COMMAND ----------

dbutils.library.restartPython() 

# COMMAND ----------



# COMMAND ----------

import pandas as pd

# File and sheet setup
file_path = '/Workspace/Users/shripati.more@exponentia.ai/Updated_census.xlsm'
sheet_name = 'Working (Reinsured)'

# Read rows 20–22 (index 19–21)
df = pd.read_excel(file_path, sheet_name=sheet_name, header=None, skiprows=19, nrows=3)

# Assign column names
df.columns = [f'Column_{i+1}' for i in range(df.shape[1])]

# Select only Column_3 and Column_4
df_filtered = df[['Column_3', 'Column_4']]

# Convert 'Profit Margin' to integer percentage format
df_filtered.loc[df_filtered['Column_3'] == 'Profit Margin', 'Column_4'] = (
    df_filtered.loc[df_filtered['Column_3'] == 'Profit Margin', 'Column_4']
    .astype(float)
    .mul(100)
    .round(0)
    .astype(int)
    .astype(str) + '%'
)

# Rename columns
df_filtered.columns = ['Field', 'Value']

# Convert all to string to avoid Spark conversion issues
df_filtered = df_filtered.astype(str)

# Convert to Spark DataFrame
spark_df = spark.createDataFrame(df_filtered)

# Display result
display(spark_df)


# COMMAND ----------

import pandas as pd

# Load Excel and assign column names
file_path = '/Workspace/Users/shripati.more@exponentia.ai/Updated_census.xlsm'
sheet_name = 'Working (Reinsured)'
df = pd.read_excel(file_path, sheet_name=sheet_name, header=None, skiprows=19, nrows=10)
df.columns = [f'Column_{i+1}' for i in range(df.shape[1])]

# Dynamically detect the Field and Value columns
field_col = next((col for col in df.columns if df[col].astype(str).str.contains('Profit Margin|Commission|Discount', case=False, na=False).any()), None)
sample_rows = df[df[field_col].notna()]
value_col = next((col for col in df.columns if col != field_col and pd.to_numeric(sample_rows[col], errors='coerce').notna().any()), None)

# Filter and rename columns
df_filtered = df[[field_col, value_col]].copy()
df_filtered.columns = ['Field', 'Value']

# Format Profit Margin as percentage
profit_mask = df_filtered['Field'].str.strip().str.lower() == 'profit margin'
df_filtered.loc[profit_mask, 'Value'] = (
    pd.to_numeric(df_filtered.loc[profit_mask, 'Value'], errors='coerce')
    .fillna(0).mul(100).round(0).astype(int).astype(str) + '%'
)

# Trim rows up to and including 'Discount'
cutoff = df_filtered[df_filtered['Field'].str.strip().str.lower() == 'discount'].index
if not cutoff.empty:
    df_filtered = df_filtered.loc[:cutoff[0]]

# Convert to Spark DataFrame and display
spark_df = spark.createDataFrame(df_filtered.astype(str))
display(spark_df)


# COMMAND ----------

import pandas as pd
import os

# Folder where all Excel files are stored
folder_path = '/Workspace/Users/shripati.more@exponentia.ai/excel_file'  # Change as needed

# List all .xlsm files in the folder
excel_files = [os.path.join(folder_path, f) for f in os.listdir(folder_path) if f.endswith('.xlsm')]

# Sheet name to process
sheet_name = 'Working (Reinsured)'

# Output folder (CSV example)
#output_folder = '/dbfs/FileStore/extracted'

# Ensure output folder exists
#os.makedirs(output_folder, exist_ok=True)

# Loop through each Excel file
for file_path in excel_files:
    try:
        df = pd.read_excel(file_path, sheet_name=sheet_name, header=None, skiprows=19, nrows=10)
        df.columns = [f'Column_{i+1}' for i in range(df.shape[1])]

        # Dynamic field & value column detection
        field_col = next((col for col in df.columns if df[col].astype(str).str.contains('Profit Margin|Commission|Discount', case=False, na=False).any()), None)
        sample_rows = df[df[field_col].notna()]
        value_col = next((col for col in df.columns if col != field_col and pd.to_numeric(sample_rows[col], errors='coerce').notna().any()), None)

        df_filtered = df[[field_col, value_col]].copy()
        df_filtered.columns = ['Field', 'Value']

        # Format 'Profit Margin' as percentage
        profit_mask = df_filtered['Field'].str.strip().str.lower() == 'profit margin'
        df_filtered.loc[profit_mask, 'Value'] = (
            pd.to_numeric(df_filtered.loc[profit_mask, 'Value'], errors='coerce')
            .fillna(0).mul(100).round(0).astype(int).astype(str) + '%'
        )

        # Trim rows up to and including 'Discount'
        cutoff = df_filtered[df_filtered['Field'].str.strip().str.lower() == 'discount'].index
        if not cutoff.empty:
            df_filtered = df_filtered.loc[:cutoff[0]]

        # Convert to Spark DataFrame
        spark_df = spark.createDataFrame(df_filtered.astype(str))

        # Display each file result
        print(f" File: {os.path.basename(file_path)}")
        display(spark_df)

        # Save each file's result as CSV
        #base_name = os.path.splitext(os.path.basename(file_path))[0]
        #output_path = os.path.join(output_folder, f"{base_name}_output.csv")
        #spark_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)

    except Exception as e:
        print(f" Failed to process {file_path}: {e}")


# COMMAND ----------



# COMMAND ----------

import pandas as pd

# File path
file_path = '/Workspace/Users/shripati.more@exponentia.ai/excel_file/HAMPTON BY HILTON MARJAN ISLAND updated _GLIN2023VR9 (1).xlsm'

# Sheet name
sheet_name = 'Working (Reinsured)'

# Read only rows 15 to 19 (Pandas uses zero-indexing, so skip 14 rows and read next 5)
#df = pd.read_excel(file_path, sheet_name=sheet_name, skiprows=14, nrows=5, header=None, dtype=str)
df = pd.read_excel(file_path, sheet_name=sheet_name, header=None, dtype=str)

# Convert to Spark DataFrame safely
spark_df = spark.createDataFrame(df)

# Show in Spark
display(spark_df)



# COMMAND ----------

import pandas as pd

# File path
file_path = '/Workspace/Users/shripati.more@exponentia.ai/Updated_census.xlsm'
sheet_name = 'Working (Reinsured)'

# Extract only rows 15-19 and columns F (5) and G (6)
df = pd.read_excel(file_path, sheet_name=sheet_name, skiprows=14, nrows=5, usecols=[5, 6], header=None)

# Rename columns for clarity
df.columns = ['Metric', 'Value']

# Drop any completely null rows
df.dropna(subset=['Metric', 'Value'], inplace=True)

# Drop duplicate metrics if any
df = df.drop_duplicates(subset='Metric')

# Reset index
df.reset_index(drop=True, inplace=True)

# Convert to Spark DataFrame safely
spark_df = spark.createDataFrame(df)

# Show in Spark
display(spark_df)


# COMMAND ----------



# COMMAND ----------

/Workspace/Users/shripati.more@exponentia.ai/HAMPTON BY HILTON MARJAN ISLAND updated _GLIN2023VR9 (1) (1).xlsm

# COMMAND ----------

import pandas as pd

# Load full sheet
file_path = '/Workspace/Users/shripati.more@exponentia.ai/HAMPTON BY HILTON MARJAN ISLAND updated _GLIN2023VR9 (1) (1).xlsm'
sheet_name = 'Working (Reinsured)'
df_full = pd.read_excel(file_path, sheet_name=sheet_name, header=None)

# Define the keys to search for
keys_to_extract = [
    "Technical rate",
    "Credibility",
    "Weighted average",
    "Quoted rate with profit margin",
    "Quoted rate"
]

# Initialize result list
extracted_data = []

# Iterate over DataFrame rows to find key-value pairs
for _, row in df_full.iterrows():
    for col_index in range(len(row) - 1):
        cell = str(row[col_index]).strip()
        if cell in keys_to_extract:
            value = row[col_index + 1]
            extracted_data.append((cell, value))

# Create final dataframe
result_df = pd.DataFrame(extracted_data, columns=["Metric", "Value"])

# Drop duplicates if any
result_df = result_df.drop_duplicates(subset='Metric').reset_index(drop=True)

# Round to 2 decimal places
result_df["Value"] = result_df["Value"].round(2)

# Convert to Spark DataFrame
spark_df = spark.createDataFrame(result_df)

# Show in Spark
display(spark_df)
