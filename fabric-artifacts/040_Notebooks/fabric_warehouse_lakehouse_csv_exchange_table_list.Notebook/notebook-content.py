# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "f27d086e-be7b-4e40-8e62-ea4d210b4538",
# META       "default_lakehouse_name": "lh_oyster_path",
# META       "default_lakehouse_workspace_id": "5e32bf37-c2be-4676-94c7-97213238ed30",
# META       "known_lakehouses": [
# META         {
# META           "id": "f27d086e-be7b-4e40-8e62-ea4d210b4538"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Fabric Warehouse ↔ Lakehouse CSV exchange
# 
# This notebook demonstrates two independent workflows:
# 
# 1. **Warehouse → CSV in Lakehouse Files**
# 2. **CSV in Lakehouse Files → Warehouse table**
# 
# Run the parameter cell first, attach the target Lakehouse to the notebook, and then run the workflow you need.
# 
# **Important:** `lakehouse_path` is the Lakehouse Files-relative folder used by this notebook (for example, `Files/exchange`). The Lakehouse must be attached to the notebook. The Warehouse must be accessible to the signed-in user. The Fabric Warehouse Spark connector is used through `synapsesql`.
# 
# CSV export creates a folder containing Spark part files. It does not create one single named `.csv` file unless you add a separate single-file handling step.


# CELL ********************

# CELL 1 — Parameters (edit these values before running the notebook)

# Lakehouse attached to this notebook
lakehouse_name = "lh_oyster_path"

# Lakehouse-relative folder for CSV files
lakehouse_path = "Files/exchange"

# Fabric Warehouse name and source/destination schemas
dw_name = "dw_oyster_path"
dw_schema_exp = "dev_gold"   # schema to EXPORT from
dw_schema_imp = "dbo"         # schema to IMPORT into

# Tables to process.
# Add or remove table names here; the export/import loops below use this list.
table_names = [
"g_dim_account",
"g_dim_customer",
"g_dim_date",
"g_dim_debitcard",
"g_fct_periodic_spend_snapshot",
"g_fct_transaction"
]

# CSV delimiter and header settings
csv_delimiter = ","
csv_has_header = True

# Build fully-qualified Warehouse table names
warehouse_tables_exp = [
    f"{dw_name}.{dw_schema_exp}.{table_name}"
    for table_name in table_names
]
warehouse_tables_imp = [
    f"{dw_name}.{dw_schema_imp}.{table_name}"
    for table_name in table_names
]

print("Lakehouse:", lakehouse_name)
print("Lakehouse folder:", lakehouse_path)
print("Warehouse:", dw_name)
print("Export schema:", dw_schema_exp)
print("Import schema:", dw_schema_imp)
print("Tables:", table_names)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Workflow A — Export multiple Warehouse tables to individual CSV files
# 
# The table list is configured in CELL 1. This workflow loops through every table in `table_names` and writes one CSV file per table directly into `Files/exchange`.

# CELL ********************

# CELL 2 — Initialize the Fabric Warehouse Spark connector

import com.microsoft.spark.fabric
from com.microsoft.spark.fabric.Constants import Constants

print("Fabric Warehouse Spark connector initialized.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELL 3 — Optional: test reading one Warehouse table

# Read the first table in the configured list to validate the connector,
# Warehouse name, schema, table name, and permissions before the batch export.
test_table = warehouse_tables_exp[0]
test_df = spark.read.synapsesql(test_table)

print("Test table:", test_table)
display(test_df.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CELL 4 — Export all configured Warehouse tables to CSV files

from notebookutils import mssparkutils

for table_name, warehouse_table in zip(table_names, warehouse_tables_exp):
    print(f"Exporting {warehouse_table} ...")

    # Read the current Warehouse table
    df = spark.read.synapsesql(warehouse_table)

    # Write to a temporary Spark folder; Spark CSV output is directory-based
    temp_folder = f"{lakehouse_path}/_temp_{table_name}"
    target_file = f"{lakehouse_path}/{table_name}.csv"

    # Remove leftover temporary output from a previous failed run
    if mssparkutils.fs.exists(temp_folder):
        mssparkutils.fs.rm(temp_folder, True)

    (
        df.coalesce(1).write
        .mode("overwrite")
        .option("header", str(csv_has_header).lower())
        .option("delimiter", csv_delimiter)
        .csv(temp_folder)
    )

    # Find the generated part CSV file
    part_files = [
        f.path for f in mssparkutils.fs.ls(temp_folder)
        if f.name.endswith(".csv")
    ]

    if not part_files:
        raise FileNotFoundError(f"No CSV part file was created for {warehouse_table}")

    # Replace the destination file if it already exists
    if mssparkutils.fs.exists(target_file):
        mssparkutils.fs.rm(target_file, True)

    # Move the single part file to the requested flat filename
    mssparkutils.fs.mv(part_files[0], target_file)

    # Clean up the temporary Spark output folder
    mssparkutils.fs.rm(temp_folder, True)

    print(f"Completed: {target_file} | rows: {df.count()}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Export result:** each Warehouse table becomes one CSV file directly under `Files/exchange`, for example `Files/exchange/g_dim_customer.csv`. `coalesce(1)` is used to produce one part file per table and is best suited to small/medium exports; for large tables, retain Spark's partitioned output instead.

# MARKDOWN ********************

# ## Workflow B — Import multiple CSV files from Lakehouse Files into Warehouse tables
# 
# Upload one CSV per configured table into `Files/exchange`, using the same table names as the `table_names` list. For example, `g_dim_customer.csv` will be loaded into `dw_oyster_path.dbo.g_dim_customer`.

# MARKDOWN ********************

# ## Workflow B — Import multiple CSV files from Lakehouse Files into Warehouse tables
# 
# Upload one CSV per configured table into `Files/exchange`, using the same table names as the `table_names` list. For example, `g_dim_customer.csv` will be loaded into `dw_oyster_path.dbo.g_dim_customer`.

# CELL ********************

# CELL 5 — Import all configured CSV files into their Warehouse tables

for table_name, warehouse_table in zip(table_names, warehouse_tables_imp):
    csv_path = f"{lakehouse_path}/{table_name}.csv"

    print(f"Importing {csv_path} into {warehouse_table} ...")

    # Read the CSV for the current table
    df = (
        spark.read
        .option("header", str(csv_has_header).lower())
        .option("inferSchema", "true")
        .option("delimiter", csv_delimiter)
        .csv(csv_path)
    )

    # Basic validation before writing
    if len(df.columns) == 0:
        raise ValueError(f"No columns found in CSV: {csv_path}")

    if df.limit(1).count() == 0:
        raise ValueError(f"CSV contains no data rows: {csv_path}")

    print(f"Rows to load: {df.count()}")
    df.printSchema()

    # Overwrite destination table data.
    # Change to "append" if you want to add rows instead.
    (
        df.write
        .mode("overwrite")
        .synapsesql(warehouse_table)
    )

    print(f"Completed load: {warehouse_table}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Optional — Append instead of overwrite
# 
# To append rows rather than replace the destination table data, change the write mode in CELL 5 from:
# 
# ```python
# .mode("overwrite")
# ```
# 
# to:
# 
# ```python
# .mode("append")
# ```
# 
# Make sure each CSV's columns and data types are compatible with its destination Warehouse table.

# MARKDOWN ********************

# ## Practical considerations
# 
# - **Table list:** Maintain the `table_names` list in CELL 1. The notebook processes each listed table in order.
# - **Different schemas:** Exports read from `dw_schema_exp`; imports write to `dw_schema_imp`.
# - **Table names:** This example assumes the CSV filename and destination table name are identical.
# - **Schema compatibility:** CSV inference can infer unexpected types. For repeatable ETL, define explicit schemas or cast columns before loading.
# - **Overwrite caution:** `overwrite` replaces existing destination data. Use `append` or a staging-table-and-merge pattern when appropriate.
# - **Permissions:** The signed-in user needs read access to exported Warehouse tables and write access to destination tables.
# - **Large exports:** Avoid `coalesce(1)` for large datasets; it can bottleneck the job.

