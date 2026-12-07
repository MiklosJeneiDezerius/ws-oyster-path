# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# MAGIC %%configure
# MAGIC {
# MAGIC     "defaultLakehouse": {
# MAGIC         "name": "lh_oyster_path"
# MAGIC     }
# MAGIC }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

p_root_path = "Files/oyster/landing_raw"
p_batch_folder = ""
p_load_date = ""
p_load_config_json = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import re
from datetime import datetime

if not p_root_path:
    raise ValueError("p_root_path is required")
if p_load_config_json:
    config = json.loads(p_load_config_json)
    if not isinstance(config, list):
        raise ValueError("Load configuration must be a list")
    seen = set()
    for row in config:
        if row.get("is_active") != "1" or row.get("is_active_delta") != "1":
            continue
        name = row.get("source_object_name")
        if not name or name in seen:
            raise ValueError(f"Missing or duplicate active source_object_name: {name}")
        seen.add(name)
load_date = datetime.strptime(p_load_date, "%Y%m%d").date() if p_load_date else None
batch_folders = {}
for entry in notebookutils.fs.ls(p_root_path):
    name = entry.name.rstrip("/")
    if not entry.isDir or not re.fullmatch(r"\d{8}(?:_?\d{6})?", name):
        continue
    fmt = "%Y%m%d_%H%M%S" if "_" in name else "%Y%m%d%H%M%S" if len(name) == 14 else "%Y%m%d"
    timestamp = datetime.strptime(name, fmt)
    if load_date is None or timestamp.date() <= load_date:
        batch_folders[name] = timestamp
if p_batch_folder:
    if p_batch_folder not in batch_folders:
        raise FileNotFoundError(f"Batch folder {p_batch_folder} not found or exceeds p_load_date")
    batch_folder = p_batch_folder
elif batch_folders:
    batch_folder = max(batch_folders, key=batch_folders.get)
else:
    raise FileNotFoundError(f"NO_BATCH_FOLDER: No eligible batch folder found under {p_root_path}")

batch_upper_bound = batch_folders[batch_folder].strftime("%Y%m%d%H%M%S")
print(f"Resolved batch: {batch_folder} | upper bound: {batch_upper_bound} | root: {p_root_path}")
notebookutils.notebook.exit(batch_upper_bound)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
