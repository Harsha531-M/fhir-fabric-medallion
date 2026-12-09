# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "lh_fhir"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_FHIR_00_SETUP  (run once, re-runnable)
# * Creates lakehouse schemas `CONTROL`, `BRONZE`, `SILVER` (schema-enabled lakehouse `lh_fhir`).
# * Creates control tables `CONTROL.FHIR_RESOURCE_CONFIG`, `CONTROL.FHIR_API_CALL_LOG`, `CONTROL.FHIR_LOAD_LOG`.
# * Creates empty `BRONZE.*` / `SILVER.*` Delta tables (same schemas the loads produce) so the warehouse can be deployed first.
# * Upserts resource settings from `Files/Config/fhir_resource_config.json` (watermarks are kept unless `RESET_WATERMARKS`).

# PARAMETERS CELL ********************

CONFIG_FILE = "Files/Config/fhir_resource_config.json"
RESET_WATERMARKS = False         # True = next run backfills LOOKBACK_DAYS again
VARIABLE_LIBRARY = "VL_FHIR"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- Bootstrap: Variable Library + shared library (same pattern as edw_utils) ----
import os, sys, json, importlib
import notebookutils
from pyspark.sql import functions as F

_vl = notebookutils.variableLibrary.getLibrary(VARIABLE_LIBRARY)
SHARED_LIB = "/lakehouse/default/Files/SharedLibrary"
if not os.path.exists(f"{SHARED_LIB}/fhir_utils.py"):
    # default lakehouse not pinned -> copy the library from OneLake
    SHARED_LIB = "/tmp/SharedLibrary"
    os.makedirs(SHARED_LIB, exist_ok=True)
    notebookutils.fs.cp(
        f"abfss://{_vl.WORKSPACE_NAME}@onelake.dfs.fabric.microsoft.com/{_vl.LAKEHOUSE_NAME}.Lakehouse/Files/SharedLibrary/fhir_utils.py",
        f"file:{SHARED_LIB}/fhir_utils.py",
    )
if SHARED_LIB not in sys.path:
    sys.path.insert(0, SHARED_LIB)

import fhir_utils as fu
importlib.reload(fu)
fu.configure_spark(spark)
fu.register_on_executors(spark, f"{SHARED_LIB}/fhir_utils.py")   # executors need it for the XML UDF

env = fu.load_env(VARIABLE_LIBRARY)
print(f"Lakehouse root : {env.lakehouse_root}")
print(f"FHIR base url  : {env.FHIR_BASE_URL}  format={env.RESPONSE_FORMAT}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for schema in (fu.CONTROL_SCHEMA, fu.BRONZE_SCHEMA, fu.SILVER_SCHEMA):
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    except Exception as exc:   # no default lakehouse pinned: folders are created on first write
        print(f"CREATE SCHEMA {schema} skipped: {exc}")

fu.ensure_control_tables(spark, env)
fu.ensure_layer_tables(spark, env)      # empty BRONZE/SILVER tables -> warehouse STG views can be created now

config_rows = json.loads(notebookutils.fs.head(env.files_path(CONFIG_FILE), 1_000_000))["resources"]
fu.seed_resource_config(spark, env, config_rows)

if RESET_WATERMARKS:
    for r in config_rows:
        fu.update_resource_config(spark, env, r["RESOURCE_NAME"], {"LAST_EXTRACT_WATERMARK": None,
                                                                   "LAST_SILVER_WATERMARK": None})

display(spark.read.format("delta").load(env.table_path(fu.CONTROL_SCHEMA, fu.TBL_RESOURCE_CONFIG)).orderBy("LOAD_ORDER"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
