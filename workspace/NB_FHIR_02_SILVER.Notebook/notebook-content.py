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

# # NB_FHIR_02_SILVER
# **BRONZE -> SILVER for one FHIR resource** - flatten, type, clean, deduplicate, **SCD2**.
#
# * Picks up only BRONZE versions loaded after `LAST_SILVER_WATERMARK` (incremental).
# * Dedup: newest `SOURCE_LAST_UPDATED` -> highest `SOURCE_VERSION_ID` -> latest API call.
# * Transforms are PySpark (`fu.transform_<resource>`): typed dates/timestamps, references resolved to ids
#   (`Patient/123` -> `PATIENT_ID = 123`), standardised casing, `DQ_ISSUES` flags.
# * `RECORD_HASH` = sha2 over business columns only, so a new FHIR version with no business change
#   does **not** open a new SCD2 row; lineage columns (`API_URL_OR_PARAMS`, `EXTRACTION_TIMESTAMP`, ...) are carried.

# PARAMETERS CELL ********************

RESOURCE_NAME = "Patient"
PIPELINE_RUN_ID = "MANUAL"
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

# ---- Incremental slice of BRONZE ----
cfg = fu.get_resource_config(spark, env, RESOURCE_NAME)
reg = fu.RESOURCE_REGISTRY[RESOURCE_NAME]
run_id = fu.new_run_id()
silver_load_ts = fu.utc_now()

bronze = spark.read.format("delta").load(env.table_path(fu.BRONZE_SCHEMA, reg["TABLE"]))
wm = cfg["LAST_SILVER_WATERMARK"]
increment = bronze if wm is None else bronze.where(F.col("BEGIN_EFFECTIVE_DATE") > F.lit(wm))
new_wm = increment.agg(F.max("BEGIN_EFFECTIVE_DATE")).collect()[0][0]
print(f"{RESOURCE_NAME}: silver watermark {wm} -> {new_wm}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- Transform + SCD2 MERGE into SILVER ----
silver_path = env.table_path(fu.SILVER_SCHEMA, reg["TABLE"])
metrics = {"SOURCE_ROWS": 0, "ROWS_INSERTED": 0, "ROWS_EXPIRED": 0, "ROWS_UNCHANGED": 0}
status, err = "SUCCEEDED", None
try:
    if new_wm is not None:
        silver_df = (
            fu.build_silver_df(increment, RESOURCE_NAME)
            .withColumn("SILVER_LOAD_TIMESTAMP", F.lit(silver_load_ts.replace(tzinfo=None)).cast("timestamp"))
        )
        metrics = fu.scd2_merge(spark, silver_path, silver_df, [reg["KEY"]], load_ts=silver_load_ts)
        fu.update_resource_config(spark, env, RESOURCE_NAME, {"LAST_SILVER_WATERMARK": new_wm,
                                                              "LAST_RUN_STATUS": "SILVER_SUCCEEDED"})
    else:
        status = "NO_CHANGES"
except Exception as exc:
    status, err = "FAILED", str(exc)[:4000]
    fu.update_resource_config(spark, env, RESOURCE_NAME, {"LAST_RUN_STATUS": "SILVER_FAILED"})
    raise
finally:
    fu.append_rows(spark, env, fu.TBL_LOAD_LOG, [{
        "RUN_ID": run_id, "PIPELINE_RUN_ID": PIPELINE_RUN_ID, "RESOURCE_NAME": RESOURCE_NAME, "LAYER": "SILVER",
        "TARGET_TABLE": f"{fu.SILVER_SCHEMA}.{reg['TABLE']}", "SOURCE_ROWS": metrics["SOURCE_ROWS"],
        "ROWS_INSERTED": metrics["ROWS_INSERTED"], "ROWS_EXPIRED": metrics["ROWS_EXPIRED"],
        "ROWS_UNCHANGED": metrics["ROWS_UNCHANGED"], "START_TIMESTAMP": silver_load_ts,
        "END_TIMESTAMP": fu.utc_now(), "STATUS": status, "ERROR_MESSAGE": err,
    }])
print(status, metrics)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

result = {"RESOURCE_NAME": RESOURCE_NAME, "RUN_ID": run_id, "STATUS": status, **metrics}
notebookutils.notebook.exit(json.dumps(result, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
