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

# # NB_FHIR_99_VALIDATION
# Evidence queries for the submission: row counts per layer, API pagination log, SCD2 integrity
# (exactly one current row per key, no overlapping effective ranges) and version history examples.

# PARAMETERS CELL ********************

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

def t(schema, table):
    return spark.read.format("delta").load(env.table_path(schema, table))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- Row counts per layer ----
rows = []
for res, reg in fu.RESOURCE_REGISTRY.items():
    for layer in (fu.BRONZE_SCHEMA, fu.SILVER_SCHEMA):
        try:
            df = t(layer, reg["TABLE"])
            rows.append((res, layer, df.count(), df.where("IS_CURRENT").count()))
        except Exception:
            rows.append((res, layer, None, None))
display(spark.createDataFrame(rows, "RESOURCE STRING, LAYER STRING, TOTAL_ROWS BIGINT, CURRENT_ROWS BIGINT"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- API calls: pages per resource / day, timings ----
display(
    t(fu.CONTROL_SCHEMA, fu.TBL_API_CALL_LOG)
    .groupBy("RESOURCE_NAME", "WINDOW_DATE", "RUN_ID")
    .agg(F.count("*").alias("PAGES"), F.sum("ENTRY_COUNT").alias("ENTRIES"),
         F.min("API_CALL_TIMESTAMP").alias("FIRST_CALL"), F.max("RESPONSE_SAVED_TIMESTAMP").alias("LAST_SAVED"),
         F.max(F.col("IS_TRUNCATED").cast("int")).alias("TRUNCATED"), F.max("ERROR_MESSAGE").alias("ERROR"))
    .orderBy("RESOURCE_NAME", "WINDOW_DATE")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- SCD2 integrity: one current row per key, no overlaps ----
from pyspark.sql import Window
checks = []
for res, reg in fu.RESOURCE_REGISTRY.items():
    for layer, key in ((fu.BRONZE_SCHEMA, "RESOURCE_ID"), (fu.SILVER_SCHEMA, reg["KEY"])):
        try:
            df = t(layer, reg["TABLE"])
        except Exception:
            continue
        multi_current = df.where("IS_CURRENT").groupBy(key).count().where("count > 1").count()
        w = Window.partitionBy(key).orderBy("BEGIN_EFFECTIVE_DATE")
        overlaps = (df.withColumn("NEXT_BEGIN", F.lead("BEGIN_EFFECTIVE_DATE").over(w))
                      .where("NEXT_BEGIN IS NOT NULL AND END_EFFECTIVE_DATE > NEXT_BEGIN").count())
        checks.append((res, layer, multi_current, overlaps))
display(spark.createDataFrame(checks, "RESOURCE STRING, LAYER STRING, KEYS_WITH_MULTIPLE_CURRENT BIGINT, OVERLAPPING_RANGES BIGINT"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- Version history example: patients that changed across daily loads ----
p = t(fu.SILVER_SCHEMA, "PATIENT")
changed = p.groupBy("PATIENT_ID").count().where("count > 1").limit(5)
display(p.join(changed.select("PATIENT_ID"), "PATIENT_ID")
         .select("PATIENT_ID", "SOURCE_VERSION_ID", "FULL_NAME", "GENDER", "BIRTH_DATE", "CITY",
                 "BEGIN_EFFECTIVE_DATE", "END_EFFECTIVE_DATE", "IS_CURRENT", "API_URL_OR_PARAMS")
         .orderBy("PATIENT_ID", "BEGIN_EFFECTIVE_DATE"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- Load log ----
display(t(fu.CONTROL_SCHEMA, fu.TBL_LOAD_LOG).orderBy(F.col("START_TIMESTAMP").desc()).limit(50))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
