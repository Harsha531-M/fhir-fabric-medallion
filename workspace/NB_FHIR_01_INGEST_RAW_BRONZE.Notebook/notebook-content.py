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

# # NB_FHIR_01_INGEST_RAW_BRONZE
# **API -> RAW -> BRONZE for one FHIR resource** (called by `PL_FHIR_MEDALLION` once per resource, in order Patient -> Encounter -> Observation -> Condition).
#
# | Step | What happens |
# |---|---|
# | 1 | Read settings from `CONTROL.FHIR_RESOURCE_CONFIG` + Variable Library `VL_FHIR` (nothing hard-coded) |
# | 2 | Resolve the extract window: first run = `LOOKBACK_DAYS` backfill, then `LAST_EXTRACT_WATERMARK - OVERLAP_MINUTES` |
# | 3 | Call `/{Resource}?_lastUpdated=ge..&_lastUpdated=lt..&_count=..&_sort=_lastUpdated` per UTC day, follow `Bundle.link[next]` |
# | 4 | Save every page **as-is** to `Files/RAW/FHIR/<Resource>/<yyyy>/<MM>/<dd>/<RUN_ID>/PAGE_nnnnn.json` |
# | 5 | Log every call to `CONTROL.FHIR_API_CALL_LOG` (url/params, API call time, saved time, status, entries) |
# | 6 | Explode Bundles -> `BRONZE.<RESOURCE>` (raw JSON per resource + metadata), **SCD2** on `RESOURCE_ID` / `RECORD_HASH` |
# | 7 | Move the watermark, write `CONTROL.FHIR_LOAD_LOG`, exit with a JSON summary for the pipeline |

# PARAMETERS CELL ********************

RESOURCE_NAME = "Patient"        # Patient | Encounter | Observation | Condition
PIPELINE_RUN_ID = "MANUAL"       # @pipeline().RunId from PL_FHIR_MEDALLION
LOOKBACK_DAYS_OVERRIDE = 0       # > 0 forces a fresh N-day backfill (ignores the watermark)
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

# ---- 1-2. Config + extract window ----
cfg = fu.get_resource_config(spark, env, RESOURCE_NAME)
reg = fu.RESOURCE_REGISTRY[RESOURCE_NAME]
run_id = fu.new_run_id()
run_start = fu.utc_now()

lookback_override = int(LOOKBACK_DAYS_OVERRIDE or 0)
watermark = None if lookback_override > 0 else cfg["LAST_EXTRACT_WATERMARK"]
window_start, window_end = fu.resolve_extract_window(
    watermark, lookback_override or cfg["LOOKBACK_DAYS"], cfg["OVERLAP_MINUTES"], now=run_start
)
print(f"RUN_ID={run_id}  {RESOURCE_NAME}  window {window_start:%Y-%m-%d %H:%M} -> {window_end:%Y-%m-%d %H:%M} UTC")
print(f"day buckets: {[w[0].strftime('%Y-%m-%d') for w in fu.build_day_windows(window_start, window_end)]}")


def log_failure(stage, exc, api_log=None):
    """Persist what we have + a FAILED row, then let the pipeline see the error."""
    api_log = list(api_log or [])
    if stage == "EXTRACT":
        api_log.append({
            "RUN_ID": run_id, "PIPELINE_RUN_ID": PIPELINE_RUN_ID, "RESOURCE_NAME": RESOURCE_NAME,
            "API_URL_OR_PARAMS": getattr(exc, "url", None), "HTTP_STATUS": getattr(exc, "status", None),
            "API_CALL_TIMESTAMP": fu.utc_now(), "RESPONSE_FORMAT": env.RESPONSE_FORMAT,
            "ERROR_MESSAGE": str(exc)[:4000],
        })
    fu.append_rows(spark, env, fu.TBL_API_CALL_LOG, api_log)
    fu.append_rows(spark, env, fu.TBL_LOAD_LOG, [{
        "RUN_ID": run_id, "PIPELINE_RUN_ID": PIPELINE_RUN_ID, "RESOURCE_NAME": RESOURCE_NAME,
        "LAYER": stage, "TARGET_TABLE": f"{fu.BRONZE_SCHEMA}.{reg['TABLE']}",
        "START_TIMESTAMP": run_start, "END_TIMESTAMP": fu.utc_now(), "STATUS": "FAILED",
        "ERROR_MESSAGE": str(exc)[:4000],
    }])
    fu.update_resource_config(spark, env, RESOURCE_NAME, {"LAST_RUN_ID": run_id, "LAST_RUN_STATUS": f"{stage}_FAILED"})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- 3-5. API -> RAW (as-is) + API call log ----
try:
    api_log = fu.extract_resource_to_raw(env, cfg, run_id, PIPELINE_RUN_ID, window_start, window_end)
except Exception as exc:
    log_failure("EXTRACT", exc, getattr(exc, "api_log", []))
    raise

fu.append_rows(spark, env, fu.TBL_API_CALL_LOG, api_log)
pages = len(api_log)
entries = sum(r["ENTRY_COUNT"] or 0 for r in api_log)
truncated = any(r["IS_TRUNCATED"] for r in api_log)
print(f"pages={pages} entries={entries} truncated={truncated}")
for r in api_log[:5]:
    print(f"  p{r['PAGE_NUMBER']:>3}  {r['WINDOW_DATE']}  {r['ENTRY_COUNT']:>4} entries  {r['RAW_FILE_PATH']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- 6. RAW -> BRONZE (SCD2 on raw resource JSON) ----
bronze_load_ts = fu.utc_now()
bronze_path = env.table_path(fu.BRONZE_SCHEMA, reg["TABLE"])
metrics = {"SOURCE_ROWS": 0, "ROWS_INSERTED": 0, "ROWS_EXPIRED": 0, "ROWS_UNCHANGED": 0}
max_loaded_ts = None
try:
    api_log_df = fu.rows_to_df(spark, api_log, fu.control_schemas()[fu.TBL_API_CALL_LOG])
    bronze_df = fu.build_bronze_df(spark, env, RESOURCE_NAME, api_log_df)
    if bronze_df is not None:
        bronze_df = bronze_df.withColumn("BRONZE_LOAD_TIMESTAMP", F.lit(bronze_load_ts.replace(tzinfo=None)).cast("timestamp"))
        if truncated:
            max_loaded_ts = bronze_df.agg(F.max("SOURCE_LAST_UPDATED")).collect()[0][0]
        if entries > 0:
            metrics = fu.scd2_merge(spark, bronze_path, bronze_df, ["RESOURCE_ID"], load_ts=bronze_load_ts)
except Exception as exc:
    log_failure("BRONZE", exc)
    raise
print(metrics)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---- 7. Watermark + load log ----
# Truncated (MAX_PAGES_PER_WINDOW hit): results are sorted by _lastUpdated, so only move up to what we loaded.
new_watermark = max_loaded_ts if (truncated and max_loaded_ts) else window_end
fu.update_resource_config(spark, env, RESOURCE_NAME, {
    "LAST_EXTRACT_WATERMARK": new_watermark,
    "LAST_RUN_ID": run_id,
    "LAST_RUN_STATUS": "BRONZE_PARTIAL" if truncated else "BRONZE_SUCCEEDED",
})
fu.append_rows(spark, env, fu.TBL_LOAD_LOG, [{
    "RUN_ID": run_id, "PIPELINE_RUN_ID": PIPELINE_RUN_ID, "RESOURCE_NAME": RESOURCE_NAME, "LAYER": "BRONZE",
    "TARGET_TABLE": f"{fu.BRONZE_SCHEMA}.{reg['TABLE']}", "SOURCE_ROWS": metrics["SOURCE_ROWS"],
    "ROWS_INSERTED": metrics["ROWS_INSERTED"], "ROWS_EXPIRED": metrics["ROWS_EXPIRED"],
    "ROWS_UNCHANGED": metrics["ROWS_UNCHANGED"], "START_TIMESTAMP": run_start, "END_TIMESTAMP": fu.utc_now(),
    "STATUS": "PARTIAL" if truncated else "SUCCEEDED", "ERROR_MESSAGE": None,
}])

result = {"RESOURCE_NAME": RESOURCE_NAME, "RUN_ID": run_id, "PAGES": pages, "ENTRIES": entries,
          "TRUNCATED": truncated, "NEW_WATERMARK": str(new_watermark), **metrics}
print(json.dumps(result, default=str, indent=2))
notebookutils.notebook.exit(json.dumps(result, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
