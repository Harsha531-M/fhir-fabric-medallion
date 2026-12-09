# Setup Guide (Fabric trial, ~20 minutes)

## 1. Create the items
1. Start a Fabric trial (personal Microsoft account) and create workspace **`ws_fhir_dev`**.
2. New **Lakehouse** `lh_fhir` – tick **Lakehouse schemas**.
3. New **Warehouse** `wh_fhir_edw`.
4. Workspace settings → Data Engineering/Science → Spark settings → High concurrency → enable
   **"For pipeline running multiple notebooks"** (lets the 8 notebook runs share one session via `sessionTag`).

## 2. Bring the code in
**Option A – Git integration (recommended)**
1. Push this repo to GitHub / Azure DevOps.
2. Workspace settings → Git integration → connect the repo, **Git folder = `workspace`** → Update all.
   This creates `VL_FHIR`, the four notebooks and `PL_FHIR_MEDALLION`.

**Option B – manual**: import `notebooks_ipynb/*.ipynb`, create Variable Library `VL_FHIR` with the variables in
`workspace/VL_FHIR.VariableLibrary/variables.json`, and create the pipeline from
`workspace/PL_FHIR_MEDALLION.DataPipeline/pipeline-content.json` (pipeline → View → Edit JSON code).

## 3. Variable Library
Open `VL_FHIR` and set `WORKSPACE_NAME` to your workspace name (and `LAKEHOUSE_NAME` if different).
Set `RESPONSE_FORMAT = xml` to run the XML variant.

## 4. Lakehouse files
Upload to `lh_fhir`:
* `shared_library/fhir_utils.py` → `Files/SharedLibrary/fhir_utils.py`
* `config/fhir_resource_config.json` → `Files/Config/fhir_resource_config.json`

## 5. Pin the default lakehouse
Open each notebook → Lakehouse explorer → add `lh_fhir` and make it default (the bootstrap cell falls back to copying
the library from OneLake if you skip this, but `CREATE SCHEMA` in setup needs it).

## 6. Setup notebook
Run `NB_FHIR_00_SETUP` once → creates the `CONTROL/BRONZE/SILVER` schemas, control tables, **empty BRONZE/SILVER
tables** (so the warehouse views can be created before any data arrives) and seeds the resource config.

## 7. Warehouse objects
Run in `wh_fhir_edw` in this order (SSMS / VS Code mssql – the scripts use `GO` batch separators; in the Fabric SQL
editor run each batch separately):
```
warehouse/00_SCHEMAS.sql
warehouse/01_CONTROL.sql
warehouse/02_STG_VIEWS.sql          (only file that names the lakehouse - replace lh_fhir if yours differs)
warehouse/03_GOLD_TABLES.sql
warehouse/procs/p_Merge_DIM_DATE.sql          (also loads the calendar)
warehouse/procs/p_Merge_DIM_PATIENT.sql
warehouse/procs/p_Merge_FACT_ENCOUNTER.sql
warehouse/procs/p_Merge_FACT_OBSERVATION.sql
warehouse/procs/p_Merge_FACT_CONDITION.sql
warehouse/04_GOLD_VIEWS.sql
```

## 8. Day 1 – backfill
Open `PL_FHIR_MEDALLION` → if Git sync did not bind them, re-select the notebooks in the two notebook activities and
`wh_fhir_edw` in the stored-procedure activities (the JSON carries `<<...>>` placeholders for IDs) → **Run**.
With empty watermarks each resource backfills 3 days + today, bucketed by day, with pagination.

## 9. Days 2-3 – incremental + SCD2
Schedule the pipeline daily (or run it on the next days). Each run extracts only from the watermark, re-reads a
15-minute overlap and SCD2 keeps every changed version. Check with `NB_FHIR_99_VALIDATION` and:
```sql
SELECT * FROM GOLD.VW_LOAD_AUDIT ORDER BY START_TIMESTAMP DESC;
SELECT * FROM GOLD.VW_PATIENT_HISTORY WHERE PATIENT_ID IN
      (SELECT PATIENT_ID FROM GOLD.VW_PATIENT_HISTORY GROUP BY PATIENT_ID HAVING COUNT(*) > 1);
```

## Tuning knobs (no code change)
| Setting | Where | Default |
|---|---|---|
| Look-back for first run | `CONTROL.FHIR_RESOURCE_CONFIG.LOOKBACK_DAYS` | 3 |
| Page size | `PAGE_SIZE` | 200 |
| Safety cap per day bucket | `MAX_PAGES_PER_WINDOW` | 25 (= 5,000 resources/day/resource) |
| Overlap on incremental runs | `OVERLAP_MINUTES` | 15 |
| Extra FHIR search params | `EXTRA_SEARCH_PARAMS` (e.g. `_elements=...`) | none |
| Re-backfill | pipeline parameter `LOOKBACK_DAYS_OVERRIDE` | 0 |
| Reset everything | `NB_FHIR_00_SETUP` with `RESET_WATERMARKS = True`; procs with `@FULL_REFRESH = 1` | |

To change the config, edit the JSON in `Files/Config` and re-run `NB_FHIR_00_SETUP` (watermarks are preserved).
