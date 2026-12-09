# Architecture & Pipeline

## 1. Components

| Item | Type | Purpose |
|---|---|---|
| `lh_fhir` | Lakehouse (schemas enabled) | `Files/RAW`, `Files/SharedLibrary`, `Files/Config`; schemas `CONTROL`, `BRONZE`, `SILVER` |
| `wh_fhir_edw` | Warehouse | Schemas `STG` (views over the lakehouse), `GOLD` (star + views), `CONTROL` (run logs) |
| `VL_FHIR` | Variable Library | Environment values (workspace, lakehouse, base URL, format, HTTP retry); value set `PROD` |
| `NB_FHIR_00_SETUP` | Notebook | One-time / re-runnable setup and config seeding |
| `NB_FHIR_01_INGEST_RAW_BRONZE` | Notebook (param `RESOURCE_NAME`) | API → RAW → BRONZE |
| `NB_FHIR_02_SILVER` | Notebook (param `RESOURCE_NAME`) | BRONZE → SILVER |
| `NB_FHIR_99_VALIDATION` | Notebook | Evidence / data checks |
| `PL_FHIR_MEDALLION` | Data Pipeline | Orchestration |

## 2. Data flow

```mermaid
flowchart LR
    API[(HAPI FHIR R4<br/>/Patient /Encounter<br/>/Observation /Condition)]
    subgraph LH[lh_fhir Lakehouse]
        RAW[/Files/RAW/FHIR/&lt;Resource&gt;/yyyy/MM/dd/RUN_ID/PAGE_n.json/]
        LOG[(CONTROL.FHIR_API_CALL_LOG<br/>CONTROL.FHIR_LOAD_LOG<br/>CONTROL.FHIR_RESOURCE_CONFIG)]
        BR[(BRONZE.&lt;RESOURCE&gt;<br/>raw JSON + metadata<br/>SCD2 on RESOURCE_ID)]
        SV[(SILVER.&lt;RESOURCE&gt;<br/>flattened, typed, deduped<br/>SCD2 on business key)]
    end
    subgraph WH[wh_fhir_edw Warehouse]
        STG[STG.VW_SILVER_*<br/>current rows, typed VARCHAR]
        GOLD[(GOLD.DIM_PATIENT<br/>GOLD.FACT_ENCOUNTER<br/>GOLD.FACT_OBSERVATION<br/>GOLD.FACT_CONDITION<br/>GOLD.DIM_DATE)]
        VW[GOLD.VW_* reporting views]
    end
    PBI[Power BI<br/>Direct Lake]
    API -- "paged GET (_lastUpdated window, _count, next link)" --> RAW
    API -. per page .-> LOG
    RAW -- "NB_FHIR_01: explode Bundle.entry" --> BR
    BR -- "NB_FHIR_02: PySpark transforms" --> SV
    SV --> STG -- "p_Merge_* (MERGE on RECORD_HASH)" --> GOLD --> VW
    GOLD --> PBI
```

## 3. Pipeline `PL_FHIR_MEDALLION`

```mermaid
flowchart LR
    S[LOG_PIPELINE_STARTED] --> FE
    subgraph FE[FE_RESOURCES_IN_ORDER - ForEach, isSequential = true<br/>items = RESOURCE_LIST: Patient, Encounter, Observation, Condition]
        N1[NB_INGEST_API_RAW_BRONZE<br/>RESOURCE_NAME = item] --> N2[NB_BRONZE_TO_SILVER<br/>RESOURCE_NAME = item]
    end
    FE --> P1[p_Merge_DIM_PATIENT] --> P2[p_Merge_FACT_ENCOUNTER] --> P3[p_Merge_FACT_OBSERVATION] --> P4[p_Merge_FACT_CONDITION] --> OK[LOG_PIPELINE_SUCCEEDED]
    OK -. Skipped = something failed .-> F[LOG_PIPELINE_FAILED] --> X[FAIL_PIPELINE]
```

* **Order** is enforced by a *sequential* ForEach over the `RESOURCE_LIST` parameter
  (default `["Patient","Encounter","Observation","Condition"]`) – the order is configuration, not code.
* Per resource: API → RAW → BRONZE, then BRONZE → SILVER, before the next resource starts.
* All notebook activities share `sessionTag = fhir_medallion` so, with *high concurrency for pipelines*
  enabled in workspace Spark settings, the 8 notebook runs reuse one Spark session (startup time + CU).
* GOLD procs run after all four resources: DIM first, facts after (facts create inferred patients if needed).
* Error handling: if any activity fails, `LOG_PIPELINE_SUCCEEDED` is *skipped* → `LOG_PIPELINE_FAILED`
  writes the failure to `CONTROL.PIPELINE_RUN_LOG` → `FAIL_PIPELINE` marks the run failed (alerts still fire).
* Parameters: `RESOURCE_LIST` (array), `LOOKBACK_DAYS_OVERRIDE` (int, `0` = use watermark; `>0` = re-backfill N days).
* Suggested schedule: daily (e.g. 06:00 IST). Notebook activities retry once after 2 minutes (public API flakiness).

## 4. Incremental extraction

| Run | Window per resource |
|---|---|
| First run | `[midnight UTC (today − LOOKBACK_DAYS), now)` → split into UTC day buckets (3 days back + today) |
| Daily runs | `[LAST_EXTRACT_WATERMARK − OVERLAP_MINUTES, now)` (overlap re-reads 15 min to cover commit lag; SCD2 hash makes re-reads idempotent) |
| `MAX_PAGES_PER_WINDOW` reached | Stop extracting, flag `IS_TRUNCATED`, move the watermark only to the newest `meta.lastUpdated` actually loaded (results are `_sort=_lastUpdated`), so the next run resumes without gaps |
| Failure | Watermark unchanged, partial API log + `FAILED` row persisted, next run re-extracts the same window under a new `RUN_ID` |

Pagination follows `Bundle.link[relation="next"]` (HAPI `_getpages` links). HAPI returns these with `http://`;
`fu.normalize_next_url` keeps them on the configured `https://` base. HTTP retries with exponential backoff on
429/5xx honour `Retry-After`.

## 5. Versioning (SCD Type 2)

Both BRONZE and SILVER use `fu.scd2_merge` – the same pattern as the team DIM notebooks:

| Case | Action |
|---|---|
| New key | Insert, `IS_CURRENT = 1`, `END_EFFECTIVE_DATE = 9999-12-31` |
| Same key, same `RECORD_HASH` | No change (re-read pages, overlap windows) |
| Same key, different `RECORD_HASH` | Expire current row (`IS_CURRENT = 0`, `END_EFFECTIVE_DATE = load time`) + insert new version |
| Incoming `SOURCE_LAST_UPDATED` older than current | Ignored (out-of-order guard) |

* **BRONZE** hash = sha2 of the raw resource JSON → every new FHIR version is kept (full audit trail).
* **SILVER** hash = sha2 of the flattened business columns only → a new FHIR version with no reportable
  change (e.g. only `meta`/narrative changed) does *not* open a new SILVER version.
* **GOLD** holds the current state (type 1 update when the SILVER hash changes); history is exposed through
  `GOLD.VW_PATIENT_HISTORY` (SILVER SCD2) – keeps the star small and Direct Lake friendly.

## 6. Metadata captured

| Column / table | Meaning |
|---|---|
| `EXTRACTION_TIMESTAMP` | Start of the extraction run for this resource |
| `API_URL_OR_PARAMS` | Exact URL (with search params / `_getpages` token) that returned the row |
| `API_CALL_TIMESTAMP` | When that page was requested |
| `RESPONSE_SAVED_TIMESTAMP` | When the page was written to RAW |
| `BRONZE_LOAD_TIMESTAMP` / `SILVER_LOAD_TIMESTAMP` | When the row was written to the layer |
| `RUN_ID`, `PAGE_NUMBER`, `RAW_FILE_PATH`, `WINDOW_DATE` | Lineage back to the exact RAW file |
| `SOURCE_VERSION_ID`, `SOURCE_LAST_UPDATED` | FHIR `meta.versionId` / `meta.lastUpdated` |
| `CONTROL.FHIR_API_CALL_LOG` | One row per API page call (status, entries, duration, next link, truncation, error) |
| `CONTROL.FHIR_LOAD_LOG` | One row per layer load (rows inserted / expired / unchanged, status) |
| `CONTROL.PROC_RUN_LOG` (warehouse) | One row per GOLD proc run (incremental bound used, rows, status) |
| `CONTROL.PIPELINE_RUN_LOG` (warehouse) | Pipeline start / success / failure |

## 7. Design notes

* **Capacity (CU):** tight `VARCHAR` lengths in the warehouse (no `NVARCHAR`/`MAX`), incremental slices at every
  layer (watermarks in SILVER, last-successful-run bound in procs), one shared Spark session, small page files.
* **Late-arriving patients:** an Encounter/Observation/Condition updated in the window often references a Patient
  last updated months ago. Fact procs insert an *inferred* `DIM_PATIENT` member (`IS_INFERRED = 1`) so joins never
  drop facts; `p_Merge_DIM_PATIENT` overwrites it when the real Patient arrives. Non-patient subjects (Group,
  Device) map to the `-1` unknown member.
* **Messy public data:** SILVER parses every primitive as string then casts safely (bad dates/numbers → NULL, not
  job failure) and records `DQ_ISSUES`; `IS_PARSE_ERROR` flags unparseable resources.
* **Re-processing:** RAW is immutable; BRONZE can be rebuilt from any RAW run, SILVER from BRONZE
  (reset `LAST_SILVER_WATERMARK`), GOLD with `@FULL_REFRESH = 1`.
* **Deletes:** FHIR search does not return deleted resources; `_history` based delete capture is a possible extension.
