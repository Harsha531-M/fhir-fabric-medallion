# Power BI – 1-page "FHIR Clinical Activity" report (optional extension)

## Semantic model
* **Storage mode:** Direct Lake on `wh_fhir_edw` (New semantic model from the warehouse).
* **Tables:** `GOLD.DIM_PATIENT`, `GOLD.DIM_DATE`, `GOLD.FACT_ENCOUNTER`, `GOLD.FACT_OBSERVATION`, `GOLD.FACT_CONDITION`.
  Use the tables, not the `VW_*` views – views make Direct Lake fall back to DirectQuery.
* **Relationships** (single direction, many-to-one):

| From (many) | To (one) | Active |
|---|---|---|
| `FACT_ENCOUNTER[PATIENT_ID]` | `DIM_PATIENT[PATIENT_ID]` | ✔ |
| `FACT_OBSERVATION[PATIENT_ID]` | `DIM_PATIENT[PATIENT_ID]` | ✔ |
| `FACT_CONDITION[PATIENT_ID]` | `DIM_PATIENT[PATIENT_ID]` | ✔ |
| `FACT_ENCOUNTER[START_DATE_KEY]` | `DIM_DATE[DATE_KEY]` | ✔ |
| `FACT_OBSERVATION[EFFECTIVE_DATE_KEY]` | `DIM_DATE[DATE_KEY]` | ✔ |
| `FACT_CONDITION[ONSET_DATE_KEY]` | `DIM_DATE[DATE_KEY]` | ✔ |
| `FACT_CONDITION[RECORDED_DATE_KEY]` | `DIM_DATE[DATE_KEY]` | ✖ (USERELATIONSHIP) |

Mark `DIM_DATE` as date table (`FULL_DATE`). Hide keys, hash and audit columns.

## Measures (DAX)
```DAX
Patients              = CALCULATE ( DISTINCTCOUNT ( DIM_PATIENT[PATIENT_ID] ), DIM_PATIENT[PATIENT_ID] <> "-1" )
Known Patients        = CALCULATE ( [Patients], DIM_PATIENT[IS_INFERRED] = FALSE () )
Encounters            = COUNTROWS ( FACT_ENCOUNTER )
Observations          = COUNTROWS ( FACT_OBSERVATION )
Conditions            = COUNTROWS ( FACT_CONDITION )
Active Conditions     = CALCULATE ( [Conditions], FACT_CONDITION[IS_ACTIVE] = TRUE () )
Avg Encounter Minutes = AVERAGE ( FACT_ENCOUNTER[LENGTH_MINUTES] )
Encounters per Patient = DIVIDE ( [Encounters], [Patients] )
Abnormal Observations =
    CALCULATE ( [Observations],
        FILTER ( FACT_OBSERVATION,
            NOT ISBLANK ( FACT_OBSERVATION[VALUE_NUMERIC] ) &&
            ( FACT_OBSERVATION[VALUE_NUMERIC] < FACT_OBSERVATION[REF_RANGE_LOW]
              || FACT_OBSERVATION[VALUE_NUMERIC] > FACT_OBSERVATION[REF_RANGE_HIGH] ) ) )
Conditions Recorded   = CALCULATE ( [Conditions], USERELATIONSHIP ( FACT_CONDITION[RECORDED_DATE_KEY], DIM_DATE[DATE_KEY] ) )
Data Quality Issue %  =
    DIVIDE ( CALCULATE ( [Observations], NOT ISBLANK ( FACT_OBSERVATION[DQ_ISSUES] ) ), [Observations] )
```

## Page layout (16:9)
| Area | Visual | Fields |
|---|---|---|
| Top row | 5 KPI cards | Patients, Encounters, Observations, Active Conditions, Avg Encounter Minutes |
| Left slicers | Date range, Gender, Encounter class | `DIM_DATE[FULL_DATE]`, `DIM_PATIENT[GENDER]`, `FACT_ENCOUNTER[CLASS_CODE]` |
| Middle left | Line chart – daily activity | `DIM_DATE[FULL_DATE]` × Encounters, Observations |
| Middle right | Bar chart – top 10 conditions | `FACT_CONDITION[CODE_DISPLAY]` × Active Conditions (Top N filter) |
| Bottom left | Donut – encounters by class | `FACT_ENCOUNTER[CLASS_DISPLAY]` × Encounters |
| Bottom middle | Bar – top observation codes with abnormal count | `FACT_OBSERVATION[CODE_DISPLAY]` × Observations, Abnormal Observations |
| Bottom right | Table – patient list | `DIM_PATIENT[FULL_NAME]`, `GENDER`, `BIRTH_DATE`, Encounters, Active Conditions |
| Footer | Card | "Data as of" = `MAX ( FACT_OBSERVATION[SILVER_LOAD_TIMESTAMP] )` |

Note: public HAPI data is test data – expect many inferred patients and sparse coding; the `IS_INFERRED` slicer and the
Data Quality card make that visible instead of hiding it.
