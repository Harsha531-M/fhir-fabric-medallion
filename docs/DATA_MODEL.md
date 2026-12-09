# Data Model & Table Relationships

## 1. Layer catalogue

| Layer | Object | Grain | Key | Versioning |
|---|---|---|---|---|
| RAW | `Files/RAW/FHIR/<Resource>/<yyyy>/<MM>/<dd>/<RUN_ID>/PAGE_nnnnn.json` | One API page (Bundle) as returned | file path | immutable, one folder per run |
| CONTROL | `CONTROL.FHIR_RESOURCE_CONFIG` | One row per resource | `RESOURCE_NAME` | watermarks updated per run |
| CONTROL | `CONTROL.FHIR_API_CALL_LOG` | One row per API page call | `RUN_ID, RESOURCE_NAME, PAGE_NUMBER` | append |
| CONTROL | `CONTROL.FHIR_LOAD_LOG` | One row per layer load | `RUN_ID, LAYER` | append |
| BRONZE | `BRONZE.PATIENT`, `ENCOUNTER`, `OBSERVATION`, `CONDITION` | One row per resource version | `RESOURCE_ID` (+ `BEGIN_EFFECTIVE_DATE`) | SCD2, hash of raw JSON |
| SILVER | `SILVER.PATIENT` / `ENCOUNTER` / `OBSERVATION` / `CONDITION` | One row per business version | `PATIENT_ID` / `ENCOUNTER_ID` / ... | SCD2, hash of business columns |
| GOLD | `GOLD.DIM_PATIENT`, `GOLD.DIM_DATE` | Patient / calendar day | `PATIENT_ID` / `DATE_KEY` | current state (+ inferred members) |
| GOLD | `GOLD.FACT_ENCOUNTER`, `FACT_OBSERVATION`, `FACT_CONDITION` | One row per resource | resource id | current state |

## 2. GOLD star schema

```mermaid
erDiagram
    DIM_PATIENT ||--o{ FACT_ENCOUNTER : "PATIENT_ID"
    DIM_PATIENT ||--o{ FACT_OBSERVATION : "PATIENT_ID"
    DIM_PATIENT ||--o{ FACT_CONDITION : "PATIENT_ID"
    FACT_ENCOUNTER |o--o{ FACT_OBSERVATION : "ENCOUNTER_ID"
    FACT_ENCOUNTER |o--o{ FACT_CONDITION : "ENCOUNTER_ID"
    FACT_CONDITION |o--o{ FACT_ENCOUNTER : "PRIMARY_DIAGNOSIS_CONDITION_ID"
    DIM_DATE ||--o{ FACT_ENCOUNTER : "START_DATE_KEY"
    DIM_DATE ||--o{ FACT_OBSERVATION : "EFFECTIVE_DATE_KEY"
    DIM_DATE ||--o{ FACT_CONDITION : "ONSET_DATE_KEY"

    DIM_PATIENT {
        VARCHAR64 PATIENT_ID PK
        VARCHAR300 FULL_NAME
        VARCHAR20 GENDER
        DATE BIRTH_DATE
        VARCHAR100 CITY
        VARCHAR50 STATE
        VARCHAR50 COUNTRY
        BIT IS_DECEASED
        BIT IS_INFERRED
        VARCHAR64 RECORD_HASH
    }
    FACT_ENCOUNTER {
        VARCHAR64 ENCOUNTER_ID PK
        VARCHAR64 PATIENT_ID FK
        INT START_DATE_KEY FK
        VARCHAR30 STATUS
        VARCHAR30 CLASS_CODE
        VARCHAR250 TYPE_DISPLAY
        DATETIME2 PERIOD_START_TS
        DATETIME2 PERIOD_END_TS
        INT LENGTH_MINUTES
        VARCHAR64 PRIMARY_DIAGNOSIS_CONDITION_ID
    }
    FACT_OBSERVATION {
        VARCHAR64 OBSERVATION_ID PK
        VARCHAR64 PATIENT_ID FK
        VARCHAR64 ENCOUNTER_ID FK
        INT EFFECTIVE_DATE_KEY FK
        VARCHAR50 CATEGORY_CODE
        VARCHAR50 CODE
        VARCHAR300 CODE_DISPLAY
        DECIMAL VALUE_NUMERIC
        VARCHAR50 VALUE_UNIT
        VARCHAR1000 COMPONENT_SUMMARY
    }
    FACT_CONDITION {
        VARCHAR64 CONDITION_ID PK
        VARCHAR64 PATIENT_ID FK
        VARCHAR64 ENCOUNTER_ID FK
        INT ONSET_DATE_KEY FK
        INT RECORDED_DATE_KEY FK
        VARCHAR30 CLINICAL_STATUS
        BIT IS_ACTIVE
        VARCHAR50 CODE
        VARCHAR300 CODE_DISPLAY
    }
    DIM_DATE {
        INT DATE_KEY PK
        DATE FULL_DATE
        VARCHAR7 YEAR_MONTH
        VARCHAR10 DAY_NAME
    }
```

Relationship rules
* FHIR references are resolved in SILVER: `subject.reference = "Patient/123"` (or a full URL / `_history` URL) → `PATIENT_ID = '123'`;
  `encounter.reference` → `ENCOUNTER_ID`; `Encounter.diagnosis[0].condition` → `PRIMARY_DIAGNOSIS_CONDITION_ID`.
* Every fact has a non-null `PATIENT_ID`: real patient, **inferred** patient (`IS_INFERRED = 1`, created by the fact
  proc when the patient is outside the load window) or `-1` (subject is not a Patient).
* Missing dates map to `DATE_KEY = 19000101` (Unknown row in `DIM_DATE`).
* Primary keys are declared `NONCLUSTERED NOT ENFORCED` (Fabric Warehouse) for the optimizer / Power BI; uniqueness is
  guaranteed by the MERGE on the key.

## 3. Common columns

| Column | BRONZE | SILVER | GOLD | Notes |
|---|:-:|:-:|:-:|---|
| `RESOURCE_ID` / business id | ✔ | ✔ | ✔ | FHIR `id` |
| `RESOURCE_JSON` | ✔ | | | raw resource as returned |
| `SOURCE_VERSION_ID`, `SOURCE_LAST_UPDATED` | ✔ | ✔ | ✔ | FHIR `meta` |
| `EXTRACTION_TIMESTAMP`, `API_URL_OR_PARAMS` | ✔ | ✔ | (via STG) | required metadata |
| `API_CALL_TIMESTAMP`, `RESPONSE_SAVED_TIMESTAMP`, `RUN_ID`, `PAGE_NUMBER`, `RAW_FILE_PATH`, `WINDOW_DATE` | ✔ | partly | | lineage |
| `RECORD_HASH` | ✔ raw JSON | ✔ business cols | ✔ (from SILVER) | change detection |
| `BEGIN_EFFECTIVE_DATE`, `END_EFFECTIVE_DATE`, `IS_CURRENT` | ✔ | ✔ | | SCD2 |
| `DQ_ISSUES`, `IS_PARSE_ERROR` | | ✔ | `DQ_ISSUES` | data quality flags |
| `DW_INSERT_DATE`, `DW_UPDATE_DATE`, `LAST_PIPELINE_RUN_ID`, `SILVER_LOAD_TIMESTAMP` | | | ✔ | warehouse audit |

## 4. SILVER column dictionary

**SILVER.PATIENT** – `PATIENT_ID`, `IDENTIFIER_SYSTEM`, `IDENTIFIER_VALUE` (first identifier), `IS_ACTIVE`, `NAME_PREFIX`,
`GIVEN_NAME`, `FAMILY_NAME`, `FULL_NAME` (official name preferred, else first; `text` else given + family), `GENDER`
(male/female/other/unknown), `BIRTH_DATE` (partial dates → 1st of period; future dates → NULL), `IS_DECEASED`,
`DECEASED_DATETIME`, `PHONE`, `EMAIL` (lower-case), `ADDRESS_LINE`, `CITY` (Init Cap), `STATE`, `POSTAL_CODE`, `COUNTRY`
(upper-case, home address preferred), `MARITAL_STATUS_CODE`, `MARITAL_STATUS`, `PREFERRED_LANGUAGE`,
`GENERAL_PRACTITIONER_REF`, `MANAGING_ORGANIZATION_REF`.

**SILVER.ENCOUNTER** – `ENCOUNTER_ID`, `STATUS`, `CLASS_CODE`, `CLASS_DISPLAY`, `TYPE_CODE`, `TYPE_DISPLAY`, `SERVICE_TYPE`,
`PRIORITY_CODE`, `PATIENT_ID`, `SUBJECT_REFERENCE`, `PRACTITIONER_REF`, `PERIOD_START_TS`, `PERIOD_END_TS`,
`LENGTH_MINUTES` (derived, only when end ≥ start), `REASON_CODE`, `REASON_DISPLAY`, `PRIMARY_DIAGNOSIS_CONDITION_ID`,
`DISCHARGE_DISPOSITION`, `LOCATION_REF`, `SERVICE_PROVIDER_REF`.

**SILVER.OBSERVATION** – `OBSERVATION_ID`, `STATUS`, `CATEGORY_CODE`, `CATEGORY_DISPLAY`, `CODE_SYSTEM`, `CODE`,
`CODE_DISPLAY`, `PATIENT_ID`, `SUBJECT_REFERENCE`, `ENCOUNTER_ID`, `EFFECTIVE_TS` (dateTime / period.start / instant),
`ISSUED_TS`, `VALUE_TYPE` (Quantity / CodeableConcept / String / Boolean / Integer / Component / DataAbsent),
`VALUE_NUMERIC`, `VALUE_UNIT`, `VALUE_TEXT`, `VALUE_CODE`, `INTERPRETATION_CODE`, `REF_RANGE_LOW`, `REF_RANGE_HIGH`,
`COMPONENT_COUNT`, `COMPONENT_SUMMARY` (e.g. `Systolic=120 mm[Hg] | Diastolic=80 mm[Hg]`).

**SILVER.CONDITION** – `CONDITION_ID`, `CLINICAL_STATUS`, `VERIFICATION_STATUS`, `IS_ACTIVE` (active / recurrence / relapse),
`CATEGORY_CODE`, `CATEGORY_DISPLAY`, `SEVERITY_CODE`, `SEVERITY_DISPLAY`, `CODE_SYSTEM`, `CODE`, `CODE_DISPLAY`,
`PATIENT_ID`, `SUBJECT_REFERENCE`, `ENCOUNTER_ID`, `ONSET_TS`, `ABATEMENT_TS`, `RECORDED_DATE`, `RECORDER_REF`, `ASSERTER_REF`.

## 5. GOLD views

| View | Use |
|---|---|
| `GOLD.VW_PATIENT_360` | One row per patient: age, location, encounter / observation / condition counts, last activity |
| `GOLD.VW_ENCOUNTER_ANALYTICS` | Encounters with patient + calendar attributes, length of stay |
| `GOLD.VW_OBSERVATION_ANALYTICS` | Observations with `RANGE_FLAG` (LOW / HIGH / NORMAL / NO_RANGE) |
| `GOLD.VW_CONDITION_ANALYTICS` | Conditions with clinical status, severity, patient gender (prevalence) |
| `GOLD.VW_DAILY_RESOURCE_ACTIVITY` | Records per resource per `lastUpdated` day |
| `GOLD.VW_PATIENT_HISTORY` | All SCD2 versions of patients (from SILVER) |
| `GOLD.VW_LOAD_AUDIT` | BRONZE/SILVER load log + GOLD proc log in one place |
