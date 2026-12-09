/* =====================================================================================
   GOLD.p_Merge_FACT_ENCOUNTER
   SILVER (current rows, via STG.VW_SILVER_ENCOUNTER) -> GOLD.FACT_ENCOUNTER
   Incremental: only SILVER rows loaded after this proc's last successful run (CONTROL.PROC_RUN_LOG).
   MERGE on ENCOUNTER_ID: insert new, update when RECORD_HASH changed, skip unchanged.
   ===================================================================================== */
CREATE OR ALTER PROCEDURE GOLD.p_Merge_FACT_ENCOUNTER
    @PIPELINE_RUN_ID VARCHAR(64) = 'MANUAL',
    @FULL_REFRESH    BIT = 0
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @PROC_NAME     VARCHAR(128) = 'GOLD.p_Merge_FACT_ENCOUNTER';
    DECLARE @START_TIME    DATETIME2(6) = SYSUTCDATETIME();
    DECLARE @LAST_REFRESH  DATETIME2(6) = '1900-01-01';
    DECLARE @ROWS_INSERTED INT = 0;
    DECLARE @ROWS_UPDATED  INT = 0;

    IF @FULL_REFRESH = 0
        SELECT @LAST_REFRESH = ISNULL(MAX(START_TIME), '1900-01-01')
        FROM CONTROL.PROC_RUN_LOG
        WHERE PROC_NAME = @PROC_NAME AND STATUS = 'SUCCEEDED';

    BEGIN TRY

        /* Late-arriving patients: the fact references a Patient not loaded yet (outside the 2-3 day window).
           Insert an inferred member; p_Merge_DIM_PATIENT overwrites it when the real Patient arrives. */
        INSERT INTO GOLD.DIM_PATIENT (PATIENT_ID, FULL_NAME, GENDER, IS_INFERRED, RECORD_HASH,
                                      DW_INSERT_DATE, DW_UPDATE_DATE, LAST_PIPELINE_RUN_ID)
        SELECT DISTINCT S.PATIENT_ID, 'Unknown (not yet loaded)', 'unknown', 1, 'INFERRED',
               @START_TIME, @START_TIME, @PIPELINE_RUN_ID
        FROM STG.VW_SILVER_ENCOUNTER AS S
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
          AND S.PATIENT_ID IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM GOLD.DIM_PATIENT AS D WHERE D.PATIENT_ID = S.PATIENT_ID);

        SELECT @ROWS_INSERTED = ISNULL(SUM(CASE WHEN T.ENCOUNTER_ID IS NULL THEN 1 ELSE 0 END), 0),
               @ROWS_UPDATED  = ISNULL(SUM(CASE WHEN T.ENCOUNTER_ID IS NOT NULL AND T.RECORD_HASH <> S.RECORD_HASH THEN 1 ELSE 0 END), 0)
        FROM STG.VW_SILVER_ENCOUNTER AS S
        LEFT JOIN GOLD.FACT_ENCOUNTER AS T ON T.ENCOUNTER_ID = S.ENCOUNTER_ID
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH;

        MERGE GOLD.FACT_ENCOUNTER AS T
        USING
        (
            SELECT S.ENCOUNTER_ID,
                   ISNULL(S.PATIENT_ID, '-1') AS PATIENT_ID,
                   S.STATUS,
                   S.CLASS_CODE,
                   S.CLASS_DISPLAY,
                   S.TYPE_CODE,
                   S.TYPE_DISPLAY,
                   S.SERVICE_TYPE,
                   S.PRIORITY_CODE,
                   S.SUBJECT_REFERENCE,
                   S.PRACTITIONER_REF,
                   S.PERIOD_START_TS,
                   S.PERIOD_END_TS,
                   S.LENGTH_MINUTES,
                   S.REASON_CODE,
                   S.REASON_DISPLAY,
                   S.PRIMARY_DIAGNOSIS_CONDITION_ID,
                   S.DISCHARGE_DISPOSITION,
                   S.LOCATION_REF,
                   S.SERVICE_PROVIDER_REF,
                   S.DQ_ISSUES,
                   S.SOURCE_VERSION_ID,
                   S.SOURCE_LAST_UPDATED,
                   S.RECORD_HASH,
                   S.SILVER_LOAD_TIMESTAMP,
                   ISNULL(YEAR(S.PERIOD_START_TS) * 10000 + MONTH(S.PERIOD_START_TS) * 100 + DAY(S.PERIOD_START_TS), 19000101) AS START_DATE_KEY
            FROM STG.VW_SILVER_ENCOUNTER AS S
            WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
        ) AS S
        ON T.ENCOUNTER_ID = S.ENCOUNTER_ID
        WHEN MATCHED AND T.RECORD_HASH <> S.RECORD_HASH THEN
            UPDATE SET T.PATIENT_ID = S.PATIENT_ID,
                       T.STATUS = S.STATUS,
                       T.CLASS_CODE = S.CLASS_CODE,
                       T.CLASS_DISPLAY = S.CLASS_DISPLAY,
                       T.TYPE_CODE = S.TYPE_CODE,
                       T.TYPE_DISPLAY = S.TYPE_DISPLAY,
                       T.SERVICE_TYPE = S.SERVICE_TYPE,
                       T.PRIORITY_CODE = S.PRIORITY_CODE,
                       T.SUBJECT_REFERENCE = S.SUBJECT_REFERENCE,
                       T.PRACTITIONER_REF = S.PRACTITIONER_REF,
                       T.PERIOD_START_TS = S.PERIOD_START_TS,
                       T.PERIOD_END_TS = S.PERIOD_END_TS,
                       T.LENGTH_MINUTES = S.LENGTH_MINUTES,
                       T.REASON_CODE = S.REASON_CODE,
                       T.REASON_DISPLAY = S.REASON_DISPLAY,
                       T.PRIMARY_DIAGNOSIS_CONDITION_ID = S.PRIMARY_DIAGNOSIS_CONDITION_ID,
                       T.DISCHARGE_DISPOSITION = S.DISCHARGE_DISPOSITION,
                       T.LOCATION_REF = S.LOCATION_REF,
                       T.SERVICE_PROVIDER_REF = S.SERVICE_PROVIDER_REF,
                       T.DQ_ISSUES = S.DQ_ISSUES,
                       T.SOURCE_VERSION_ID = S.SOURCE_VERSION_ID,
                       T.SOURCE_LAST_UPDATED = S.SOURCE_LAST_UPDATED,
                       T.RECORD_HASH = S.RECORD_HASH,
                       T.SILVER_LOAD_TIMESTAMP = S.SILVER_LOAD_TIMESTAMP,
                       T.START_DATE_KEY = S.START_DATE_KEY,
                       T.DW_UPDATE_DATE = @START_TIME,
                       T.LAST_PIPELINE_RUN_ID = @PIPELINE_RUN_ID
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (ENCOUNTER_ID,
                    PATIENT_ID,
                    STATUS,
                    CLASS_CODE,
                    CLASS_DISPLAY,
                    TYPE_CODE,
                    TYPE_DISPLAY,
                    SERVICE_TYPE,
                    PRIORITY_CODE,
                    SUBJECT_REFERENCE,
                    PRACTITIONER_REF,
                    PERIOD_START_TS,
                    PERIOD_END_TS,
                    LENGTH_MINUTES,
                    REASON_CODE,
                    REASON_DISPLAY,
                    PRIMARY_DIAGNOSIS_CONDITION_ID,
                    DISCHARGE_DISPOSITION,
                    LOCATION_REF,
                    SERVICE_PROVIDER_REF,
                    DQ_ISSUES,
                    SOURCE_VERSION_ID,
                    SOURCE_LAST_UPDATED,
                    RECORD_HASH,
                    SILVER_LOAD_TIMESTAMP,
                    START_DATE_KEY,
                    DW_INSERT_DATE,
                    DW_UPDATE_DATE,
                    LAST_PIPELINE_RUN_ID)
            VALUES (S.ENCOUNTER_ID,
                    S.PATIENT_ID,
                    S.STATUS,
                    S.CLASS_CODE,
                    S.CLASS_DISPLAY,
                    S.TYPE_CODE,
                    S.TYPE_DISPLAY,
                    S.SERVICE_TYPE,
                    S.PRIORITY_CODE,
                    S.SUBJECT_REFERENCE,
                    S.PRACTITIONER_REF,
                    S.PERIOD_START_TS,
                    S.PERIOD_END_TS,
                    S.LENGTH_MINUTES,
                    S.REASON_CODE,
                    S.REASON_DISPLAY,
                    S.PRIMARY_DIAGNOSIS_CONDITION_ID,
                    S.DISCHARGE_DISPOSITION,
                    S.LOCATION_REF,
                    S.SERVICE_PROVIDER_REF,
                    S.DQ_ISSUES,
                    S.SOURCE_VERSION_ID,
                    S.SOURCE_LAST_UPDATED,
                    S.RECORD_HASH,
                    S.SILVER_LOAD_TIMESTAMP,
                    S.START_DATE_KEY,
                    @START_TIME,
                    @START_TIME,
                    @PIPELINE_RUN_ID);

        INSERT INTO CONTROL.PROC_RUN_LOG (PROC_NAME, PIPELINE_RUN_ID, LAST_REFRESH_USED, START_TIME, END_TIME, STATUS, ROWS_INSERTED, ROWS_UPDATED)
        VALUES (@PROC_NAME, @PIPELINE_RUN_ID, @LAST_REFRESH, @START_TIME, SYSUTCDATETIME(), 'SUCCEEDED', @ROWS_INSERTED, @ROWS_UPDATED);
    END TRY
    BEGIN CATCH
        INSERT INTO CONTROL.PROC_RUN_LOG (PROC_NAME, PIPELINE_RUN_ID, LAST_REFRESH_USED, START_TIME, END_TIME, STATUS, ERROR_MESSAGE)
        VALUES (@PROC_NAME, @PIPELINE_RUN_ID, @LAST_REFRESH, @START_TIME, SYSUTCDATETIME(), 'FAILED', LEFT(ERROR_MESSAGE(), 4000));
        THROW;
    END CATCH
END;
GO
