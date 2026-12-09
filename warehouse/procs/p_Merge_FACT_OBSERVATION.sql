/* =====================================================================================
   GOLD.p_Merge_FACT_OBSERVATION
   SILVER (current rows, via STG.VW_SILVER_OBSERVATION) -> GOLD.FACT_OBSERVATION
   Incremental: only SILVER rows loaded after this proc's last successful run (CONTROL.PROC_RUN_LOG).
   MERGE on OBSERVATION_ID: insert new, update when RECORD_HASH changed, skip unchanged.
   ===================================================================================== */
CREATE OR ALTER PROCEDURE GOLD.p_Merge_FACT_OBSERVATION
    @PIPELINE_RUN_ID VARCHAR(64) = 'MANUAL',
    @FULL_REFRESH    BIT = 0
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @PROC_NAME     VARCHAR(128) = 'GOLD.p_Merge_FACT_OBSERVATION';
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
        FROM STG.VW_SILVER_OBSERVATION AS S
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
          AND S.PATIENT_ID IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM GOLD.DIM_PATIENT AS D WHERE D.PATIENT_ID = S.PATIENT_ID);

        SELECT @ROWS_INSERTED = ISNULL(SUM(CASE WHEN T.OBSERVATION_ID IS NULL THEN 1 ELSE 0 END), 0),
               @ROWS_UPDATED  = ISNULL(SUM(CASE WHEN T.OBSERVATION_ID IS NOT NULL AND T.RECORD_HASH <> S.RECORD_HASH THEN 1 ELSE 0 END), 0)
        FROM STG.VW_SILVER_OBSERVATION AS S
        LEFT JOIN GOLD.FACT_OBSERVATION AS T ON T.OBSERVATION_ID = S.OBSERVATION_ID
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH;

        MERGE GOLD.FACT_OBSERVATION AS T
        USING
        (
            SELECT S.OBSERVATION_ID,
                   ISNULL(S.PATIENT_ID, '-1') AS PATIENT_ID,
                   S.ENCOUNTER_ID,
                   S.STATUS,
                   S.CATEGORY_CODE,
                   S.CATEGORY_DISPLAY,
                   S.CODE_SYSTEM,
                   S.CODE,
                   S.CODE_DISPLAY,
                   S.SUBJECT_REFERENCE,
                   S.EFFECTIVE_TS,
                   S.ISSUED_TS,
                   S.VALUE_TYPE,
                   S.VALUE_NUMERIC,
                   S.VALUE_UNIT,
                   S.VALUE_TEXT,
                   S.VALUE_CODE,
                   S.INTERPRETATION_CODE,
                   S.REF_RANGE_LOW,
                   S.REF_RANGE_HIGH,
                   S.COMPONENT_COUNT,
                   S.COMPONENT_SUMMARY,
                   S.DQ_ISSUES,
                   S.SOURCE_VERSION_ID,
                   S.SOURCE_LAST_UPDATED,
                   S.RECORD_HASH,
                   S.SILVER_LOAD_TIMESTAMP,
                   ISNULL(YEAR(S.EFFECTIVE_TS) * 10000 + MONTH(S.EFFECTIVE_TS) * 100 + DAY(S.EFFECTIVE_TS), 19000101) AS EFFECTIVE_DATE_KEY
            FROM STG.VW_SILVER_OBSERVATION AS S
            WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
        ) AS S
        ON T.OBSERVATION_ID = S.OBSERVATION_ID
        WHEN MATCHED AND T.RECORD_HASH <> S.RECORD_HASH THEN
            UPDATE SET T.PATIENT_ID = S.PATIENT_ID,
                       T.ENCOUNTER_ID = S.ENCOUNTER_ID,
                       T.STATUS = S.STATUS,
                       T.CATEGORY_CODE = S.CATEGORY_CODE,
                       T.CATEGORY_DISPLAY = S.CATEGORY_DISPLAY,
                       T.CODE_SYSTEM = S.CODE_SYSTEM,
                       T.CODE = S.CODE,
                       T.CODE_DISPLAY = S.CODE_DISPLAY,
                       T.SUBJECT_REFERENCE = S.SUBJECT_REFERENCE,
                       T.EFFECTIVE_TS = S.EFFECTIVE_TS,
                       T.ISSUED_TS = S.ISSUED_TS,
                       T.VALUE_TYPE = S.VALUE_TYPE,
                       T.VALUE_NUMERIC = S.VALUE_NUMERIC,
                       T.VALUE_UNIT = S.VALUE_UNIT,
                       T.VALUE_TEXT = S.VALUE_TEXT,
                       T.VALUE_CODE = S.VALUE_CODE,
                       T.INTERPRETATION_CODE = S.INTERPRETATION_CODE,
                       T.REF_RANGE_LOW = S.REF_RANGE_LOW,
                       T.REF_RANGE_HIGH = S.REF_RANGE_HIGH,
                       T.COMPONENT_COUNT = S.COMPONENT_COUNT,
                       T.COMPONENT_SUMMARY = S.COMPONENT_SUMMARY,
                       T.DQ_ISSUES = S.DQ_ISSUES,
                       T.SOURCE_VERSION_ID = S.SOURCE_VERSION_ID,
                       T.SOURCE_LAST_UPDATED = S.SOURCE_LAST_UPDATED,
                       T.RECORD_HASH = S.RECORD_HASH,
                       T.SILVER_LOAD_TIMESTAMP = S.SILVER_LOAD_TIMESTAMP,
                       T.EFFECTIVE_DATE_KEY = S.EFFECTIVE_DATE_KEY,
                       T.DW_UPDATE_DATE = @START_TIME,
                       T.LAST_PIPELINE_RUN_ID = @PIPELINE_RUN_ID
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (OBSERVATION_ID,
                    PATIENT_ID,
                    ENCOUNTER_ID,
                    STATUS,
                    CATEGORY_CODE,
                    CATEGORY_DISPLAY,
                    CODE_SYSTEM,
                    CODE,
                    CODE_DISPLAY,
                    SUBJECT_REFERENCE,
                    EFFECTIVE_TS,
                    ISSUED_TS,
                    VALUE_TYPE,
                    VALUE_NUMERIC,
                    VALUE_UNIT,
                    VALUE_TEXT,
                    VALUE_CODE,
                    INTERPRETATION_CODE,
                    REF_RANGE_LOW,
                    REF_RANGE_HIGH,
                    COMPONENT_COUNT,
                    COMPONENT_SUMMARY,
                    DQ_ISSUES,
                    SOURCE_VERSION_ID,
                    SOURCE_LAST_UPDATED,
                    RECORD_HASH,
                    SILVER_LOAD_TIMESTAMP,
                    EFFECTIVE_DATE_KEY,
                    DW_INSERT_DATE,
                    DW_UPDATE_DATE,
                    LAST_PIPELINE_RUN_ID)
            VALUES (S.OBSERVATION_ID,
                    S.PATIENT_ID,
                    S.ENCOUNTER_ID,
                    S.STATUS,
                    S.CATEGORY_CODE,
                    S.CATEGORY_DISPLAY,
                    S.CODE_SYSTEM,
                    S.CODE,
                    S.CODE_DISPLAY,
                    S.SUBJECT_REFERENCE,
                    S.EFFECTIVE_TS,
                    S.ISSUED_TS,
                    S.VALUE_TYPE,
                    S.VALUE_NUMERIC,
                    S.VALUE_UNIT,
                    S.VALUE_TEXT,
                    S.VALUE_CODE,
                    S.INTERPRETATION_CODE,
                    S.REF_RANGE_LOW,
                    S.REF_RANGE_HIGH,
                    S.COMPONENT_COUNT,
                    S.COMPONENT_SUMMARY,
                    S.DQ_ISSUES,
                    S.SOURCE_VERSION_ID,
                    S.SOURCE_LAST_UPDATED,
                    S.RECORD_HASH,
                    S.SILVER_LOAD_TIMESTAMP,
                    S.EFFECTIVE_DATE_KEY,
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
