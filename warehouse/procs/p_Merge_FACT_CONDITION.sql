/* =====================================================================================
   GOLD.p_Merge_FACT_CONDITION
   SILVER (current rows, via STG.VW_SILVER_CONDITION) -> GOLD.FACT_CONDITION
   Incremental: only SILVER rows loaded after this proc's last successful run (CONTROL.PROC_RUN_LOG).
   MERGE on CONDITION_ID: insert new, update when RECORD_HASH changed, skip unchanged.
   ===================================================================================== */
CREATE OR ALTER PROCEDURE GOLD.p_Merge_FACT_CONDITION
    @PIPELINE_RUN_ID VARCHAR(64) = 'MANUAL',
    @FULL_REFRESH    BIT = 0
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @PROC_NAME     VARCHAR(128) = 'GOLD.p_Merge_FACT_CONDITION';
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
        FROM STG.VW_SILVER_CONDITION AS S
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
          AND S.PATIENT_ID IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM GOLD.DIM_PATIENT AS D WHERE D.PATIENT_ID = S.PATIENT_ID);

        SELECT @ROWS_INSERTED = ISNULL(SUM(CASE WHEN T.CONDITION_ID IS NULL THEN 1 ELSE 0 END), 0),
               @ROWS_UPDATED  = ISNULL(SUM(CASE WHEN T.CONDITION_ID IS NOT NULL AND T.RECORD_HASH <> S.RECORD_HASH THEN 1 ELSE 0 END), 0)
        FROM STG.VW_SILVER_CONDITION AS S
        LEFT JOIN GOLD.FACT_CONDITION AS T ON T.CONDITION_ID = S.CONDITION_ID
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH;

        MERGE GOLD.FACT_CONDITION AS T
        USING
        (
            SELECT S.CONDITION_ID,
                   ISNULL(S.PATIENT_ID, '-1') AS PATIENT_ID,
                   S.ENCOUNTER_ID,
                   S.CLINICAL_STATUS,
                   S.VERIFICATION_STATUS,
                   S.IS_ACTIVE,
                   S.CATEGORY_CODE,
                   S.CATEGORY_DISPLAY,
                   S.SEVERITY_CODE,
                   S.SEVERITY_DISPLAY,
                   S.CODE_SYSTEM,
                   S.CODE,
                   S.CODE_DISPLAY,
                   S.SUBJECT_REFERENCE,
                   S.ONSET_TS,
                   S.ABATEMENT_TS,
                   S.RECORDED_DATE,
                   S.RECORDER_REF,
                   S.ASSERTER_REF,
                   S.DQ_ISSUES,
                   S.SOURCE_VERSION_ID,
                   S.SOURCE_LAST_UPDATED,
                   S.RECORD_HASH,
                   S.SILVER_LOAD_TIMESTAMP,
                   ISNULL(YEAR(S.ONSET_TS) * 10000 + MONTH(S.ONSET_TS) * 100 + DAY(S.ONSET_TS), 19000101) AS ONSET_DATE_KEY,
                   ISNULL(YEAR(S.RECORDED_DATE) * 10000 + MONTH(S.RECORDED_DATE) * 100 + DAY(S.RECORDED_DATE), 19000101) AS RECORDED_DATE_KEY
            FROM STG.VW_SILVER_CONDITION AS S
            WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
        ) AS S
        ON T.CONDITION_ID = S.CONDITION_ID
        WHEN MATCHED AND T.RECORD_HASH <> S.RECORD_HASH THEN
            UPDATE SET T.PATIENT_ID = S.PATIENT_ID,
                       T.ENCOUNTER_ID = S.ENCOUNTER_ID,
                       T.CLINICAL_STATUS = S.CLINICAL_STATUS,
                       T.VERIFICATION_STATUS = S.VERIFICATION_STATUS,
                       T.IS_ACTIVE = S.IS_ACTIVE,
                       T.CATEGORY_CODE = S.CATEGORY_CODE,
                       T.CATEGORY_DISPLAY = S.CATEGORY_DISPLAY,
                       T.SEVERITY_CODE = S.SEVERITY_CODE,
                       T.SEVERITY_DISPLAY = S.SEVERITY_DISPLAY,
                       T.CODE_SYSTEM = S.CODE_SYSTEM,
                       T.CODE = S.CODE,
                       T.CODE_DISPLAY = S.CODE_DISPLAY,
                       T.SUBJECT_REFERENCE = S.SUBJECT_REFERENCE,
                       T.ONSET_TS = S.ONSET_TS,
                       T.ABATEMENT_TS = S.ABATEMENT_TS,
                       T.RECORDED_DATE = S.RECORDED_DATE,
                       T.RECORDER_REF = S.RECORDER_REF,
                       T.ASSERTER_REF = S.ASSERTER_REF,
                       T.DQ_ISSUES = S.DQ_ISSUES,
                       T.SOURCE_VERSION_ID = S.SOURCE_VERSION_ID,
                       T.SOURCE_LAST_UPDATED = S.SOURCE_LAST_UPDATED,
                       T.RECORD_HASH = S.RECORD_HASH,
                       T.SILVER_LOAD_TIMESTAMP = S.SILVER_LOAD_TIMESTAMP,
                       T.ONSET_DATE_KEY = S.ONSET_DATE_KEY,
                       T.RECORDED_DATE_KEY = S.RECORDED_DATE_KEY,
                       T.DW_UPDATE_DATE = @START_TIME,
                       T.LAST_PIPELINE_RUN_ID = @PIPELINE_RUN_ID
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (CONDITION_ID,
                    PATIENT_ID,
                    ENCOUNTER_ID,
                    CLINICAL_STATUS,
                    VERIFICATION_STATUS,
                    IS_ACTIVE,
                    CATEGORY_CODE,
                    CATEGORY_DISPLAY,
                    SEVERITY_CODE,
                    SEVERITY_DISPLAY,
                    CODE_SYSTEM,
                    CODE,
                    CODE_DISPLAY,
                    SUBJECT_REFERENCE,
                    ONSET_TS,
                    ABATEMENT_TS,
                    RECORDED_DATE,
                    RECORDER_REF,
                    ASSERTER_REF,
                    DQ_ISSUES,
                    SOURCE_VERSION_ID,
                    SOURCE_LAST_UPDATED,
                    RECORD_HASH,
                    SILVER_LOAD_TIMESTAMP,
                    ONSET_DATE_KEY,
                    RECORDED_DATE_KEY,
                    DW_INSERT_DATE,
                    DW_UPDATE_DATE,
                    LAST_PIPELINE_RUN_ID)
            VALUES (S.CONDITION_ID,
                    S.PATIENT_ID,
                    S.ENCOUNTER_ID,
                    S.CLINICAL_STATUS,
                    S.VERIFICATION_STATUS,
                    S.IS_ACTIVE,
                    S.CATEGORY_CODE,
                    S.CATEGORY_DISPLAY,
                    S.SEVERITY_CODE,
                    S.SEVERITY_DISPLAY,
                    S.CODE_SYSTEM,
                    S.CODE,
                    S.CODE_DISPLAY,
                    S.SUBJECT_REFERENCE,
                    S.ONSET_TS,
                    S.ABATEMENT_TS,
                    S.RECORDED_DATE,
                    S.RECORDER_REF,
                    S.ASSERTER_REF,
                    S.DQ_ISSUES,
                    S.SOURCE_VERSION_ID,
                    S.SOURCE_LAST_UPDATED,
                    S.RECORD_HASH,
                    S.SILVER_LOAD_TIMESTAMP,
                    S.ONSET_DATE_KEY,
                    S.RECORDED_DATE_KEY,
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
