/* =====================================================================================
   GOLD.p_Merge_DIM_PATIENT
   SILVER (current rows, via STG.VW_SILVER_PATIENT) -> GOLD.DIM_PATIENT
   Incremental: only SILVER rows loaded after this proc's last successful run (CONTROL.PROC_RUN_LOG).
   MERGE on PATIENT_ID: insert new, update when RECORD_HASH changed, skip unchanged.
   ===================================================================================== */
CREATE OR ALTER PROCEDURE GOLD.p_Merge_DIM_PATIENT
    @PIPELINE_RUN_ID VARCHAR(64) = 'MANUAL',
    @FULL_REFRESH    BIT = 0
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @PROC_NAME     VARCHAR(128) = 'GOLD.p_Merge_DIM_PATIENT';
    DECLARE @START_TIME    DATETIME2(6) = SYSUTCDATETIME();
    DECLARE @LAST_REFRESH  DATETIME2(6) = '1900-01-01';
    DECLARE @ROWS_INSERTED INT = 0;
    DECLARE @ROWS_UPDATED  INT = 0;

    IF @FULL_REFRESH = 0
        SELECT @LAST_REFRESH = ISNULL(MAX(START_TIME), '1900-01-01')
        FROM CONTROL.PROC_RUN_LOG
        WHERE PROC_NAME = @PROC_NAME AND STATUS = 'SUCCEEDED';

    BEGIN TRY

        SELECT @ROWS_INSERTED = ISNULL(SUM(CASE WHEN T.PATIENT_ID IS NULL THEN 1 ELSE 0 END), 0),
               @ROWS_UPDATED  = ISNULL(SUM(CASE WHEN T.PATIENT_ID IS NOT NULL AND T.RECORD_HASH <> S.RECORD_HASH THEN 1 ELSE 0 END), 0)
        FROM STG.VW_SILVER_PATIENT AS S
        LEFT JOIN GOLD.DIM_PATIENT AS T ON T.PATIENT_ID = S.PATIENT_ID
        WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH;

        MERGE GOLD.DIM_PATIENT AS T
        USING
        (
            SELECT S.PATIENT_ID,
                   S.IDENTIFIER_SYSTEM,
                   S.IDENTIFIER_VALUE,
                   S.IS_ACTIVE,
                   S.NAME_PREFIX,
                   S.GIVEN_NAME,
                   S.FAMILY_NAME,
                   S.FULL_NAME,
                   S.GENDER,
                   S.BIRTH_DATE,
                   S.IS_DECEASED,
                   S.DECEASED_DATETIME,
                   S.PHONE,
                   S.EMAIL,
                   S.ADDRESS_LINE,
                   S.CITY,
                   S.STATE,
                   S.POSTAL_CODE,
                   S.COUNTRY,
                   S.MARITAL_STATUS_CODE,
                   S.MARITAL_STATUS,
                   S.PREFERRED_LANGUAGE,
                   S.GENERAL_PRACTITIONER_REF,
                   S.MANAGING_ORGANIZATION_REF,
                   S.DQ_ISSUES,
                   S.SOURCE_VERSION_ID,
                   S.SOURCE_LAST_UPDATED,
                   S.RECORD_HASH,
                   S.SILVER_LOAD_TIMESTAMP
            FROM STG.VW_SILVER_PATIENT AS S
            WHERE S.SILVER_LOAD_TIMESTAMP > @LAST_REFRESH
        ) AS S
        ON T.PATIENT_ID = S.PATIENT_ID
        WHEN MATCHED AND T.RECORD_HASH <> S.RECORD_HASH THEN
            UPDATE SET T.IDENTIFIER_SYSTEM = S.IDENTIFIER_SYSTEM,
                       T.IDENTIFIER_VALUE = S.IDENTIFIER_VALUE,
                       T.IS_ACTIVE = S.IS_ACTIVE,
                       T.NAME_PREFIX = S.NAME_PREFIX,
                       T.GIVEN_NAME = S.GIVEN_NAME,
                       T.FAMILY_NAME = S.FAMILY_NAME,
                       T.FULL_NAME = S.FULL_NAME,
                       T.GENDER = S.GENDER,
                       T.BIRTH_DATE = S.BIRTH_DATE,
                       T.IS_DECEASED = S.IS_DECEASED,
                       T.DECEASED_DATETIME = S.DECEASED_DATETIME,
                       T.PHONE = S.PHONE,
                       T.EMAIL = S.EMAIL,
                       T.ADDRESS_LINE = S.ADDRESS_LINE,
                       T.CITY = S.CITY,
                       T.STATE = S.STATE,
                       T.POSTAL_CODE = S.POSTAL_CODE,
                       T.COUNTRY = S.COUNTRY,
                       T.MARITAL_STATUS_CODE = S.MARITAL_STATUS_CODE,
                       T.MARITAL_STATUS = S.MARITAL_STATUS,
                       T.PREFERRED_LANGUAGE = S.PREFERRED_LANGUAGE,
                       T.GENERAL_PRACTITIONER_REF = S.GENERAL_PRACTITIONER_REF,
                       T.MANAGING_ORGANIZATION_REF = S.MANAGING_ORGANIZATION_REF,
                       T.DQ_ISSUES = S.DQ_ISSUES,
                       T.SOURCE_VERSION_ID = S.SOURCE_VERSION_ID,
                       T.SOURCE_LAST_UPDATED = S.SOURCE_LAST_UPDATED,
                       T.RECORD_HASH = S.RECORD_HASH,
                       T.SILVER_LOAD_TIMESTAMP = S.SILVER_LOAD_TIMESTAMP,
                       T.IS_INFERRED = 0,
                       T.DW_UPDATE_DATE = @START_TIME,
                       T.LAST_PIPELINE_RUN_ID = @PIPELINE_RUN_ID
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (PATIENT_ID,
                    IDENTIFIER_SYSTEM,
                    IDENTIFIER_VALUE,
                    IS_ACTIVE,
                    NAME_PREFIX,
                    GIVEN_NAME,
                    FAMILY_NAME,
                    FULL_NAME,
                    GENDER,
                    BIRTH_DATE,
                    IS_DECEASED,
                    DECEASED_DATETIME,
                    PHONE,
                    EMAIL,
                    ADDRESS_LINE,
                    CITY,
                    STATE,
                    POSTAL_CODE,
                    COUNTRY,
                    MARITAL_STATUS_CODE,
                    MARITAL_STATUS,
                    PREFERRED_LANGUAGE,
                    GENERAL_PRACTITIONER_REF,
                    MANAGING_ORGANIZATION_REF,
                    DQ_ISSUES,
                    SOURCE_VERSION_ID,
                    SOURCE_LAST_UPDATED,
                    RECORD_HASH,
                    SILVER_LOAD_TIMESTAMP,
                    IS_INFERRED,
                    DW_INSERT_DATE,
                    DW_UPDATE_DATE,
                    LAST_PIPELINE_RUN_ID)
            VALUES (S.PATIENT_ID,
                    S.IDENTIFIER_SYSTEM,
                    S.IDENTIFIER_VALUE,
                    S.IS_ACTIVE,
                    S.NAME_PREFIX,
                    S.GIVEN_NAME,
                    S.FAMILY_NAME,
                    S.FULL_NAME,
                    S.GENDER,
                    S.BIRTH_DATE,
                    S.IS_DECEASED,
                    S.DECEASED_DATETIME,
                    S.PHONE,
                    S.EMAIL,
                    S.ADDRESS_LINE,
                    S.CITY,
                    S.STATE,
                    S.POSTAL_CODE,
                    S.COUNTRY,
                    S.MARITAL_STATUS_CODE,
                    S.MARITAL_STATUS,
                    S.PREFERRED_LANGUAGE,
                    S.GENERAL_PRACTITIONER_REF,
                    S.MANAGING_ORGANIZATION_REF,
                    S.DQ_ISSUES,
                    S.SOURCE_VERSION_ID,
                    S.SOURCE_LAST_UPDATED,
                    S.RECORD_HASH,
                    S.SILVER_LOAD_TIMESTAMP,
                    0,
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
