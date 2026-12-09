/* GOLD star schema - current state (history stays in lh_fhir.SILVER SCD2, exposed via GOLD.VW_PATIENT_HISTORY) */

IF OBJECT_ID('GOLD.DIM_PATIENT') IS NULL
CREATE TABLE GOLD.DIM_PATIENT
(
    PATIENT_ID                      VARCHAR(64) NOT NULL,
    IDENTIFIER_SYSTEM               VARCHAR(200),
    IDENTIFIER_VALUE                VARCHAR(100),
    IS_ACTIVE                       BIT,
    NAME_PREFIX                     VARCHAR(50),
    GIVEN_NAME                      VARCHAR(200),
    FAMILY_NAME                     VARCHAR(200),
    FULL_NAME                       VARCHAR(300),
    GENDER                          VARCHAR(20),
    BIRTH_DATE                      DATE,
    IS_DECEASED                     BIT,
    DECEASED_DATETIME               DATETIME2(6),
    PHONE                           VARCHAR(50),
    EMAIL                           VARCHAR(200),
    ADDRESS_LINE                    VARCHAR(300),
    CITY                            VARCHAR(100),
    STATE                           VARCHAR(50),
    POSTAL_CODE                     VARCHAR(20),
    COUNTRY                         VARCHAR(50),
    MARITAL_STATUS_CODE             VARCHAR(20),
    MARITAL_STATUS                  VARCHAR(100),
    PREFERRED_LANGUAGE              VARCHAR(100),
    GENERAL_PRACTITIONER_REF        VARCHAR(200),
    MANAGING_ORGANIZATION_REF       VARCHAR(200),
    IS_INFERRED                     BIT           NOT NULL,
    DQ_ISSUES                       VARCHAR(200),
    SOURCE_VERSION_ID               VARCHAR(20),
    SOURCE_LAST_UPDATED             DATETIME2(6),
    RECORD_HASH                     VARCHAR(64),
    SILVER_LOAD_TIMESTAMP           DATETIME2(6),
    DW_INSERT_DATE                  DATETIME2(6)  NOT NULL,
    DW_UPDATE_DATE                  DATETIME2(6)  NOT NULL,
    LAST_PIPELINE_RUN_ID            VARCHAR(64)
);

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_DIM_PATIENT')
    ALTER TABLE GOLD.DIM_PATIENT ADD CONSTRAINT PK_DIM_PATIENT PRIMARY KEY NONCLUSTERED (PATIENT_ID) NOT ENFORCED;

GO

IF OBJECT_ID('GOLD.FACT_ENCOUNTER') IS NULL
CREATE TABLE GOLD.FACT_ENCOUNTER
(
    ENCOUNTER_ID                    VARCHAR(64) NOT NULL,
    PATIENT_ID                      VARCHAR(64)   NOT NULL,
    STATUS                          VARCHAR(30),
    CLASS_CODE                      VARCHAR(30),
    CLASS_DISPLAY                   VARCHAR(100),
    TYPE_CODE                       VARCHAR(50),
    TYPE_DISPLAY                    VARCHAR(250),
    SERVICE_TYPE                    VARCHAR(250),
    PRIORITY_CODE                   VARCHAR(30),
    SUBJECT_REFERENCE               VARCHAR(250),
    PRACTITIONER_REF                VARCHAR(200),
    PERIOD_START_TS                 DATETIME2(6),
    PERIOD_END_TS                   DATETIME2(6),
    LENGTH_MINUTES                  INT,
    REASON_CODE                     VARCHAR(50),
    REASON_DISPLAY                  VARCHAR(250),
    PRIMARY_DIAGNOSIS_CONDITION_ID  VARCHAR(64),
    DISCHARGE_DISPOSITION           VARCHAR(150),
    LOCATION_REF                    VARCHAR(200),
    SERVICE_PROVIDER_REF            VARCHAR(200),
    START_DATE_KEY                  INT           NOT NULL,
    DQ_ISSUES                       VARCHAR(200),
    SOURCE_VERSION_ID               VARCHAR(20),
    SOURCE_LAST_UPDATED             DATETIME2(6),
    RECORD_HASH                     VARCHAR(64),
    SILVER_LOAD_TIMESTAMP           DATETIME2(6),
    DW_INSERT_DATE                  DATETIME2(6)  NOT NULL,
    DW_UPDATE_DATE                  DATETIME2(6)  NOT NULL,
    LAST_PIPELINE_RUN_ID            VARCHAR(64)
);

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_FACT_ENCOUNTER')
    ALTER TABLE GOLD.FACT_ENCOUNTER ADD CONSTRAINT PK_FACT_ENCOUNTER PRIMARY KEY NONCLUSTERED (ENCOUNTER_ID) NOT ENFORCED;

GO

IF OBJECT_ID('GOLD.FACT_OBSERVATION') IS NULL
CREATE TABLE GOLD.FACT_OBSERVATION
(
    OBSERVATION_ID                  VARCHAR(64) NOT NULL,
    PATIENT_ID                      VARCHAR(64)   NOT NULL,
    ENCOUNTER_ID                    VARCHAR(64),
    STATUS                          VARCHAR(30),
    CATEGORY_CODE                   VARCHAR(50),
    CATEGORY_DISPLAY                VARCHAR(100),
    CODE_SYSTEM                     VARCHAR(200),
    CODE                            VARCHAR(50),
    CODE_DISPLAY                    VARCHAR(300),
    SUBJECT_REFERENCE               VARCHAR(250),
    EFFECTIVE_TS                    DATETIME2(6),
    ISSUED_TS                       DATETIME2(6),
    VALUE_TYPE                      VARCHAR(30),
    VALUE_NUMERIC                   DECIMAL(18,4),
    VALUE_UNIT                      VARCHAR(50),
    VALUE_TEXT                      VARCHAR(500),
    VALUE_CODE                      VARCHAR(50),
    INTERPRETATION_CODE             VARCHAR(20),
    REF_RANGE_LOW                   DECIMAL(18,4),
    REF_RANGE_HIGH                  DECIMAL(18,4),
    COMPONENT_COUNT                 INT,
    COMPONENT_SUMMARY               VARCHAR(1000),
    EFFECTIVE_DATE_KEY              INT           NOT NULL,
    DQ_ISSUES                       VARCHAR(200),
    SOURCE_VERSION_ID               VARCHAR(20),
    SOURCE_LAST_UPDATED             DATETIME2(6),
    RECORD_HASH                     VARCHAR(64),
    SILVER_LOAD_TIMESTAMP           DATETIME2(6),
    DW_INSERT_DATE                  DATETIME2(6)  NOT NULL,
    DW_UPDATE_DATE                  DATETIME2(6)  NOT NULL,
    LAST_PIPELINE_RUN_ID            VARCHAR(64)
);

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_FACT_OBSERVATION')
    ALTER TABLE GOLD.FACT_OBSERVATION ADD CONSTRAINT PK_FACT_OBSERVATION PRIMARY KEY NONCLUSTERED (OBSERVATION_ID) NOT ENFORCED;

GO

IF OBJECT_ID('GOLD.FACT_CONDITION') IS NULL
CREATE TABLE GOLD.FACT_CONDITION
(
    CONDITION_ID                    VARCHAR(64) NOT NULL,
    PATIENT_ID                      VARCHAR(64)   NOT NULL,
    ENCOUNTER_ID                    VARCHAR(64),
    CLINICAL_STATUS                 VARCHAR(30),
    VERIFICATION_STATUS             VARCHAR(30),
    IS_ACTIVE                       BIT,
    CATEGORY_CODE                   VARCHAR(50),
    CATEGORY_DISPLAY                VARCHAR(100),
    SEVERITY_CODE                   VARCHAR(50),
    SEVERITY_DISPLAY                VARCHAR(100),
    CODE_SYSTEM                     VARCHAR(200),
    CODE                            VARCHAR(50),
    CODE_DISPLAY                    VARCHAR(300),
    SUBJECT_REFERENCE               VARCHAR(250),
    ONSET_TS                        DATETIME2(6),
    ABATEMENT_TS                    DATETIME2(6),
    RECORDED_DATE                   DATE,
    RECORDER_REF                    VARCHAR(200),
    ASSERTER_REF                    VARCHAR(200),
    ONSET_DATE_KEY                  INT           NOT NULL,
    RECORDED_DATE_KEY               INT           NOT NULL,
    DQ_ISSUES                       VARCHAR(200),
    SOURCE_VERSION_ID               VARCHAR(20),
    SOURCE_LAST_UPDATED             DATETIME2(6),
    RECORD_HASH                     VARCHAR(64),
    SILVER_LOAD_TIMESTAMP           DATETIME2(6),
    DW_INSERT_DATE                  DATETIME2(6)  NOT NULL,
    DW_UPDATE_DATE                  DATETIME2(6)  NOT NULL,
    LAST_PIPELINE_RUN_ID            VARCHAR(64)
);

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_FACT_CONDITION')
    ALTER TABLE GOLD.FACT_CONDITION ADD CONSTRAINT PK_FACT_CONDITION PRIMARY KEY NONCLUSTERED (CONDITION_ID) NOT ENFORCED;

GO

-- Unknown member: facts whose subject is not a Patient (Group, Device...) point here
IF NOT EXISTS (SELECT 1 FROM GOLD.DIM_PATIENT WHERE PATIENT_ID = '-1')
INSERT INTO GOLD.DIM_PATIENT (PATIENT_ID, FULL_NAME, GENDER, IS_INFERRED, RECORD_HASH, DW_INSERT_DATE, DW_UPDATE_DATE, LAST_PIPELINE_RUN_ID)
VALUES ('-1', 'Unknown / non-patient subject', 'unknown', 0, 'UNKNOWN_MEMBER', SYSUTCDATETIME(), SYSUTCDATETIME(), 'SEED');
GO

IF OBJECT_ID('GOLD.DIM_DATE') IS NULL
CREATE TABLE GOLD.DIM_DATE
(
    DATE_KEY        INT          NOT NULL,
    FULL_DATE       DATE         NOT NULL,
    YEAR_NUMBER     INT          NOT NULL,
    QUARTER_NUMBER  INT          NOT NULL,
    QUARTER_NAME    VARCHAR(6)   NOT NULL,
    MONTH_NUMBER    INT          NOT NULL,
    MONTH_NAME      VARCHAR(10)  NOT NULL,
    YEAR_MONTH      VARCHAR(7)   NOT NULL,
    DAY_OF_MONTH    INT          NOT NULL,
    DAY_OF_WEEK     INT          NOT NULL,
    DAY_NAME        VARCHAR(10)  NOT NULL,
    WEEK_OF_YEAR    INT          NOT NULL,
    IS_WEEKEND      BIT          NOT NULL
);

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_DIM_DATE')
    ALTER TABLE GOLD.DIM_DATE ADD CONSTRAINT PK_DIM_DATE PRIMARY KEY NONCLUSTERED (DATE_KEY) NOT ENFORCED;
GO
