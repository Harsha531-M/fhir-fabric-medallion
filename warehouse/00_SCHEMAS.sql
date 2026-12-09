/* =====================================================================================
   wh_fhir_edw  -  Fabric Warehouse objects for the GOLD layer
   Run order: 00_SCHEMAS -> 01_CONTROL -> 02_STG_VIEWS -> 03_GOLD_TABLES -> procs/* -> 04_GOLD_VIEWS
   ===================================================================================== */
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'CONTROL') EXEC('CREATE SCHEMA CONTROL');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'STG')     EXEC('CREATE SCHEMA STG');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'GOLD')    EXEC('CREATE SCHEMA GOLD');
