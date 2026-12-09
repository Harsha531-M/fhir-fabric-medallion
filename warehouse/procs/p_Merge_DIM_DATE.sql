/* =====================================================================================
   GOLD.p_Merge_DIM_DATE  -  one-off / idempotent calendar load (2000-01-01 .. ~2040)
   plus the 19000101 'Unknown' member used when a fact date is missing.
   Numbers are generated with cross-joined VALUES (no recursive CTE needed in Fabric DW).
   ===================================================================================== */
CREATE OR ALTER PROCEDURE GOLD.p_Merge_DIM_DATE
    @START_DATE DATE = '2000-01-01',
    @DAYS       INT  = 14975
AS
BEGIN
    SET NOCOUNT ON;

    WITH D AS (SELECT N FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS V(N)),
    NUMS AS
    (
        SELECT A.N + B.N * 10 + C.N * 100 + E.N * 1000 + F.N * 10000 AS N
        FROM D AS A CROSS JOIN D AS B CROSS JOIN D AS C CROSS JOIN D AS E CROSS JOIN D AS F
    ),
    CAL AS
    (
        SELECT DATEADD(DAY, N, @START_DATE) AS FULL_DATE FROM NUMS WHERE N < @DAYS
        UNION ALL
        SELECT CAST('1900-01-01' AS DATE)
    )
    INSERT INTO GOLD.DIM_DATE
        (DATE_KEY, FULL_DATE, YEAR_NUMBER, QUARTER_NUMBER, QUARTER_NAME, MONTH_NUMBER, MONTH_NAME, YEAR_MONTH,
         DAY_OF_MONTH, DAY_OF_WEEK, DAY_NAME, WEEK_OF_YEAR, IS_WEEKEND)
    SELECT
        YEAR(FULL_DATE) * 10000 + MONTH(FULL_DATE) * 100 + DAY(FULL_DATE),
        FULL_DATE,
        YEAR(FULL_DATE),
        DATEPART(QUARTER, FULL_DATE),
        CONCAT('Q', DATEPART(QUARTER, FULL_DATE)),
        MONTH(FULL_DATE),
        CAST(DATENAME(MONTH, FULL_DATE) AS VARCHAR(10)),
        CAST(CONCAT(YEAR(FULL_DATE), '-', RIGHT(CONCAT('0', MONTH(FULL_DATE)), 2)) AS VARCHAR(7)),
        DAY(FULL_DATE),
        DATEPART(WEEKDAY, FULL_DATE),
        CAST(DATENAME(WEEKDAY, FULL_DATE) AS VARCHAR(10)),
        DATEPART(ISO_WEEK, FULL_DATE),
        CASE WHEN DATENAME(WEEKDAY, FULL_DATE) IN ('Saturday', 'Sunday') THEN 1 ELSE 0 END
    FROM CAL
    WHERE NOT EXISTS (SELECT 1 FROM GOLD.DIM_DATE AS X WHERE X.FULL_DATE = CAL.FULL_DATE);
END;
GO

EXEC GOLD.p_Merge_DIM_DATE;
GO
