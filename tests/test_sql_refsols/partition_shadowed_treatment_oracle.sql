WITH "_t2" AS (
  SELECT
    DOC_ID
  FROM MAIN.TREATMENTS
), "_s0" AS (
  SELECT
    DOC_ID,
    COUNT(*) AS N_ROWS
  FROM "_t2"
  GROUP BY
    DOC_ID
), "_s1" AS (
  SELECT
    DOC_ID,
    FIRST_NAME,
    LAST_NAME
  FROM MAIN.DOCTORS
), "_s4" AS (
  SELECT
    NVL("_s1".FIRST_NAME, '') || '-' || NVL("_s1".LAST_NAME, '') AS TREATMENT_ID,
    SUM("_s0".N_ROWS) AS SUM_N_ROWS
  FROM "_s0" "_s0"
  JOIN "_s1" "_s1"
    ON "_s0".DOC_ID = "_s1".DOC_ID
  GROUP BY
    NVL("_s1".FIRST_NAME, '') || '-' || NVL("_s1".LAST_NAME, '')
), "_s5" AS (
  SELECT
    NVL("_s3".FIRST_NAME, '') || '-' || NVL("_s3".LAST_NAME, '') AS TREATMENT_ID,
    COUNT(DISTINCT "_s2".DOC_ID) AS NDISTINCT_DOC_ID
  FROM "_t2" "_s2"
  JOIN "_s1" "_s3"
    ON "_s2".DOC_ID = "_s3".DOC_ID
  GROUP BY
    NVL("_s3".FIRST_NAME, '') || '-' || NVL("_s3".LAST_NAME, '')
)
SELECT
  "_s4".TREATMENT_ID AS treatment_id,
  "_s4".SUM_N_ROWS AS n,
  "_s5".NDISTINCT_DOC_ID AS d
FROM "_s4" "_s4"
JOIN "_s5" "_s5"
  ON "_s4".TREATMENT_ID = "_s5".TREATMENT_ID
ORDER BY
  1 NULLS FIRST
FETCH FIRST 3 ROWS ONLY
