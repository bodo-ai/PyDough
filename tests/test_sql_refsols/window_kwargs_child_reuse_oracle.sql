WITH "_t3" AS (
  SELECT
    O_CUSTKEY,
    O_ORDERKEY
  FROM TPCH.ORDERS
  WHERE
    O_CUSTKEY <= 2
), "_t1" AS (
  SELECT
    LAG(O_ORDERKEY, 1) OVER (ORDER BY O_ORDERKEY) AS V
  FROM "_t3"
), "_s0" AS (
  SELECT
    SUM(V) AS SUM_V
  FROM "_t1"
), "_t4" AS (
  SELECT
    LAG(O_ORDERKEY, 2) OVER (ORDER BY O_ORDERKEY) AS V
  FROM "_t3"
), "_s1" AS (
  SELECT
    SUM(V) AS SUM_V
  FROM "_t4"
), "_t7" AS (
  SELECT
    LAG(O_ORDERKEY, 1, 100) OVER (ORDER BY O_ORDERKEY) AS V
  FROM "_t3"
), "_s3" AS (
  SELECT
    SUM(V) AS SUM_V
  FROM "_t7"
), "_t10" AS (
  SELECT
    NTILE(2) OVER (ORDER BY O_ORDERKEY) AS V
  FROM "_t3"
), "_s5" AS (
  SELECT
    MAX(V) AS MAX_V
  FROM "_t10"
), "_t13" AS (
  SELECT
    NTILE(3) OVER (ORDER BY O_ORDERKEY) AS V
  FROM "_t3"
), "_s7" AS (
  SELECT
    MAX(V) AS MAX_V
  FROM "_t13"
), "_t16" AS (
  SELECT
    SUM(O_ORDERKEY) OVER (ORDER BY O_ORDERKEY ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS V
  FROM "_t3"
), "_s9" AS (
  SELECT
    SUM(V) AS SUM_V
  FROM "_t16"
), "_t19" AS (
  SELECT
    SUM(O_ORDERKEY) OVER (ORDER BY O_ORDERKEY ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS V
  FROM "_t3"
), "_s11" AS (
  SELECT
    SUM(V) AS SUM_V
  FROM "_t19"
)
SELECT
  COALESCE("_s0".SUM_V, 0) AS total_prev1,
  COALESCE("_s1".SUM_V, 0) AS total_prev2,
  COALESCE("_s3".SUM_V, 0) AS total_default100,
  COALESCE("_s3".SUM_V, 0) AS total_default100_reordered,
  "_s5".MAX_V AS max_pct2,
  "_s7".MAX_V AS max_pct3,
  COALESCE("_s9".SUM_V, 0) AS total_relsum_prev,
  COALESCE("_s11".SUM_V, 0) AS total_relsum_cum
FROM "_s0" "_s0"
CROSS JOIN "_s1" "_s1"
CROSS JOIN "_s3" "_s3"
CROSS JOIN "_s5" "_s5"
CROSS JOIN "_s7" "_s7"
CROSS JOIN "_s9" "_s9"
CROSS JOIN "_s11" "_s11"
