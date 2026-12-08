WITH _t3 AS (
  SELECT
    o_custkey,
    o_orderkey
  FROM tpch.ORDERS
  WHERE
    o_custkey <= 2
), _t1 AS (
  SELECT
    LAG(o_orderkey, 1) OVER (ORDER BY CASE WHEN o_orderkey IS NULL THEN 1 ELSE 0 END, o_orderkey) AS v
  FROM _t3
), _s0 AS (
  SELECT
    SUM(v) AS sum_v
  FROM _t1
), _t4 AS (
  SELECT
    LAG(o_orderkey, 2) OVER (ORDER BY CASE WHEN o_orderkey IS NULL THEN 1 ELSE 0 END, o_orderkey) AS v
  FROM _t3
), _s1 AS (
  SELECT
    SUM(v) AS sum_v
  FROM _t4
), _t7 AS (
  SELECT
    LAG(o_orderkey, 1, 100) OVER (ORDER BY CASE WHEN o_orderkey IS NULL THEN 1 ELSE 0 END, o_orderkey) AS v
  FROM _t3
), _s3 AS (
  SELECT
    SUM(v) AS sum_v
  FROM _t7
), _t10 AS (
  SELECT
    NTILE(2) OVER (ORDER BY CASE WHEN o_orderkey IS NULL THEN 1 ELSE 0 END, o_orderkey) AS v
  FROM _t3
), _s5 AS (
  SELECT
    MAX(v) AS max_v
  FROM _t10
), _t13 AS (
  SELECT
    NTILE(3) OVER (ORDER BY CASE WHEN o_orderkey IS NULL THEN 1 ELSE 0 END, o_orderkey) AS v
  FROM _t3
), _s7 AS (
  SELECT
    MAX(v) AS max_v
  FROM _t13
), _t16 AS (
  SELECT
    SUM(o_orderkey) OVER (ORDER BY o_orderkey ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS v
  FROM _t3
), _s9 AS (
  SELECT
    SUM(v) AS sum_v
  FROM _t16
), _t19 AS (
  SELECT
    SUM(o_orderkey) OVER (ORDER BY o_orderkey ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v
  FROM _t3
), _s11 AS (
  SELECT
    SUM(v) AS sum_v
  FROM _t19
)
SELECT
  COALESCE(_s0.sum_v, 0) AS total_prev1,
  COALESCE(_s1.sum_v, 0) AS total_prev2,
  COALESCE(_s3.sum_v, 0) AS total_default100,
  COALESCE(_s3.sum_v, 0) AS total_default100_reordered,
  _s5.max_v AS max_pct2,
  _s7.max_v AS max_pct3,
  COALESCE(_s9.sum_v, 0) AS total_relsum_prev,
  COALESCE(_s11.sum_v, 0) AS total_relsum_cum
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
CROSS JOIN _s3 AS _s3
CROSS JOIN _s5 AS _s5
CROSS JOIN _s7 AS _s7
CROSS JOIN _s9 AS _s9
CROSS JOIN _s11 AS _s11
