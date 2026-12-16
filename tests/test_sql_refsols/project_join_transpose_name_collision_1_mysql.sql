WITH _s2 AS (
  SELECT
    c_nationkey,
    COUNT(c_acctbal) AS count_c_acctbal,
    SUM(c_acctbal) AS sum_c_acctbal
  FROM tpch.CUSTOMER
  GROUP BY
    1
)
SELECT
  CONCAT_WS(' - ', NATION.n_name, REGION.r_name) COLLATE utf8mb4_bin AS n_nationkey,
  REGION.r_name AS region_name,
  ROUND(SUM(_s2.sum_c_acctbal) / SUM(_s2.count_c_acctbal), 2) AS avg_balance
FROM _s2 AS _s2
JOIN tpch.NATION AS NATION
  ON NATION.n_nationkey = _s2.c_nationkey
JOIN tpch.REGION AS REGION
  ON NATION.n_regionkey = REGION.r_regionkey
GROUP BY
  1,
  2
ORDER BY
  1
LIMIT 5
