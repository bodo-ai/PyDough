WITH _s3 AS (
  SELECT
    c_nationkey,
    SUM(c_acctbal) AS sum_c_acctbal
  FROM tpch.CUSTOMER
  GROUP BY
    1
)
SELECT
  ANY_VALUE(NATION.n_nationkey) AS k,
  ROUND(COALESCE(SUM(_s3.sum_c_acctbal), 0), 2) AS total
FROM tpch.NATION AS NATION
JOIN tpch.REGION AS REGION
  ON REGION.r_regionkey = 0
JOIN tpch.NATION AS NATION_2
  ON NATION_2.n_regionkey = REGION.r_regionkey
JOIN _s3 AS _s3
  ON NATION_2.n_nationkey = _s3.c_nationkey
WHERE
  NATION.n_nationkey <= 1
GROUP BY
  NATION_2.n_regionkey
ORDER BY
  1
