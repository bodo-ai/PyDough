WITH _s1 AS (
  SELECT
    c_acctbal,
    c_nationkey
  FROM tpch.customer
  ORDER BY
    c_custkey
  LIMIT 5
), _s3 AS (
  SELECT
    nation.n_nationkey AS c_nationkey,
    SUM(_s1.c_acctbal) AS sum_c_acctbal
  FROM tpch.nation AS nation
  LEFT JOIN _s1 AS _s1
    ON _s1.c_nationkey = nation.n_nationkey
  WHERE
    nation.n_nationkey <= 1
  GROUP BY
    1
)
SELECT
  customer.c_custkey AS k,
  _s3.c_nationkey AS nk,
  COALESCE(_s3.sum_c_acctbal, 0) AS top_total
FROM tpch.customer AS customer
CROSS JOIN _s3 AS _s3
WHERE
  customer.c_custkey <= 2
