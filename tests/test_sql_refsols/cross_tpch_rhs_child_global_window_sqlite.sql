WITH _s1 AS (
  SELECT
    o_custkey,
    SUM(o_totalprice) OVER () AS t
  FROM tpch.orders
  WHERE
    o_custkey <= 2
), _s3 AS (
  SELECT
    customer.c_custkey,
    SUM(_s1.t) AS sum_t
  FROM tpch.customer AS customer
  LEFT JOIN _s1 AS _s1
    ON _s1.o_custkey = customer.c_custkey
  WHERE
    customer.c_custkey <= 2
  GROUP BY
    1
)
SELECT
  nation.n_nationkey AS nk,
  _s3.c_custkey AS ck,
  COALESCE(_s3.sum_t, 0) AS total
FROM tpch.nation AS nation
CROSS JOIN _s3 AS _s3
WHERE
  nation.n_nationkey <= 1
