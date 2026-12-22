WITH _s3 AS (
  SELECT
    customer.c_custkey AS o_custkey,
    COUNT(orders.o_custkey) AS count_o_custkey
  FROM tpch.customer AS customer
  LEFT JOIN tpch.orders AS orders
    ON customer.c_custkey = orders.o_custkey
  WHERE
    customer.c_custkey <= 2
  GROUP BY
    1
)
SELECT
  nation.n_nationkey AS nk,
  _s3.o_custkey AS ck,
  COALESCE(_s3.count_o_custkey, 0) AS n
FROM tpch.nation AS nation
CROSS JOIN _s3 AS _s3
WHERE
  nation.n_nationkey <= 1
