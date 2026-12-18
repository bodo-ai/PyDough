WITH _s3 AS (
  SELECT
    customer.c_custkey,
    SUM(orders.o_totalprice) AS sum_o_totalprice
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
  _s3.c_custkey AS ck,
  COALESCE(_s3.sum_o_totalprice, 0) AS total
FROM tpch.nation AS nation
CROSS JOIN _s3 AS _s3
WHERE
  nation.n_nationkey <= 1
