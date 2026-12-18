WITH _s3 AS (
  SELECT
    customer.c_custkey,
    orders.o_orderkey,
    SUM(orders.o_totalprice) OVER (PARTITION BY customer.c_custkey) AS t
  FROM tpch.customer AS customer
  JOIN tpch.orders AS orders
    ON orders.o_custkey <= 2
  WHERE
    customer.c_custkey <= 2
)
SELECT
  region.r_regionkey AS rk,
  _s3.c_custkey AS k,
  _s3.o_orderkey AS oid,
  _s3.t
FROM tpch.region AS region
CROSS JOIN _s3 AS _s3
WHERE
  region.r_regionkey <= 1
