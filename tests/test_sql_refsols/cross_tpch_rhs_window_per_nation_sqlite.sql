WITH _s3 AS (
  SELECT
    orders.o_orderkey,
    SUM(orders.o_totalprice) OVER (PARTITION BY customer.c_nationkey) AS s
  FROM tpch.customer AS customer
  JOIN tpch.orders AS orders
    ON customer.c_custkey = orders.o_custkey AND orders.o_custkey <= 14
)
SELECT
  customer.c_custkey AS k,
  _s3.o_orderkey AS oid,
  _s3.s
FROM tpch.customer AS customer
CROSS JOIN _s3 AS _s3
WHERE
  customer.c_custkey <= 2
