WITH _s3 AS (
  SELECT
    o_orderkey,
    SUM(o_totalprice) OVER () AS t
  FROM tpch.orders
  WHERE
    o_custkey <= 2
)
SELECT
  region.r_regionkey AS rk,
  customer.c_custkey AS k,
  _s3.o_orderkey AS oid,
  _s3.t
FROM tpch.region AS region
JOIN tpch.customer AS customer
  ON customer.c_custkey <= 2
CROSS JOIN _s3 AS _s3
WHERE
  region.r_regionkey <= 1
