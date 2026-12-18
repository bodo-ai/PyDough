WITH _s1 AS (
  SELECT
    o_custkey,
    o_orderkey,
    SUM(o_totalprice) OVER () AS total
  FROM tpch.orders
  WHERE
    o_custkey <= 2
)
SELECT
  customer.c_custkey AS k,
  _s1.o_orderkey AS oid,
  _s1.total
FROM tpch.customer AS customer
JOIN _s1 AS _s1
  ON _s1.o_custkey = customer.c_custkey
WHERE
  customer.c_custkey <= 2
