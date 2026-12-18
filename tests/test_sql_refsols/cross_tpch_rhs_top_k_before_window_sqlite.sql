WITH _t1 AS (
  SELECT
    o_orderkey,
    o_totalprice
  FROM tpch.orders
  WHERE
    o_custkey <= 2
  ORDER BY
    1
  LIMIT 2
), _s1 AS (
  SELECT
    o_orderkey,
    SUM(o_totalprice) OVER () AS tot
  FROM _t1
)
SELECT
  customer.c_custkey AS k,
  _s1.o_orderkey AS oid,
  _s1.tot
FROM tpch.customer AS customer
CROSS JOIN _s1 AS _s1
WHERE
  customer.c_custkey <= 2
