WITH _s1 AS (
  SELECT
    o_custkey,
    o_orderkey,
    o_totalprice,
    SUM(o_totalprice) OVER (
      PARTITION BY o_custkey
      ORDER BY o_orderkey
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running
  FROM tpch.orders
  WHERE
    o_custkey <= 2
)
SELECT
  customer.c_custkey AS k,
  _s1.o_custkey AS c,
  _s1.o_orderkey AS oid,
  _s1.running,
  SUM(_s1.o_totalprice) OVER () AS cross_total
FROM tpch.customer AS customer
CROSS JOIN _s1 AS _s1
WHERE
  customer.c_custkey <= 2
