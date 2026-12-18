WITH _s1 AS (
  SELECT
    o_custkey,
    o_orderkey,
    SUM(o_totalprice) OVER (
      PARTITION BY o_custkey
      ORDER BY o_orderkey
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running
  FROM tpch.orders
  WHERE
    o_custkey <= 2 AND o_totalprice > 100000
)
SELECT
  _s1.o_custkey AS c,
  _s1.o_orderkey AS oid,
  _s1.running
FROM tpch.customer AS customer
JOIN _s1 AS _s1
  ON _s1.o_custkey = customer.c_custkey
WHERE
  customer.c_custkey <= 2
