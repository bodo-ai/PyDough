WITH _s1 AS (
  SELECT
    o_custkey,
    o_orderkey,
    LEAD(o_orderkey, 1) OVER (PARTITION BY o_custkey ORDER BY o_orderkey) AS next_oid,
    LAG(o_orderkey, 1) OVER (PARTITION BY o_custkey ORDER BY o_orderkey) AS prev_oid
  FROM tpch.orders
  WHERE
    o_custkey <= 2
)
SELECT
  _s1.o_custkey AS c,
  _s1.o_orderkey AS oid,
  _s1.prev_oid,
  _s1.next_oid
FROM tpch.customer AS customer
JOIN _s1 AS _s1
  ON _s1.o_custkey = customer.c_custkey
WHERE
  customer.c_custkey <= 2
