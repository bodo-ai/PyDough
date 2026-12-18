WITH _t1 AS (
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
  _t1.o_custkey AS c,
  _t1.o_orderkey AS oid,
  _t1.running
FROM tpch.customer AS customer
JOIN _t1 AS _t1
  ON _t1.o_custkey = customer.c_custkey AND _t1.o_totalprice > 100000
WHERE
  customer.c_custkey <= 2
