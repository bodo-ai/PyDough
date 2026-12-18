WITH _s1 AS (
  SELECT
    o_orderkey,
    SUM(o_totalprice) OVER (PARTITION BY o_custkey) AS s
  FROM tpch.orders
  WHERE
    o_custkey <= 2
)
SELECT
  nation.n_nationkey AS nk,
  _s1.o_orderkey AS oid,
  _s1.s
FROM tpch.nation AS nation
CROSS JOIN _s1 AS _s1
WHERE
  nation.n_nationkey <= 1
