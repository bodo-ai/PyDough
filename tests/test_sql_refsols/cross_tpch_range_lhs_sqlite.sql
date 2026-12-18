WITH _s1 AS (
  SELECT
    ROW_NUMBER() OVER (ORDER BY o_orderkey) AS r,
    o_orderkey,
    SUM(o_totalprice) OVER () AS tot
  FROM tpch.orders
  WHERE
    o_custkey <= 2
)
SELECT
  rng.column1 AS i,
  _s1.o_orderkey AS oid,
  _s1.r,
  _s1.tot
FROM (VALUES
  (0),
  (1)) AS rng
CROSS JOIN _s1 AS _s1
