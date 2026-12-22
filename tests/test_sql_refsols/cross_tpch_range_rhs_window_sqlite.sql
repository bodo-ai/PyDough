WITH _s1 AS (
  SELECT
    ROW_NUMBER() OVER (ORDER BY rng.column1) AS rank,
    rng.column1 AS i,
    SUM(rng.column1) OVER (ORDER BY rng.column1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
  FROM (VALUES
    (1),
    (2),
    (3)) AS rng
)
SELECT
  customer.c_custkey AS k,
  _s1.i,
  _s1.rank,
  _s1.running
FROM tpch.customer AS customer
CROSS JOIN _s1 AS _s1
WHERE
  customer.c_custkey <= 2
