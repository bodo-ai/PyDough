WITH _t1 AS (
  SELECT
    r_name
  FROM mongo.tpch.region
), _s0 AS (
  SELECT DISTINCT
    IF(r_name LIKE '%A%', 'A', '*') AS a
  FROM _t1
), _s1 AS (
  SELECT DISTINCT
    IF(r_name LIKE '%E%', 'E', '*') AS e
  FROM _t1
), _s2 AS (
  SELECT DISTINCT
    IF(r_name LIKE '%I%', 'I', '*') AS i
  FROM _t1
), _s3 AS (
  SELECT DISTINCT
    IF(r_name LIKE '%O%', 'O', '*') AS o
  FROM _t1
)
SELECT
  _s0.a,
  _s1.e,
  _s2.i,
  _s3.o
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
CROSS JOIN _s2 AS _s2
CROSS JOIN _s3 AS _s3
ORDER BY
  1 NULLS FIRST,
  2 NULLS FIRST,
  3 NULLS FIRST,
  4 NULLS FIRST
