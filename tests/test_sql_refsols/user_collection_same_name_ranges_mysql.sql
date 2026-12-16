WITH _s0 AS (
  SELECT
    SUM(numbers.v) AS sum_v
  FROM (VALUES
    ROW(1),
    ROW(2),
    ROW(3)) AS numbers(v)
), _s1 AS (
  SELECT
    SUM(numbers_2.v) AS sum_v
  FROM (VALUES
    ROW(10),
    ROW(11),
    ROW(12),
    ROW(13)) AS numbers_2(v)
)
SELECT
  COALESCE(_s0.sum_v, 0) AS sum_first,
  COALESCE(_s1.sum_v, 0) AS sum_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
