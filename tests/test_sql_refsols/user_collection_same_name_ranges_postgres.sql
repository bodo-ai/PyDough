WITH _s0 AS (
  SELECT
    SUM(v) AS sum_v
  FROM GENERATE_SERIES(1, 3, 1) AS numbers(v)
), _s1 AS (
  SELECT
    SUM(v) AS sum_v
  FROM GENERATE_SERIES(10, 13, 1) AS numbers_2(v)
)
SELECT
  COALESCE(_s0.sum_v, 0) AS sum_first,
  COALESCE(_s1.sum_v, 0) AS sum_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
