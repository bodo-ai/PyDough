WITH _s0 AS (
  SELECT
    SUM(x) AS sum_x
  FROM GENERATE_SERIES(1, 3, 1) AS first(x)
), _s1 AS (
  SELECT
    SUM(y) AS sum_y
  FROM GENERATE_SERIES(10, 13, 1) AS second(y)
)
SELECT
  COALESCE(_s0.sum_x, 0) AS sum_first,
  COALESCE(_s1.sum_y, 0) AS sum_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
