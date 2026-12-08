WITH _s0 AS (
  SELECT
    SUM(first.x) AS sum_x
  FROM (VALUES
    (1),
    (2),
    (3)) AS first(x)
), _s1 AS (
  SELECT
    SUM(second.y) AS sum_y
  FROM (VALUES
    (10),
    (11),
    (12),
    (13)) AS second(y)
)
SELECT
  COALESCE(_s0.sum_x, 0) AS sum_first,
  COALESCE(_s1.sum_y, 0) AS sum_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
