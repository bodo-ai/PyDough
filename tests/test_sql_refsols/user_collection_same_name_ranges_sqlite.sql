WITH _s0 AS (
  SELECT
    SUM(numbers.column1) AS sum_v
  FROM (VALUES
    (1),
    (2),
    (3)) AS numbers
), _s1 AS (
  SELECT
    SUM(numbers_2.column1) AS sum_v
  FROM (VALUES
    (10),
    (11),
    (12),
    (13)) AS numbers_2
)
SELECT
  COALESCE(_s0.sum_v, 0) AS sum_first,
  COALESCE(_s1.sum_v, 0) AS sum_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
