WITH "_s0" AS (
  SELECT
    SUM(FIRST.X) AS SUM_X
  FROM (VALUES
    (1),
    (2),
    (3)) AS FIRST(X)
), "_s1" AS (
  SELECT
    SUM(SECOND.Y) AS SUM_Y
  FROM (VALUES
    (10),
    (11),
    (12),
    (13)) AS SECOND(Y)
)
SELECT
  COALESCE("_s0".SUM_X, 0) AS sum_first,
  COALESCE("_s1".SUM_Y, 0) AS sum_second
FROM "_s0" "_s0"
CROSS JOIN "_s1" "_s1"
