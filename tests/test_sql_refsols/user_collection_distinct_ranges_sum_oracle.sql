WITH "_s0" AS (
  SELECT
    SUM(FIRST.V) AS SUM_V
  FROM (VALUES
    (1),
    (2),
    (3)) AS FIRST(V)
), "_s1" AS (
  SELECT
    SUM(SECOND.V) AS SUM_V
  FROM (VALUES
    (10),
    (11),
    (12),
    (13)) AS SECOND(V)
)
SELECT
  COALESCE("_s0".SUM_V, 0) AS sum_first,
  COALESCE("_s1".SUM_V, 0) AS sum_second
FROM "_s0" "_s0"
CROSS JOIN "_s1" "_s1"
