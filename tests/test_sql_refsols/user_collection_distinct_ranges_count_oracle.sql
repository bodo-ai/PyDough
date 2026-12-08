WITH "_s0" AS (
  SELECT
    COUNT(*) AS N_ROWS
  FROM (VALUES
    (1),
    (2),
    (3)) AS FIRST(V)
), "_s1" AS (
  SELECT
    COUNT(*) AS N_ROWS
  FROM (VALUES
    (10),
    (11),
    (12),
    (13)) AS SECOND(V)
)
SELECT
  "_s0".N_ROWS AS count_first,
  "_s1".N_ROWS AS count_second
FROM "_s0" "_s0"
CROSS JOIN "_s1" "_s1"
