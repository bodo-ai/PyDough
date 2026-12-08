WITH _s0 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM (VALUES
    (1),
    (2),
    (3)) AS first(v)
), _s1 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM (VALUES
    (10),
    (11),
    (12),
    (13)) AS second(v)
)
SELECT
  _s0.n_rows AS count_first,
  _s1.n_rows AS count_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
