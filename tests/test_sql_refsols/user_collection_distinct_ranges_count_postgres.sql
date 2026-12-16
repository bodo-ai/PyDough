WITH _s0 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM GENERATE_SERIES(1, 3, 1) AS first(v)
), _s1 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM GENERATE_SERIES(10, 13, 1) AS second(v)
)
SELECT
  _s0.n_rows AS count_first,
  _s1.n_rows AS count_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
