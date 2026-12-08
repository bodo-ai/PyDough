WITH first AS (
  SELECT
    1 AS "_"
  FROM TABLE(GENERATOR(ROWCOUNT => 3)) AS _0
), _s0 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM first
), second AS (
  SELECT
    1 AS "_"
  FROM TABLE(GENERATOR(ROWCOUNT => 4)) AS _1
), _s1 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM second
)
SELECT
  _s0.n_rows AS count_first,
  _s1.n_rows AS count_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
