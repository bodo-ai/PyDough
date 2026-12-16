WITH numbers AS (
  SELECT
    1 + SEQ4() AS v
  FROM TABLE(GENERATOR(ROWCOUNT => 3)) AS _0
), _s0 AS (
  SELECT
    SUM(v) AS sum_v
  FROM numbers
), numbers_2 AS (
  SELECT
    10 + SEQ4() AS v
  FROM TABLE(GENERATOR(ROWCOUNT => 4)) AS _1
), _s1 AS (
  SELECT
    SUM(v) AS sum_v
  FROM numbers_2
)
SELECT
  COALESCE(_s0.sum_v, 0) AS sum_first,
  COALESCE(_s1.sum_v, 0) AS sum_second
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
