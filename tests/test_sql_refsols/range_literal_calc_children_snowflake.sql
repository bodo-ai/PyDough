WITH numbers AS (
  SELECT
    9007199254740992 + SEQ4() AS x
  FROM TABLE(GENERATOR(ROWCOUNT => 2)) AS _0
  WHERE
    (
      9007199254740993 + SEQ4()
    ) = 9007199254740994
), _s0 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM numbers
), numbers_2 AS (
  SELECT
    9007199254740992 + SEQ4() AS x
  FROM TABLE(GENERATOR(ROWCOUNT => 2)) AS _1
  WHERE
    (
      9007199254740993.0 + SEQ4()
    ) = 9007199254740994
), _s1 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM numbers_2
)
SELECT
  _s0.n_rows AS integer_count,
  _s1.n_rows AS floating_count
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
