WITH _s0 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM (VALUES
    (9007199254740992),
    (9007199254740993)) AS numbers
  WHERE
    (
      numbers.column1 + 1
    ) = 9007199254740994
), _s1 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM (VALUES
    (9007199254740992),
    (9007199254740993)) AS numbers_2
  WHERE
    (
      numbers_2.column1 + 1.0
    ) = 9007199254740994
)
SELECT
  _s0.n_rows AS integer_count,
  _s1.n_rows AS floating_count
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
