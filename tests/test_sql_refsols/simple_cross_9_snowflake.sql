WITH _s0 AS (
  SELECT
    r_name,
    r_regionkey
  FROM snowflake_sample_data.tpch_sf1.region
), _s1 AS (
  SELECT
    n_name,
    n_regionkey
  FROM snowflake_sample_data.tpch_sf1.nation
), _s5 AS (
  SELECT
    _s3.n_name,
    _s2.r_name
  FROM _s0 AS _s2
  JOIN _s1 AS _s3
    ON _s2.r_regionkey = _s3.n_regionkey
)
SELECT
  _s1.n_name AS n1,
  _s5.n_name AS n2
FROM _s0 AS _s0
JOIN _s1 AS _s1
  ON _s0.r_regionkey = _s1.n_regionkey
JOIN _s5 AS _s5
  ON _s0.r_name = _s5.r_name AND _s1.n_name <> _s5.n_name
ORDER BY
  1 NULLS FIRST,
  2 NULLS FIRST
LIMIT 10
