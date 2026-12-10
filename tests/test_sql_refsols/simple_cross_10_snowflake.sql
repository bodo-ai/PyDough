WITH _s4 AS (
  SELECT
    r_name,
    r_regionkey
  FROM snowflake_sample_data.tpch_sf1.region
), _s3 AS (
  SELECT
    nation.n_name,
    _s0.r_name
  FROM _s4 AS _s0
  JOIN snowflake_sample_data.tpch_sf1.nation AS nation
    ON _s0.r_regionkey = nation.n_regionkey
), _s5 AS (
  SELECT
    _s2.r_regionkey,
    COUNT(*) AS n_rows
  FROM _s4 AS _s2
  JOIN _s3 AS _s3
    ON SUBSTRING(_s2.r_name, 1, 1) = SUBSTRING(_s3.n_name, 1, 1)
    AND _s2.r_name <> _s3.r_name
  GROUP BY
    1
)
SELECT
  _s4.r_name AS region_name,
  COALESCE(_s5.n_rows, 0) AS n_other_nations
FROM _s4 AS _s4
LEFT JOIN _s5 AS _s5
  ON _s4.r_regionkey = _s5.r_regionkey
ORDER BY
  1 NULLS FIRST
