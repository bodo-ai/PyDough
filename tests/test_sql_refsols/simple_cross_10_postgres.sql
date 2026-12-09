WITH _s4 AS (
  SELECT
    r_name,
    r_regionkey
  FROM tpch.region
), _s3 AS (
  SELECT
    nation.n_name,
    nation.n_nationkey,
    _s0.r_name
  FROM _s4 AS _s0
  JOIN tpch.nation AS nation
    ON _s0.r_regionkey = nation.n_regionkey
), _s5 AS (
  SELECT
    _s3.n_nationkey,
    COUNT(*) AS n_rows
  FROM tpch.region AS region
  JOIN _s3 AS _s3
    ON SUBSTRING(_s3.n_name FROM 1 FOR 1) = SUBSTRING(region.r_name FROM 1 FOR 1)
    AND _s3.r_name <> region.r_name
  GROUP BY
    1
)
SELECT
  _s4.r_name AS region_name,
  COALESCE(_s5.n_rows, 0) AS n_other_nations
FROM _s4 AS _s4
LEFT JOIN _s5 AS _s5
  ON _s4.r_regionkey = _s5.n_nationkey
ORDER BY
  1 NULLS FIRST
