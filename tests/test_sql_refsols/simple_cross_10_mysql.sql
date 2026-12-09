WITH _s4 AS (
  SELECT
    r_name,
    r_regionkey
  FROM tpch.REGION
), _s3 AS (
  SELECT
    NATION.n_name,
    NATION.n_nationkey,
    _s0.r_name
  FROM _s4 AS _s0
  JOIN tpch.NATION AS NATION
    ON NATION.n_regionkey = _s0.r_regionkey
), _s5 AS (
  SELECT
    _s3.n_nationkey,
    COUNT(*) AS n_rows
  FROM tpch.REGION AS REGION
  JOIN _s3 AS _s3
    ON REGION.r_name <> _s3.r_name
    AND SUBSTRING(REGION.r_name, 1, 1) = SUBSTRING(_s3.n_name, 1, 1)
  GROUP BY
    1
)
SELECT
  _s4.r_name COLLATE utf8mb4_bin AS region_name,
  COALESCE(_s5.n_rows, 0) AS n_other_nations
FROM _s4 AS _s4
LEFT JOIN _s5 AS _s5
  ON _s4.r_regionkey = _s5.n_nationkey
ORDER BY
  1
