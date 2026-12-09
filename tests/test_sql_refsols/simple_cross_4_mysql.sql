WITH _s2 AS (
  SELECT
    r_name,
    r_regionkey
  FROM tpch.REGION
), _s3 AS (
  SELECT
    _s1.r_regionkey,
    COUNT(*) AS n_rows
  FROM tpch.REGION AS REGION
  JOIN _s2 AS _s1
    ON REGION.r_name <> _s1.r_name
    AND SUBSTRING(REGION.r_name, 1, 1) = SUBSTRING(_s1.r_name, 1, 1)
  GROUP BY
    1
)
SELECT
  _s2.r_name COLLATE utf8mb4_bin AS region_name,
  COALESCE(_s3.n_rows, 0) AS n_other_regions
FROM _s2 AS _s2
LEFT JOIN _s3 AS _s3
  ON _s2.r_regionkey = _s3.r_regionkey
ORDER BY
  1
