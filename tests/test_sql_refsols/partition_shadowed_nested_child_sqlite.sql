WITH _t2 AS (
  SELECT
    n_name
  FROM tpch.nation
), _t1 AS (
  SELECT DISTINCT
    LOWER(n_name) AS lower_n_name
  FROM _t2
), _s0 AS (
  SELECT DISTINCT
    'all' AS bucket
  FROM _t1
), _s1 AS (
  SELECT
    'all' AS bucket,
    COUNT(*) AS n_rows
  FROM tpch.nation
), _s3 AS (
  SELECT DISTINCT
    LOWER(n_name) AS lower_n_name
  FROM _t2
), _s5 AS (
  SELECT
    LOWER(n_name) AS lower_n_name,
    MAX(n_regionkey) AS max_n_regionkey
  FROM tpch.nation
  GROUP BY
    1
)
SELECT
  _s3.lower_n_name AS name,
  _s1.n_rows AS total,
  _s5.max_n_regionkey AS region_key
FROM _s0 AS _s0
JOIN _s1 AS _s1
  ON _s0.bucket = _s1.bucket
JOIN _s3 AS _s3
  ON _s0.bucket = 'all'
JOIN _s5 AS _s5
  ON _s3.lower_n_name = _s5.lower_n_name
ORDER BY
  1
LIMIT 3
