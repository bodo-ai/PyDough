WITH _s0 AS (
  SELECT DISTINCT
    LOWER(n_name) AS lower_n_name
  FROM tpch.nation
), _s1 AS (
  SELECT
    LOWER(n_name) AS lower_n_name,
    MAX(n_regionkey) AS max_n_regionkey
  FROM tpch.nation
  GROUP BY
    1
)
SELECT
  _s0.lower_n_name AS name,
  _s1.max_n_regionkey AS region_key
FROM _s0 AS _s0
JOIN _s1 AS _s1
  ON _s0.lower_n_name = _s1.lower_n_name
ORDER BY
  1
LIMIT 3
