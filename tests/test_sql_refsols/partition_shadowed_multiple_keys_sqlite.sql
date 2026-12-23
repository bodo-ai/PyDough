WITH _t1 AS (
  SELECT
    n_name,
    n_regionkey
  FROM tpch.nation
), _s0 AS (
  SELECT DISTINCT
    LOWER(n_name) AS lower_n_name,
    CAST(n_regionkey AS TEXT) AS string_n_regionkey
  FROM _t1
), _s1 AS (
  SELECT
    LOWER(n_name) AS lower_n_name,
    CAST(n_regionkey AS TEXT) AS string_n_regionkey,
    MAX(n_regionkey) AS max_n_regionkey
  FROM _t1
  GROUP BY
    1,
    2
), _s5 AS (
  SELECT
    LOWER(nation.n_name) AS lower_n_name,
    CAST(nation.n_regionkey AS TEXT) AS string_n_regionkey,
    COUNT(DISTINCT customer.c_custkey) AS ndistinct_c_custkey
  FROM tpch.nation AS nation
  JOIN tpch.customer AS customer
    ON customer.c_nationkey = nation.n_nationkey
  GROUP BY
    1,
    2
)
SELECT
  _s0.lower_n_name AS name,
  _s0.string_n_regionkey AS region_key,
  _s1.max_n_regionkey AS highest,
  _s5.ndistinct_c_custkey AS n
FROM _s0 AS _s0
JOIN _s1 AS _s1
  ON _s0.lower_n_name = _s1.lower_n_name
  AND _s0.string_n_regionkey = _s1.string_n_regionkey
JOIN _s5 AS _s5
  ON _s0.lower_n_name = _s5.lower_n_name
  AND _s0.string_n_regionkey = _s5.string_n_regionkey
ORDER BY
  1
LIMIT 3
