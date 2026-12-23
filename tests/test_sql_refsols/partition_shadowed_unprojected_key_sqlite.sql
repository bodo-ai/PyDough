WITH _t2 AS (
  SELECT
    LOWER(nation.n_name) AS lower_n_name,
    COUNT(*) AS n_rows,
    COUNT(DISTINCT customer.c_custkey) AS ndistinct_c_custkey
  FROM tpch.nation AS nation
  JOIN tpch.customer AS customer
    ON customer.c_nationkey = nation.n_nationkey
  GROUP BY
    1
)
SELECT
  MAX(_t2.ndistinct_c_custkey) AS n
FROM tpch.nation AS nation
JOIN _t2 AS _t2
  ON _t2.lower_n_name = LOWER(nation.n_name) AND _t2.n_rows > 6000
GROUP BY
  LOWER(nation.n_name)
ORDER BY
  1 DESC
LIMIT 3
