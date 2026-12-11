WITH _s2 AS (
  SELECT
    c_nationkey,
    COUNT(c_acctbal) AS count_c_acctbal,
    SUM(c_acctbal) AS sum_c_acctbal
  FROM tpch_s3_pq.tpch_sf1.customer
  GROUP BY
    1
)
SELECT
  CASE
    WHEN ' - ' IS NULL OR nation.n_name IS NULL OR region.r_name IS NULL
    THEN NULL
    ELSE CONCAT_WS(' - ', nation.n_name, region.r_name)
  END AS n_nationkey,
  region.r_name AS region_name,
  ROUND(SUM(_s2.sum_c_acctbal) / SUM(_s2.count_c_acctbal), 2) AS avg_balance
FROM _s2 AS _s2
JOIN tpch_s3_pq.tpch_sf1.nation AS nation
  ON _s2.c_nationkey = nation.n_nationkey
JOIN tpch_s3_pq.tpch_sf1.region AS region
  ON nation.n_regionkey = region.r_regionkey
GROUP BY
  1,
  2
ORDER BY
  CASE
    WHEN nation.n_name IS NULL OR region.r_name IS NULL
    THEN NULL
    ELSE CONCAT_WS(' - ', nation.n_name, region.r_name)
  END
LIMIT 5
