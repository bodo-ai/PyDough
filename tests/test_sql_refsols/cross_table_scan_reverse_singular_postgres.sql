WITH _s3 AS (
  SELECT
    c_nationkey,
    SUM(c_acctbal) AS sum_c_acctbal
  FROM tpch.customer
  GROUP BY
    1
)
SELECT
  ANY_VALUE(nation.n_nationkey) AS k,
  ROUND(CAST(COALESCE(SUM(_s3.sum_c_acctbal), 0) AS DECIMAL), 2) AS total
FROM tpch.nation AS nation
JOIN tpch.region AS region
  ON region.r_regionkey = 0
JOIN tpch.nation AS nation_2
  ON nation_2.n_regionkey = region.r_regionkey
JOIN _s3 AS _s3
  ON _s3.c_nationkey = nation_2.n_nationkey
WHERE
  nation.n_nationkey <= 1
GROUP BY
  nation_2.n_regionkey
ORDER BY
  1 NULLS FIRST
