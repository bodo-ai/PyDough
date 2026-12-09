WITH _s3 AS (
  SELECT
    c_nationkey,
    SUM(c_acctbal) AS sum_c_acctbal
  FROM snowflake_sample_data.tpch_sf1.customer
  GROUP BY
    1
)
SELECT
  ANY_VALUE(nation.n_nationkey) AS k,
  ROUND(COALESCE(SUM(_s3.sum_c_acctbal), 0), 2) AS total
FROM snowflake_sample_data.tpch_sf1.nation AS nation
JOIN snowflake_sample_data.tpch_sf1.region AS region
  ON region.r_regionkey = 0
JOIN snowflake_sample_data.tpch_sf1.nation AS nation_2
  ON nation_2.n_regionkey = region.r_regionkey
JOIN _s3 AS _s3
  ON _s3.c_nationkey = nation_2.n_nationkey
WHERE
  nation.n_nationkey <= 1
GROUP BY
  nation_2.n_regionkey
ORDER BY
  1 NULLS FIRST
