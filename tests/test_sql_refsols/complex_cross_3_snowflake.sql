WITH _s0 AS (
  SELECT
    c_custkey
  FROM snowflake_sample_data.tpch_sf1.customer
  ORDER BY
    1 NULLS FIRST
  LIMIT 3
), _s1 AS (
  SELECT
    o_custkey,
    SUM(o_totalprice) OVER () AS osum
  FROM snowflake_sample_data.tpch_sf1.orders
  WHERE
    o_custkey < 3
), _s3 AS (
  SELECT
    _s0.c_custkey,
    SUM(_s1.osum) AS sum_osum
  FROM _s0 AS _s0
  LEFT JOIN _s1 AS _s1
    ON _s0.c_custkey = _s1.o_custkey
  GROUP BY
    1
)
SELECT
  region.r_name AS lname,
  _s3.c_custkey AS rkey,
  COALESCE(_s3.sum_osum, 0) AS osumsum
FROM snowflake_sample_data.tpch_sf1.region AS region
CROSS JOIN _s3 AS _s3
