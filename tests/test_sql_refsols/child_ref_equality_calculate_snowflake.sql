WITH _s0 AS (
  SELECT
    c_custkey
  FROM snowflake_sample_data.tpch_sf1.customer
), _s1 AS (
  SELECT
    o_custkey,
    SUM(o_totalprice) AS sum_o_totalprice
  FROM snowflake_sample_data.tpch_sf1.orders
  WHERE
    YEAR(CAST(o_orderdate AS TIMESTAMP)) = 1995
  GROUP BY
    1
), _s4 AS (
  SELECT
    SUM(_s1.sum_o_totalprice) AS sum_sum_o_totalprice
  FROM _s0 AS _s0
  LEFT JOIN _s1 AS _s1
    ON _s0.c_custkey = _s1.o_custkey
), _s3 AS (
  SELECT
    o_custkey,
    SUM(o_totalprice) AS sum_o_totalprice
  FROM snowflake_sample_data.tpch_sf1.orders
  WHERE
    YEAR(CAST(o_orderdate AS TIMESTAMP)) = 1996
  GROUP BY
    1
), _s5 AS (
  SELECT
    SUM(_s3.sum_o_totalprice) AS sum_sum_o_totalprice
  FROM _s0 AS _s2
  LEFT JOIN _s3 AS _s3
    ON _s2.c_custkey = _s3.o_custkey
)
SELECT
  COALESCE(_s4.sum_sum_o_totalprice, 0) AS total_1995,
  COALESCE(_s5.sum_sum_o_totalprice, 0) AS total_1996
FROM _s4 AS _s4
CROSS JOIN _s5 AS _s5
