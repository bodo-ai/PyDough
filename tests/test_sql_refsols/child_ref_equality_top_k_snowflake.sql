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
), _t0 AS (
  SELECT
    _s0.c_custkey
  FROM _s0 AS _s0
  LEFT JOIN _s1 AS _s1
    ON _s0.c_custkey = _s1.o_custkey
  ORDER BY
    COALESCE(_s1.sum_o_totalprice, 0) DESC NULLS LAST,
    1 NULLS FIRST
  LIMIT 1
), _s4 AS (
  SELECT
    MAX(c_custkey) AS max_c_custkey
  FROM _t0
), _s3 AS (
  SELECT
    o_custkey,
    SUM(o_totalprice) AS sum_o_totalprice
  FROM snowflake_sample_data.tpch_sf1.orders
  WHERE
    YEAR(CAST(o_orderdate AS TIMESTAMP)) = 1996
  GROUP BY
    1
), _t4 AS (
  SELECT
    _s2.c_custkey
  FROM _s0 AS _s2
  LEFT JOIN _s3 AS _s3
    ON _s2.c_custkey = _s3.o_custkey
  ORDER BY
    COALESCE(_s3.sum_o_totalprice, 0) DESC NULLS LAST,
    1 NULLS FIRST
  LIMIT 1
), _s5 AS (
  SELECT
    MAX(c_custkey) AS max_c_custkey
  FROM _t4
)
SELECT
  _s4.max_c_custkey AS customer_1995,
  _s5.max_c_custkey AS customer_1996
FROM _s4 AS _s4
CROSS JOIN _s5 AS _s5
