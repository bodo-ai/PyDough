WITH _t1 AS (
  SELECT
    n_nationkey
  FROM snowflake_sample_data.tpch_sf1.nation
  WHERE
    n_nationkey <= 4
), _s4 AS (
  SELECT
    lineitem.l_orderkey,
    SUM(lineitem.l_extendedprice) AS sum_l_extendedprice
  FROM snowflake_sample_data.tpch_sf1.orders AS orders
  JOIN snowflake_sample_data.tpch_sf1.lineitem AS lineitem
    ON lineitem.l_orderkey = orders.o_orderkey
  WHERE
    orders.o_orderkey = 1
  GROUP BY
    1
), _s3 AS (
  SELECT
    l_partkey,
    COUNT(*) AS n_rows
  FROM snowflake_sample_data.tpch_sf1.lineitem
  GROUP BY
    1
), _s7 AS (
  SELECT
    lineitem.l_orderkey,
    ANY_VALUE(_s4.sum_l_extendedprice) AS anything_sum_l_extendedprice,
    SUM(_s3.n_rows) AS sum_n_rows
  FROM _s4 AS _s4
  JOIN snowflake_sample_data.tpch_sf1.lineitem AS lineitem
    ON _s4.l_orderkey = lineitem.l_orderkey
  LEFT JOIN _s3 AS _s3
    ON _s3.l_partkey = lineitem.l_partkey
  GROUP BY
    1
), _s9 AS (
  SELECT
    COALESCE(SUM(_s7.anything_sum_l_extendedprice), 0) AS sum_order_value,
    COALESCE(SUM(_s7.sum_n_rows), 0) AS sum_part_usage_score,
    _t4.n_nationkey
  FROM _t1 AS _t4
  JOIN _s7 AS _s7
    ON _s7.l_orderkey <= _t4.n_nationkey
  GROUP BY
    3
)
SELECT
  _t1.n_nationkey AS k,
  COALESCE(_s9.sum_order_value, 0) AS total_value,
  COALESCE(_s9.sum_part_usage_score, 0) AS part_usage_score
FROM _t1 AS _t1
LEFT JOIN _s9 AS _s9
  ON _s9.n_nationkey = _t1.n_nationkey
ORDER BY
  1 NULLS FIRST
