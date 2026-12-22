WITH _t1 AS (
  SELECT
    n_nationkey
  FROM snowflake_sample_data.tpch_sf1.nation
  WHERE
    n_nationkey <= 4
), _t5 AS (
  SELECT
    r_regionkey
  FROM snowflake_sample_data.tpch_sf1.region
  WHERE
    r_regionkey <= 2
), _s3 AS (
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
), _s5 AS (
  SELECT
    COALESCE(SUM(_s3.sum_l_extendedprice), 0) AS sum_order_value,
    _t8.r_regionkey
  FROM _t5 AS _t8
  JOIN _s3 AS _s3
    ON _s3.l_orderkey <= _t8.r_regionkey
  GROUP BY
    2
), _s9 AS (
  SELECT
    COALESCE(SUM(_s5.sum_order_value), 0) AS sum_amount,
    _t4.n_nationkey
  FROM _t1 AS _t4
  JOIN _t5 AS _t5
    ON _t4.n_nationkey >= _t5.r_regionkey
  LEFT JOIN _s5 AS _s5
    ON _s5.r_regionkey = _t5.r_regionkey
  GROUP BY
    2
)
SELECT
  _t1.n_nationkey AS k,
  COALESCE(_s9.sum_amount, 0) AS total_value
FROM _t1 AS _t1
LEFT JOIN _s9 AS _s9
  ON _s9.n_nationkey = _t1.n_nationkey
ORDER BY
  1 NULLS FIRST
