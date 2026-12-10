WITH _t1 AS (
  SELECT
    n_nationkey
  FROM tpch.NATION
  WHERE
    n_nationkey <= 4
), _s4 AS (
  SELECT
    LINEITEM.l_orderkey,
    SUM(LINEITEM.l_extendedprice) AS sum_l_extendedprice
  FROM tpch.ORDERS AS ORDERS
  JOIN tpch.LINEITEM AS LINEITEM
    ON LINEITEM.l_orderkey = ORDERS.o_orderkey
  WHERE
    ORDERS.o_orderkey = 1
  GROUP BY
    1
), _s3 AS (
  SELECT
    l_partkey,
    COUNT(*) AS n_rows
  FROM tpch.LINEITEM
  GROUP BY
    1
), _s7 AS (
  SELECT
    LINEITEM.l_orderkey,
    ANY_VALUE(_s4.sum_l_extendedprice) AS anything_sum_l_extendedprice,
    SUM(_s3.n_rows) AS sum_n_rows
  FROM _s4 AS _s4
  JOIN tpch.LINEITEM AS LINEITEM
    ON LINEITEM.l_orderkey = _s4.l_orderkey
  LEFT JOIN _s3 AS _s3
    ON LINEITEM.l_partkey = _s3.l_partkey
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
  1
