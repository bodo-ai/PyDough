WITH _t1 AS (
  SELECT
    p_container,
    p_size
  FROM mysql.tpch.part
  WHERE
    STARTS_WITH(p_container, 'LG')
), _s12 AS (
  SELECT DISTINCT
    p_size
  FROM _t1
  ORDER BY
    1 NULLS FIRST
  LIMIT 10
), _s4 AS (
  SELECT DISTINCT
    p_size
  FROM _t1
  ORDER BY
    1 NULLS FIRST
  LIMIT 10
), _t7 AS (
  SELECT
    o_orderdate,
    o_orderkey,
    o_orderpriority
  FROM mysql.tpch.orders
  WHERE
    MONTH(CAST(o_orderdate AS TIMESTAMP)) = 1
    AND YEAR(CAST(o_orderdate AS TIMESTAMP)) = 1998
), _t9 AS (
  SELECT
    p_container,
    p_partkey,
    p_size
  FROM mysql.tpch.part
  WHERE
    STARTS_WITH(p_container, 'LG')
), _s5 AS (
  SELECT DISTINCT
    _t7.o_orderpriority,
    _t9.p_size
  FROM _t7 AS _t7
  JOIN postgres.tpch.lineitem AS lineitem
    ON _t7.o_orderkey = lineitem.l_orderkey
    AND lineitem.l_discount = 0
    AND lineitem.l_shipmode = 'SHIP'
    AND lineitem.l_tax = 0
  JOIN _t9 AS _t9
    ON _t9.p_partkey = lineitem.l_partkey
), _s11 AS (
  SELECT
    _t11.o_orderpriority,
    _t13.p_size,
    SUM(lineitem.l_quantity) AS sum_l_quantity
  FROM _t7 AS _t11
  JOIN postgres.tpch.lineitem AS lineitem
    ON _t11.o_orderkey = lineitem.l_orderkey
    AND lineitem.l_discount = 0
    AND lineitem.l_shipmode = 'SHIP'
    AND lineitem.l_tax = 0
  JOIN _t9 AS _t13
    ON _t13.p_partkey = lineitem.l_partkey
  GROUP BY
    1,
    2
), _t AS (
  SELECT
    _s5.o_orderpriority,
    _s4.p_size AS part_size,
    _s11.sum_l_quantity,
    ROW_NUMBER() OVER (
      PARTITION BY _s4.p_size
      ORDER BY CASE
        WHEN (
          NOT _s11.sum_l_quantity IS NULL AND _s11.sum_l_quantity > 0
        )
        THEN COALESCE(_s11.sum_l_quantity, 0)
        ELSE NULL
      END DESC NULLS FIRST
    ) AS _w
  FROM _s4 AS _s4
  JOIN _s5 AS _s5
    ON _s4.p_size = _s5.p_size
  JOIN _s11 AS _s11
    ON _s11.o_orderpriority = _s5.o_orderpriority AND _s11.p_size = _s5.p_size
), _s13 AS (
  SELECT
    CASE
      WHEN (
        NOT sum_l_quantity IS NULL AND sum_l_quantity > 0
      )
      THEN COALESCE(sum_l_quantity, 0)
      ELSE NULL
    END AS total_qty,
    o_orderpriority,
    part_size
  FROM _t
  WHERE
    _w = 1
)
SELECT
  _s12.p_size AS part_size,
  _s13.o_orderpriority AS best_order_priority,
  _s13.total_qty AS best_order_priority_qty
FROM _s12 AS _s12
LEFT JOIN _s13 AS _s13
  ON _s12.p_size = _s13.part_size
ORDER BY
  1 NULLS FIRST
