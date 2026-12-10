WITH _t1 AS (
  SELECT
    p_container,
    p_size
  FROM tpch.PART
  WHERE
    p_container LIKE 'LG%'
), _s12 AS (
  SELECT DISTINCT
    p_size
  FROM _t1
  ORDER BY
    1
  LIMIT 10
), _s4 AS (
  SELECT DISTINCT
    p_size
  FROM _t1
  ORDER BY
    1
  LIMIT 10
), _t7 AS (
  SELECT
    o_orderdate,
    o_orderkey,
    o_orderpriority
  FROM tpch.ORDERS
  WHERE
    EXTRACT(MONTH FROM CAST(o_orderdate AS DATETIME)) = 1
    AND EXTRACT(YEAR FROM CAST(o_orderdate AS DATETIME)) = 1998
), _t9 AS (
  SELECT
    p_container,
    p_partkey,
    p_size
  FROM tpch.PART
  WHERE
    p_container LIKE 'LG%'
), _s5 AS (
  SELECT DISTINCT
    _t7.o_orderpriority,
    _t9.p_size
  FROM _t7 AS _t7
  JOIN tpch.LINEITEM AS LINEITEM
    ON LINEITEM.l_discount = 0
    AND LINEITEM.l_orderkey = _t7.o_orderkey
    AND LINEITEM.l_shipmode = 'SHIP'
    AND LINEITEM.l_tax = 0
  JOIN _t9 AS _t9
    ON LINEITEM.l_partkey = _t9.p_partkey
), _s11 AS (
  SELECT
    _t11.o_orderpriority,
    _t13.p_size,
    SUM(LINEITEM.l_quantity) AS sum_l_quantity
  FROM _t7 AS _t11
  JOIN tpch.LINEITEM AS LINEITEM
    ON LINEITEM.l_discount = 0
    AND LINEITEM.l_orderkey = _t11.o_orderkey
    AND LINEITEM.l_shipmode = 'SHIP'
    AND LINEITEM.l_tax = 0
  JOIN _t9 AS _t13
    ON LINEITEM.l_partkey = _t13.p_partkey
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
        WHEN CASE
          WHEN (
            NOT _s11.sum_l_quantity IS NULL AND _s11.sum_l_quantity > 0
          )
          THEN COALESCE(_s11.sum_l_quantity, 0)
          ELSE NULL
        END IS NULL
        THEN 1
        ELSE 0
      END DESC, CASE
        WHEN (
          NOT _s11.sum_l_quantity IS NULL AND _s11.sum_l_quantity > 0
        )
        THEN COALESCE(_s11.sum_l_quantity, 0)
        ELSE NULL
      END DESC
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
  1
