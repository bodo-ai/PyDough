WITH _t2 AS (
  SELECT
    o_orderdate
  FROM tpch.ORDERS
), _s0 AS (
  SELECT
    MIN(o_orderdate) AS min_o_orderdate
  FROM _t2
), _s4 AS (
  SELECT
    CAST((
      DATEDIFF(CAST(ORDERS.o_orderdate AS DATETIME), CAST(_s0.min_o_orderdate AS DATETIME)) + (
        (
          DAYOFWEEK(_s0.min_o_orderdate) + -1
        ) % 7
      ) - (
        (
          DAYOFWEEK(ORDERS.o_orderdate) + -1
        ) % 7
      )
    ) / 7 AS SIGNED) AS ord_wk,
    COUNT(*) AS n_rows
  FROM _s0 AS _s0
  JOIN tpch.ORDERS AS ORDERS
    ON CAST((
      DATEDIFF(CAST(ORDERS.o_orderdate AS DATETIME), CAST(_s0.min_o_orderdate AS DATETIME)) + (
        (
          DAYOFWEEK(_s0.min_o_orderdate) + -1
        ) % 7
      ) - (
        (
          DAYOFWEEK(ORDERS.o_orderdate) + -1
        ) % 7
      )
    ) / 7 AS SIGNED) < 10
    AND ORDERS.o_orderpriority = '1-URGENT'
    AND ORDERS.o_orderstatus = 'F'
  GROUP BY
    1
), _s2 AS (
  SELECT
    MIN(o_orderdate) AS min_o_orderdate
  FROM _t2
), _s5 AS (
  SELECT
    CAST((
      DATEDIFF(CAST(LINEITEM.l_receiptdate AS DATETIME), CAST(_s2.min_o_orderdate AS DATETIME)) + (
        (
          DAYOFWEEK(_s2.min_o_orderdate) + -1
        ) % 7
      ) - (
        (
          DAYOFWEEK(LINEITEM.l_receiptdate) + -1
        ) % 7
      )
    ) / 7 AS SIGNED) AS line_wk,
    COUNT(*) AS n_rows
  FROM _s2 AS _s2
  JOIN tpch.LINEITEM AS LINEITEM
    ON CAST((
      DATEDIFF(CAST(LINEITEM.l_receiptdate AS DATETIME), CAST(_s2.min_o_orderdate AS DATETIME)) + (
        (
          DAYOFWEEK(_s2.min_o_orderdate) + -1
        ) % 7
      ) - (
        (
          DAYOFWEEK(LINEITEM.l_receiptdate) + -1
        ) % 7
      )
    ) / 7 AS SIGNED) < 10
    AND EXTRACT(YEAR FROM CAST(LINEITEM.l_receiptdate AS DATETIME)) = 1992
    AND LINEITEM.l_returnflag = 'R'
    AND LINEITEM.l_shipmode = 'RAIL'
  GROUP BY
    1
)
SELECT
  _s4.ord_wk AS wk,
  _s5.n_rows AS n_lines,
  _s4.n_rows AS n_orders,
  ROUND(
    SUM(_s5.n_rows) OVER (ORDER BY _s5.line_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / SUM(_s4.n_rows) OVER (ORDER BY _s4.ord_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
    4
  ) AS lpo
FROM _s4 AS _s4
JOIN _s5 AS _s5
  ON _s4.ord_wk = _s5.line_wk
ORDER BY
  1
