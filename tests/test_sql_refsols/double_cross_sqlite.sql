WITH _t2 AS (
  SELECT
    o_orderdate
  FROM tpch.orders
), _s0 AS (
  SELECT
    MIN(o_orderdate) AS min_o_orderdate
  FROM _t2
), _s4 AS (
  SELECT
    CAST(CAST(CAST((
      JULIANDAY(
        DATE(
          orders.o_orderdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(orders.o_orderdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      ) - JULIANDAY(
        DATE(
          _s0.min_o_orderdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(_s0.min_o_orderdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      )
    ) AS INTEGER) AS REAL) / 7 AS INTEGER) AS ord_wk,
    COUNT(*) AS n_rows
  FROM _s0 AS _s0
  JOIN tpch.orders AS orders
    ON CAST(CAST(CAST((
      JULIANDAY(
        DATE(
          orders.o_orderdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(orders.o_orderdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      ) - JULIANDAY(
        DATE(
          _s0.min_o_orderdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(_s0.min_o_orderdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      )
    ) AS INTEGER) AS REAL) / 7 AS INTEGER) < 10
    AND orders.o_orderpriority = '1-URGENT'
    AND orders.o_orderstatus = 'F'
  GROUP BY
    1
), _s2 AS (
  SELECT
    MIN(o_orderdate) AS min_o_orderdate
  FROM _t2
), _s5 AS (
  SELECT
    CAST(CAST(CAST((
      JULIANDAY(
        DATE(
          lineitem.l_receiptdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(lineitem.l_receiptdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      ) - JULIANDAY(
        DATE(
          _s2.min_o_orderdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(_s2.min_o_orderdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      )
    ) AS INTEGER) AS REAL) / 7 AS INTEGER) AS line_wk,
    COUNT(*) AS n_rows
  FROM _s2 AS _s2
  JOIN tpch.lineitem AS lineitem
    ON CAST(CAST(CAST((
      JULIANDAY(
        DATE(
          lineitem.l_receiptdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(lineitem.l_receiptdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      ) - JULIANDAY(
        DATE(
          _s2.min_o_orderdate,
          '-' || CAST(CAST(STRFTIME('%w', DATETIME(_s2.min_o_orderdate)) AS INTEGER) AS TEXT) || ' days',
          'start of day'
        )
      )
    ) AS INTEGER) AS REAL) / 7 AS INTEGER) < 10
    AND CAST(STRFTIME('%Y', lineitem.l_receiptdate) AS INTEGER) = 1992
    AND lineitem.l_returnflag = 'R'
    AND lineitem.l_shipmode = 'RAIL'
  GROUP BY
    1
)
SELECT
  _s4.ord_wk AS wk,
  _s5.n_rows AS n_lines,
  _s4.n_rows AS n_orders,
  ROUND(
    CAST(SUM(_s5.n_rows) OVER (ORDER BY _s5.line_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS REAL) / SUM(_s4.n_rows) OVER (ORDER BY _s4.ord_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
    4
  ) AS lpo
FROM _s4 AS _s4
JOIN _s5 AS _s5
  ON _s4.ord_wk = _s5.line_wk
ORDER BY
  1
