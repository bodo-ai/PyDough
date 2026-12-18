WITH _t2 AS (
  SELECT
    o_orderdate
  FROM mysql.tpch.orders
), _s0 AS (
  SELECT
    MIN(o_orderdate) AS min_o_orderdate
  FROM _t2
), _s4 AS (
  SELECT
    CAST(CAST((
      DATE_DIFF(
        'DAY',
        CAST(DATE_TRUNC('DAY', CAST(_s0.min_o_orderdate AS TIMESTAMP)) AS TIMESTAMP),
        CAST(DATE_TRUNC('DAY', CAST(orders.o_orderdate AS TIMESTAMP)) AS TIMESTAMP)
      ) + (
        (
          DAY_OF_WEEK(CAST(_s0.min_o_orderdate AS TIMESTAMP)) + 0
        ) % 7
      ) - (
        (
          DAY_OF_WEEK(CAST(orders.o_orderdate AS TIMESTAMP)) + 0
        ) % 7
      )
    ) AS DOUBLE) / 7 AS BIGINT) AS ord_wk,
    COUNT(*) AS n_rows
  FROM _s0 AS _s0
  JOIN mysql.tpch.orders AS orders
    ON CAST(CAST((
      DATE_DIFF(
        'DAY',
        CAST(DATE_TRUNC('DAY', CAST(_s0.min_o_orderdate AS TIMESTAMP)) AS TIMESTAMP),
        CAST(DATE_TRUNC('DAY', CAST(orders.o_orderdate AS TIMESTAMP)) AS TIMESTAMP)
      ) + (
        (
          DAY_OF_WEEK(CAST(_s0.min_o_orderdate AS TIMESTAMP)) + 0
        ) % 7
      ) - (
        (
          DAY_OF_WEEK(CAST(orders.o_orderdate AS TIMESTAMP)) + 0
        ) % 7
      )
    ) AS DOUBLE) / 7 AS BIGINT) < 10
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
    CAST(CAST((
      DATE_DIFF(
        'DAY',
        CAST(DATE_TRUNC('DAY', CAST(_s2.min_o_orderdate AS TIMESTAMP)) AS TIMESTAMP),
        CAST(DATE_TRUNC('DAY', CAST(lineitem.l_receiptdate AS TIMESTAMP)) AS TIMESTAMP)
      ) + (
        (
          DAY_OF_WEEK(CAST(_s2.min_o_orderdate AS TIMESTAMP)) + 0
        ) % 7
      ) - (
        (
          DAY_OF_WEEK(CAST(lineitem.l_receiptdate AS TIMESTAMP)) + 0
        ) % 7
      )
    ) AS DOUBLE) / 7 AS BIGINT) AS line_wk,
    COUNT(*) AS n_rows
  FROM _s2 AS _s2
  JOIN postgres.tpch.lineitem AS lineitem
    ON CAST(CAST((
      DATE_DIFF(
        'DAY',
        CAST(DATE_TRUNC('DAY', CAST(_s2.min_o_orderdate AS TIMESTAMP)) AS TIMESTAMP),
        CAST(DATE_TRUNC('DAY', CAST(lineitem.l_receiptdate AS TIMESTAMP)) AS TIMESTAMP)
      ) + (
        (
          DAY_OF_WEEK(CAST(_s2.min_o_orderdate AS TIMESTAMP)) + 0
        ) % 7
      ) - (
        (
          DAY_OF_WEEK(CAST(lineitem.l_receiptdate AS TIMESTAMP)) + 0
        ) % 7
      )
    ) AS DOUBLE) / 7 AS BIGINT) < 10
    AND YEAR(CAST(lineitem.l_receiptdate AS TIMESTAMP)) = 1992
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
    CAST(SUM(_s5.n_rows) OVER (ORDER BY _s5.line_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS DOUBLE) / SUM(_s4.n_rows) OVER (ORDER BY _s4.ord_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
    4
  ) AS lpo
FROM _s4 AS _s4
JOIN _s5 AS _s5
  ON _s4.ord_wk = _s5.line_wk
ORDER BY
  1 NULLS FIRST
