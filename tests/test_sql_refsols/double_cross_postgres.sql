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
    CAST(CAST((
      CAST(orders.o_orderdate AS DATE) - CAST(_s0.min_o_orderdate AS DATE) + EXTRACT(DOW FROM CAST(_s0.min_o_orderdate AS TIMESTAMP)) - EXTRACT(DOW FROM CAST(orders.o_orderdate AS TIMESTAMP))
    ) AS DOUBLE PRECISION) / 7 AS BIGINT) AS ord_wk,
    COUNT(*) AS n_rows
  FROM _s0 AS _s0
  JOIN tpch.orders AS orders
    ON CAST(CAST((
      CAST(orders.o_orderdate AS DATE) - CAST(_s0.min_o_orderdate AS DATE) + EXTRACT(DOW FROM CAST(_s0.min_o_orderdate AS TIMESTAMP)) - EXTRACT(DOW FROM CAST(orders.o_orderdate AS TIMESTAMP))
    ) AS DOUBLE PRECISION) / 7 AS BIGINT) < 10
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
      CAST(lineitem.l_receiptdate AS DATE) - CAST(_s2.min_o_orderdate AS DATE) + EXTRACT(DOW FROM CAST(_s2.min_o_orderdate AS TIMESTAMP)) - EXTRACT(DOW FROM CAST(lineitem.l_receiptdate AS TIMESTAMP))
    ) AS DOUBLE PRECISION) / 7 AS BIGINT) AS line_wk,
    COUNT(*) AS n_rows
  FROM _s2 AS _s2
  JOIN tpch.lineitem AS lineitem
    ON CAST(CAST((
      CAST(lineitem.l_receiptdate AS DATE) - CAST(_s2.min_o_orderdate AS DATE) + EXTRACT(DOW FROM CAST(_s2.min_o_orderdate AS TIMESTAMP)) - EXTRACT(DOW FROM CAST(lineitem.l_receiptdate AS TIMESTAMP))
    ) AS DOUBLE PRECISION) / 7 AS BIGINT) < 10
    AND EXTRACT(YEAR FROM CAST(lineitem.l_receiptdate AS TIMESTAMP)) = 1992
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
    CAST(CAST(SUM(_s5.n_rows) OVER (ORDER BY _s5.line_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS DOUBLE PRECISION) / SUM(_s4.n_rows) OVER (ORDER BY _s4.ord_wk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS DECIMAL),
    4
  ) AS lpo
FROM _s4 AS _s4
JOIN _s5 AS _s5
  ON _s4.ord_wk = _s5.line_wk
ORDER BY
  1 NULLS FIRST
