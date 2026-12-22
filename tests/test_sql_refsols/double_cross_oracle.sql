WITH "_t2" AS (
  SELECT
    O_ORDERDATE
  FROM TPCH.ORDERS
), "_s0" AS (
  SELECT
    MIN(O_ORDERDATE) AS MIN_O_ORDERDATE
  FROM "_t2"
), "_s4" AS (
  SELECT
    FLOOR(
      (
        TRUNC(CAST(CAST(ORDERS.O_ORDERDATE AS DATE) AS DATE), 'DD') - TRUNC(CAST(CAST("_s0".MIN_O_ORDERDATE AS DATE) AS DATE), 'DD') + (
          MOD((
            TO_CHAR(CAST("_s0".MIN_O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        ) - (
          MOD((
            TO_CHAR(CAST(ORDERS.O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        )
      ) / 7
    ) AS ORD_WK,
    COUNT(*) AS N_ROWS
  FROM "_s0" "_s0"
  JOIN TPCH.ORDERS ORDERS
    ON FLOOR(
      (
        TRUNC(CAST(CAST(ORDERS.O_ORDERDATE AS DATE) AS DATE), 'DD') - TRUNC(CAST(CAST("_s0".MIN_O_ORDERDATE AS DATE) AS DATE), 'DD') + (
          MOD((
            TO_CHAR(CAST("_s0".MIN_O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        ) - (
          MOD((
            TO_CHAR(CAST(ORDERS.O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        )
      ) / 7
    ) < 10
    AND ORDERS.O_ORDERPRIORITY = '1-URGENT'
    AND ORDERS.O_ORDERSTATUS = 'F'
  GROUP BY
    FLOOR(
      (
        TRUNC(CAST(CAST(ORDERS.O_ORDERDATE AS DATE) AS DATE), 'DD') - TRUNC(CAST(CAST("_s0".MIN_O_ORDERDATE AS DATE) AS DATE), 'DD') + (
          MOD((
            TO_CHAR(CAST("_s0".MIN_O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        ) - (
          MOD((
            TO_CHAR(CAST(ORDERS.O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        )
      ) / 7
    )
), "_s2" AS (
  SELECT
    MIN(O_ORDERDATE) AS MIN_O_ORDERDATE
  FROM "_t2"
), "_s5" AS (
  SELECT
    FLOOR(
      (
        TRUNC(CAST(CAST(LINEITEM.L_RECEIPTDATE AS DATE) AS DATE), 'DD') - TRUNC(CAST(CAST("_s2".MIN_O_ORDERDATE AS DATE) AS DATE), 'DD') + (
          MOD((
            TO_CHAR(CAST("_s2".MIN_O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        ) - (
          MOD((
            TO_CHAR(CAST(LINEITEM.L_RECEIPTDATE AS DATE), 'D') + -1
          ), 7)
        )
      ) / 7
    ) AS LINE_WK,
    COUNT(*) AS N_ROWS
  FROM "_s2" "_s2"
  JOIN TPCH.LINEITEM LINEITEM
    ON EXTRACT(YEAR FROM CAST(LINEITEM.L_RECEIPTDATE AS DATE)) = 1992
    AND FLOOR(
      (
        TRUNC(CAST(CAST(LINEITEM.L_RECEIPTDATE AS DATE) AS DATE), 'DD') - TRUNC(CAST(CAST("_s2".MIN_O_ORDERDATE AS DATE) AS DATE), 'DD') + (
          MOD((
            TO_CHAR(CAST("_s2".MIN_O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        ) - (
          MOD((
            TO_CHAR(CAST(LINEITEM.L_RECEIPTDATE AS DATE), 'D') + -1
          ), 7)
        )
      ) / 7
    ) < 10
    AND LINEITEM.L_RETURNFLAG = 'R'
    AND LINEITEM.L_SHIPMODE = 'RAIL'
  GROUP BY
    FLOOR(
      (
        TRUNC(CAST(CAST(LINEITEM.L_RECEIPTDATE AS DATE) AS DATE), 'DD') - TRUNC(CAST(CAST("_s2".MIN_O_ORDERDATE AS DATE) AS DATE), 'DD') + (
          MOD((
            TO_CHAR(CAST("_s2".MIN_O_ORDERDATE AS DATE), 'D') + -1
          ), 7)
        ) - (
          MOD((
            TO_CHAR(CAST(LINEITEM.L_RECEIPTDATE AS DATE), 'D') + -1
          ), 7)
        )
      ) / 7
    )
)
SELECT
  "_s4".ORD_WK AS wk,
  "_s5".N_ROWS AS n_lines,
  "_s4".N_ROWS AS n_orders,
  ROUND(
    SUM("_s5".N_ROWS) OVER (ORDER BY "_s5".LINE_WK ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) / SUM("_s4".N_ROWS) OVER (ORDER BY "_s4".ORD_WK ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
    4
  ) AS lpo
FROM "_s4" "_s4"
JOIN "_s5" "_s5"
  ON "_s4".ORD_WK = "_s5".LINE_WK
ORDER BY
  1 NULLS FIRST
