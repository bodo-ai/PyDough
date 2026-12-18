WITH _s3 AS (
  SELECT
    ANY_VALUE(ORDERS.o_orderdate) AS anything_o_orderdate,
    SUM(LINEITEM.l_extendedprice) AS sum_l_extendedprice
  FROM tpch.ORDERS AS ORDERS
  JOIN tpch.LINEITEM AS LINEITEM
    ON LINEITEM.l_orderkey = ORDERS.o_orderkey
  WHERE
    ORDERS.o_custkey = 1
  GROUP BY
    LINEITEM.l_orderkey
), _s5 AS (
  SELECT
    COALESCE(SUM(_s3.sum_l_extendedprice), 0) AS sum_order_total,
    years_2.y
  FROM (VALUES
    ROW(1992),
    ROW(1993),
    ROW(1994),
    ROW(1995),
    ROW(1996),
    ROW(1997),
    ROW(1998)) AS years_2(y)
  JOIN _s3 AS _s3
    ON years_2.y >= EXTRACT(YEAR FROM CAST(_s3.anything_o_orderdate AS DATETIME))
  GROUP BY
    2
)
SELECT
  years.y AS yy,
  COALESCE(_s5.sum_order_total, 0) AS total_to_date
FROM (VALUES
  ROW(1992),
  ROW(1993),
  ROW(1994),
  ROW(1995),
  ROW(1996),
  ROW(1997),
  ROW(1998)) AS years(y)
LEFT JOIN _s5 AS _s5
  ON _s5.y = years.y
ORDER BY
  1
