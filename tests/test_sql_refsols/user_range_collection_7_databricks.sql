WITH _s3 AS (
  SELECT
    ANY_VALUE(orders.o_orderdate) AS anything_o_orderdate,
    SUM(lineitem.l_extendedprice) AS sum_l_extendedprice
  FROM tpch_s3_pq.tpch_sf1.orders AS orders
  JOIN tpch_s3_pq.tpch_sf1.lineitem AS lineitem
    ON lineitem.l_orderkey = orders.o_orderkey
  WHERE
    orders.o_custkey = 1
  GROUP BY
    lineitem.l_orderkey
), _s5 AS (
  SELECT
    COALESCE(SUM(_s3.sum_l_extendedprice), 0) AS sum_order_total,
    years_2.y
  FROM VALUES
    (1992),
    (1993),
    (1994),
    (1995),
    (1996),
    (1997),
    (1998) AS years_2(y)
  JOIN _s3 AS _s3
    ON years_2.y >= EXTRACT(YEAR FROM CAST(_s3.anything_o_orderdate AS TIMESTAMP))
  GROUP BY
    2
)
SELECT
  years.y AS yy,
  COALESCE(_s5.sum_order_total, 0) AS total_to_date
FROM VALUES
  (1992),
  (1993),
  (1994),
  (1995),
  (1996),
  (1997),
  (1998) AS years(y)
LEFT JOIN _s5 AS _s5
  ON _s5.y = years.y
ORDER BY
  1
