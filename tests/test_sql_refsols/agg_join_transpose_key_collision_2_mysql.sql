WITH _s0 AS (
  SELECT
    l_orderkey,
    COUNT(*) AS n_rows,
    SUM(l_quantity) AS sum_l_quantity
  FROM tpch.LINEITEM
  GROUP BY
    1
)
SELECT
  CONCAT_WS('-', ORDERS.o_orderpriority, ORDERS.o_orderstatus) COLLATE utf8mb4_bin AS o_orderkey,
  SUM(_s0.n_rows) AS n,
  COALESCE(SUM(_s0.sum_l_quantity), 0) AS q
FROM _s0 AS _s0
JOIN tpch.ORDERS AS ORDERS
  ON ORDERS.o_orderkey = _s0.l_orderkey
GROUP BY
  1
ORDER BY
  1
LIMIT 5
