WITH _s0 AS (
  SELECT
    l_orderkey,
    COUNT(*) AS n_rows,
    SUM(l_quantity) AS sum_l_quantity
  FROM tpch_s3_pq.tpch_sf1.lineitem
  GROUP BY
    1
)
SELECT
  CASE
    WHEN '-' IS NULL OR orders.o_orderpriority IS NULL OR orders.o_orderstatus IS NULL
    THEN NULL
    ELSE CONCAT_WS('-', orders.o_orderpriority, orders.o_orderstatus)
  END AS o_orderkey,
  SUM(_s0.n_rows) AS n,
  COALESCE(SUM(_s0.sum_l_quantity), 0) AS q
FROM _s0 AS _s0
JOIN tpch_s3_pq.tpch_sf1.orders AS orders
  ON _s0.l_orderkey = orders.o_orderkey
GROUP BY
  1
ORDER BY
  1
LIMIT 5
