WITH _s0 AS (
  SELECT
    o_custkey,
    COUNT(*) AS n_rows
  FROM tpch.orders
  WHERE
    o_custkey <= 2
  GROUP BY
    1
), _s3 AS (
  SELECT
    orders.o_custkey AS c,
    _s0.n_rows,
    orders.o_orderkey,
    SUM(orders.o_totalprice) OVER (
      PARTITION BY _s0.o_custkey
      ORDER BY orders.o_orderkey
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running
  FROM _s0 AS _s0
  JOIN tpch.orders AS orders
    ON _s0.o_custkey = orders.o_custkey AND orders.o_custkey <= 2
)
SELECT
  _s3.c,
  _s3.n_rows AS n,
  _s3.o_orderkey AS oid,
  _s3.running
FROM tpch.customer AS customer
JOIN _s3 AS _s3
  ON _s3.c = customer.c_custkey
WHERE
  customer.c_custkey <= 2
