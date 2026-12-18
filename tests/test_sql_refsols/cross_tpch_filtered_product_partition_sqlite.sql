SELECT
  customer.c_custkey AS k,
  orders.o_custkey AS c,
  orders.o_orderkey AS oid,
  SUM(orders.o_totalprice) OVER (
    PARTITION BY orders.o_custkey, customer.c_custkey
    ORDER BY orders.o_orderkey
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS running
FROM tpch.customer AS customer
JOIN tpch.orders AS orders
  ON orders.o_custkey <= 2 AND orders.o_totalprice > (
    customer.c_custkey * 100000
  )
WHERE
  customer.c_custkey <= 2
