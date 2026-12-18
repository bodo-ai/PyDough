SELECT
  orders.o_custkey AS c,
  orders.o_orderkey AS oid,
  SUM(orders.o_totalprice) OVER (
    PARTITION BY customer.c_custkey
    ORDER BY orders.o_orderkey
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS running
FROM tpch.customer AS customer
JOIN tpch.orders AS orders
  ON customer.c_custkey = orders.o_custkey AND orders.o_custkey <= 2
WHERE
  customer.c_custkey <= 2
