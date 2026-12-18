SELECT
  customer.c_custkey AS k,
  orders.o_custkey AS c,
  orders.o_orderkey AS oid,
  SUM(orders.o_totalprice) OVER () AS cross_total
FROM tpch.customer AS customer
JOIN tpch.orders AS orders
  ON orders.o_custkey <= 2
WHERE
  customer.c_custkey <= 2
