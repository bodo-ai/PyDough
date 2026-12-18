SELECT
  customer.c_custkey AS k,
  orders.o_orderkey AS oid,
  orders.o_totalprice + 100 AS amount
FROM tpch.customer AS customer
JOIN tpch.orders AS orders
  ON orders.o_custkey <= 2
WHERE
  customer.c_custkey <= 2
