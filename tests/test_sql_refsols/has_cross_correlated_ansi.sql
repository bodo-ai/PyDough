SELECT
  COUNT(DISTINCT supplier.s_suppkey) AS n
FROM tpch.customer AS customer
JOIN tpch.supplier AS supplier
  ON customer.c_nationkey = supplier.s_nationkey
