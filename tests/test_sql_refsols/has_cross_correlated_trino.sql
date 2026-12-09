SELECT
  COUNT(DISTINCT supplier.s_suppkey) AS n
FROM postgres.tpch.customer AS customer
JOIN mongo.tpch.supplier AS supplier
  ON customer.c_nationkey = supplier.s_nationkey
