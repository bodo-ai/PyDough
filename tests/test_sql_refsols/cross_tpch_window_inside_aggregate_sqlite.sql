WITH _t4 AS (
  SELECT
    SUM(o_totalprice) OVER () AS t
  FROM tpch.orders
  WHERE
    o_custkey <= 2
), _s1 AS (
  SELECT
    SUM(t) AS sum_t
  FROM _t4
), _s3 AS (
  SELECT
    SUM(_s1.sum_t) AS sum_sum_t
  FROM tpch.region AS region
  CROSS JOIN _s1 AS _s1
  WHERE
    region.r_regionkey <= 1
)
SELECT
  customer.c_custkey AS k,
  COALESCE(_s3.sum_sum_t, 0) AS total
FROM tpch.customer AS customer
CROSS JOIN _s3 AS _s3
WHERE
  customer.c_custkey <= 2
