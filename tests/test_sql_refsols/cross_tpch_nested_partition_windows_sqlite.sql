WITH _s1 AS (
  SELECT
    o_custkey,
    o_orderkey,
    o_totalprice,
    SUM(o_totalprice) OVER (
      PARTITION BY o_custkey
      ORDER BY o_orderkey
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running
  FROM tpch.orders
  WHERE
    o_custkey <= 2
), _s3 AS (
  SELECT
    customer.c_custkey,
    _s1.o_custkey,
    _s1.o_orderkey,
    _s1.o_totalprice,
    _s1.running,
    SUM(_s1.o_totalprice) OVER () AS inner_total
  FROM tpch.customer AS customer
  CROSS JOIN _s1 AS _s1
  WHERE
    customer.c_custkey <= 2
)
SELECT
  region.r_regionkey AS r,
  _s3.c_custkey AS k,
  _s3.o_custkey AS c,
  _s3.o_orderkey AS oid,
  _s3.running,
  _s3.inner_total,
  SUM(_s3.o_totalprice) OVER () AS outer_total
FROM tpch.region AS region
CROSS JOIN _s3 AS _s3
WHERE
  region.r_regionkey <= 1
