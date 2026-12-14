WITH _t0 AS (
  SELECT
    c_acctbal,
    c_custkey
  FROM tpch_s3_pq.tpch_sf1.customer
), _s0 AS (
  SELECT
    c_custkey
  FROM _t0
  ORDER BY
    c_acctbal,
    1
  LIMIT 3
), _s1 AS (
  SELECT
    c_custkey
  FROM _t0
  ORDER BY
    c_acctbal DESC,
    1
  LIMIT 3
)
SELECT
  _s0.c_custkey AS lkey,
  _s1.c_custkey AS rkey
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
