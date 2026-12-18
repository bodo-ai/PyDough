WITH _t0 AS (
  SELECT
    c_acctbal,
    c_custkey
  FROM snowflake_sample_data.tpch_sf1.customer
), _s0 AS (
  SELECT
    c_custkey
  FROM _t0
  ORDER BY
    c_acctbal NULLS FIRST,
    1 NULLS FIRST
  LIMIT 3
), _s1 AS (
  SELECT
    c_custkey
  FROM _t0
  ORDER BY
    c_acctbal DESC NULLS LAST,
    1 NULLS FIRST
  LIMIT 3
)
SELECT
  _s0.c_custkey AS lkey,
  _s1.c_custkey AS rkey
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
