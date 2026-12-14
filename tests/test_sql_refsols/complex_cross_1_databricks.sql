WITH _t0 AS (
  SELECT
    r_name,
    r_regionkey
  FROM tpch_s3_pq.tpch_sf1.region
), _s0 AS (
  SELECT
    r_name,
    SUM(r_regionkey) OVER (ORDER BY r_regionkey NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lsum
  FROM _t0
), _s1 AS (
  SELECT
    r_name,
    SUM(r_regionkey) OVER (ORDER BY r_regionkey NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rsum
  FROM _t0
)
SELECT
  _s0.r_name AS lname,
  _s1.r_name AS rname,
  _s0.lsum,
  _s1.rsum
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
