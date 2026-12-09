WITH _t1 AS (
  SELECT
    SUM(o_totalprice) AS sum_o_totalprice
  FROM tpch_s3_pq.tpch_sf1.orders
  WHERE
    EXTRACT(YEAR FROM CAST(o_orderdate AS TIMESTAMP)) = 1995
  GROUP BY
    o_custkey
), _s0 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM _t1
  WHERE
    NOT sum_o_totalprice IS NULL AND sum_o_totalprice > 100000
), _t5 AS (
  SELECT
    SUM(o_totalprice) AS sum_o_totalprice
  FROM tpch_s3_pq.tpch_sf1.orders
  WHERE
    EXTRACT(YEAR FROM CAST(o_orderdate AS TIMESTAMP)) = 1996
  GROUP BY
    o_custkey
), _s1 AS (
  SELECT
    COUNT(*) AS n_rows
  FROM _t5
  WHERE
    NOT sum_o_totalprice IS NULL AND sum_o_totalprice > 100000
)
SELECT
  _s0.n_rows AS count_1995,
  _s1.n_rows AS count_1996
FROM _s0 AS _s0
CROSS JOIN _s1 AS _s1
