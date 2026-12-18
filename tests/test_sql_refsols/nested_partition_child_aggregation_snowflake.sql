WITH _t1 AS (
  SELECT DISTINCT
    o_orderdate
  FROM snowflake_sample_data.tpch_sf1.orders
), _s0 AS (
  SELECT DISTINCT
    YEAR(CAST(o_orderdate AS TIMESTAMP)) AS year_o_orderdate
  FROM _t1
), _t2 AS (
  SELECT
    o_orderdate
  FROM snowflake_sample_data.tpch_sf1.orders
), _s1 AS (
  SELECT
    YEAR(CAST(o_orderdate AS TIMESTAMP)) AS year_o_orderdate,
    COUNT(*) AS n_rows
  FROM _t2
  GROUP BY
    1
), _s5 AS (
  SELECT
    o_orderdate,
    COUNT(*) AS n_rows
  FROM _t2
  GROUP BY
    1
)
SELECT
  _s3.o_orderdate AS order_date,
  (
    100.0 * _s5.n_rows
  ) / _s1.n_rows AS pct_of_year
FROM _s0 AS _s0
JOIN _s1 AS _s1
  ON _s0.year_o_orderdate = _s1.year_o_orderdate
JOIN _t1 AS _s3
  ON _s0.year_o_orderdate = YEAR(CAST(_s3.o_orderdate AS TIMESTAMP))
JOIN _s5 AS _s5
  ON _s3.o_orderdate = _s5.o_orderdate
ORDER BY
  2 DESC NULLS LAST,
  1 NULLS FIRST
LIMIT 3
