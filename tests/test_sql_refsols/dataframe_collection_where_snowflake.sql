WITH _s2 AS (
  SELECT
    s_acctbal,
    s_nationkey
  FROM snowflake_sample_data.tpch_sf1.supplier
), _s0 AS (
  SELECT
    n_nationkey,
    n_regionkey
  FROM snowflake_sample_data.tpch_sf1.nation
), _s1 AS (
  SELECT
    r_name,
    r_regionkey
  FROM snowflake_sample_data.tpch_sf1.region
), _s5 AS (
  SELECT
    _s1.r_name,
    _s2.s_acctbal
  FROM _s2 AS _s2
  JOIN _s0 AS _s0
    ON _s0.n_nationkey = _s2.s_nationkey
  JOIN _s1 AS _s1
    ON _s0.n_regionkey = _s1.r_regionkey
), _s12 AS (
  SELECT DISTINCT
    _s5.r_name
  FROM (VALUES
    ('AFRICA', 5000.32),
    ('AMERICA', 8000.0),
    ('ASIA', 4600.32),
    ('EUROPE', 6400.5),
    ('MIDDLE EAST', 8999.99)) AS thresholds_collection(region_name, min_account_balance)
  JOIN _s5 AS _s5
    ON _s5.r_name = thresholds_collection.region_name
    AND _s5.s_acctbal > thresholds_collection.min_account_balance
), _s11 AS (
  SELECT
    _s7.r_name,
    _s8.s_acctbal
  FROM _s2 AS _s8
  JOIN _s0 AS _s6
    ON _s6.n_nationkey = _s8.s_nationkey
  JOIN _s1 AS _s7
    ON _s6.n_regionkey = _s7.r_regionkey
), _s13 AS (
  SELECT
    _s11.r_name,
    COUNT(*) AS n_rows
  FROM (VALUES
    ('AFRICA', 5000.32),
    ('AMERICA', 8000.0),
    ('ASIA', 4600.32),
    ('EUROPE', 6400.5),
    ('MIDDLE EAST', 8999.99)) AS thresholds_collection_2(region_name, min_account_balance)
  JOIN _s11 AS _s11
    ON _s11.r_name = thresholds_collection_2.region_name
    AND _s11.s_acctbal > thresholds_collection_2.min_account_balance
  GROUP BY
    1
)
SELECT
  _s12.r_name AS sup_region_name,
  _s13.n_rows AS n_suppliers
FROM _s12 AS _s12
JOIN _s13 AS _s13
  ON _s12.r_name = _s13.r_name
