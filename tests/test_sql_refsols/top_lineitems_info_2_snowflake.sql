WITH _s1 AS (
  SELECT
    ps_partkey,
    ps_suppkey
  FROM snowflake_sample_data.tpch_sf1.partsupp
), _s7 AS (
  SELECT
    lineitem.l_linenumber,
    lineitem.l_orderkey,
    lineitem.l_partkey,
    lineitem.l_suppkey,
    supplier.s_nationkey
  FROM snowflake_sample_data.tpch_sf1.supplier AS supplier
  JOIN _s1 AS _s3
    ON _s3.ps_suppkey = supplier.s_suppkey
  JOIN snowflake_sample_data.tpch_sf1.lineitem AS lineitem
    ON _s3.ps_partkey = lineitem.l_partkey AND _s3.ps_suppkey = lineitem.l_suppkey
)
SELECT
  _s7.l_orderkey AS order_key,
  _s7.l_linenumber AS line_number,
  part.p_size AS part_size,
  _s7.s_nationkey AS supplier_nation
FROM snowflake_sample_data.tpch_sf1.part AS part
JOIN _s1 AS _s1
  ON _s1.ps_partkey = part.p_partkey
JOIN _s7 AS _s7
  ON _s1.ps_suppkey = _s7.l_suppkey AND _s7.l_partkey = part.p_partkey
ORDER BY
  1 NULLS FIRST,
  2 NULLS FIRST
LIMIT 7
