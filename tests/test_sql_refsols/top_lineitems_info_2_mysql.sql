WITH _s1 AS (
  SELECT
    ps_partkey,
    ps_suppkey
  FROM tpch.PARTSUPP
), _s7 AS (
  SELECT
    LINEITEM.l_linenumber,
    LINEITEM.l_orderkey,
    LINEITEM.l_partkey,
    LINEITEM.l_suppkey,
    SUPPLIER.s_nationkey
  FROM tpch.SUPPLIER AS SUPPLIER
  JOIN _s1 AS _s3
    ON SUPPLIER.s_suppkey = _s3.ps_suppkey
  JOIN tpch.LINEITEM AS LINEITEM
    ON LINEITEM.l_partkey = _s3.ps_partkey AND LINEITEM.l_suppkey = _s3.ps_suppkey
)
SELECT
  _s7.l_orderkey AS order_key,
  _s7.l_linenumber AS line_number,
  PART.p_size AS part_size,
  _s7.s_nationkey AS supplier_nation
FROM tpch.PART AS PART
JOIN _s1 AS _s1
  ON PART.p_partkey = _s1.ps_partkey
JOIN _s7 AS _s7
  ON PART.p_partkey = _s7.l_partkey AND _s1.ps_suppkey = _s7.l_suppkey
ORDER BY
  1,
  2
LIMIT 7
