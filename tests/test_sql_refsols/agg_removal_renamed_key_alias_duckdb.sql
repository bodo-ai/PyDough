WITH _s1 AS (
  SELECT
    COALESCE(SUM(CASE WHEN country = 'USA' THEN customerid ELSE NULL END), 0) AS sum_w,
    supportrepid
  FROM main.customer
  GROUP BY
    2
), _s3 AS (
  SELECT
    employee.reportsto,
    _s1.sum_w
  FROM main.employee AS employee
  LEFT JOIN _s1 AS _s1
    ON _s1.supportrepid = employee.employeeid
), _t1 AS (
  SELECT
    employee.employeeid,
    SUM(_s3.sum_w) AS sum_sum_w
  FROM main.employee AS employee
  LEFT JOIN _s3 AS _s3
    ON _s3.reportsto = employee.employeeid
  GROUP BY
    1
)
SELECT
  employeeid AS employee_id,
  COALESCE(ANY_VALUE(sum_sum_w), 0) AS t1
FROM _t1
GROUP BY
  1
ORDER BY
  1 NULLS FIRST
