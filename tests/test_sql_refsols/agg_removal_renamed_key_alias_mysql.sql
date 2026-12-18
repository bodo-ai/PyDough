WITH _s1 AS (
  SELECT
    COALESCE(SUM(CASE WHEN Country = 'USA' THEN CustomerId ELSE NULL END), 0) AS sum_w,
    SupportRepId
  FROM main.Customer
  GROUP BY
    2
), _s3 AS (
  SELECT
    Employee.ReportsTo,
    _s1.sum_w
  FROM main.Employee AS Employee
  LEFT JOIN _s1 AS _s1
    ON Employee.EmployeeId = _s1.SupportRepId
), _t1 AS (
  SELECT
    Employee.EmployeeId,
    SUM(_s3.sum_w) AS sum_sum_w
  FROM main.Employee AS Employee
  LEFT JOIN _s3 AS _s3
    ON Employee.EmployeeId = _s3.ReportsTo
  GROUP BY
    1
)
SELECT
  EmployeeId AS employee_id,
  COALESCE(ANY_VALUE(sum_sum_w), 0) AS t1
FROM _t1
GROUP BY
  1
ORDER BY
  1
