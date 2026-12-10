WITH _t1 AS (
  SELECT
    co_name
  FROM main.COUNTRIES
  WHERE
    NOT co_name LIKE '%C%'
), _t2 AS (
  SELECT
    pr_name
  FROM main.PRODUCTS
  WHERE
    pr_name = 'AmethystCopper-I'
), _t4 AS (
  SELECT
    pr_name,
    pr_release
  FROM main.PRODUCTS
  WHERE
    pr_name = 'AmethystCopper-I'
), _s1 AS (
  SELECT
    ca_dt
  FROM main.CALENDAR
), _s3 AS (
  SELECT DISTINCT
    STR_TO_DATE(CONCAT(YEAR(CAST(_s1.ca_dt AS DATETIME)), ' 1 1'), '%Y %c %e') AS start_of_year
  FROM _t4 AS _t4
  JOIN _s1 AS _s1
    ON _s1.ca_dt < DATE_ADD(CAST(_t4.pr_release AS DATETIME), INTERVAL '2' YEAR)
    AND _s1.ca_dt >= _t4.pr_release
), _s9 AS (
  SELECT DISTINCT
    STR_TO_DATE(CONCAT(YEAR(CAST(_s7.ca_dt AS DATETIME)), ' 1 1'), '%Y %c %e') AS start_of_year
  FROM _t4 AS _t9
  JOIN _s1 AS _s7
    ON _s7.ca_dt < DATE_ADD(CAST(_t9.pr_release AS DATETIME), INTERVAL '2' YEAR)
    AND _s7.ca_dt >= _t9.pr_release
), _s15 AS (
  SELECT
    _s13.ca_dt
  FROM _t4 AS _t10
  JOIN _s1 AS _s13
    ON _s13.ca_dt < DATE_ADD(CAST(_t10.pr_release AS DATETIME), INTERVAL '2' YEAR)
    AND _s13.ca_dt >= _t10.pr_release
), _s23 AS (
  SELECT
    _t6.co_name,
    _s9.start_of_year,
    COUNT(*) AS n_rows
  FROM _t1 AS _t6
  CROSS JOIN _t2 AS _t7
  CROSS JOIN _s9 AS _s9
  JOIN _s15 AS _s15
    ON _s9.start_of_year = STR_TO_DATE(CONCAT(YEAR(CAST(_s15.ca_dt AS DATETIME)), ' 1 1'), '%Y %c %e')
  JOIN main.DEVICES AS DEVICES
    ON _s15.ca_dt = CAST(CAST(DEVICES.de_purchase_ts AS DATETIME) AS DATE)
  JOIN main.PRODUCTS AS PRODUCTS
    ON DEVICES.de_product_id = PRODUCTS.pr_id AND PRODUCTS.pr_name = 'AmethystCopper-I'
  JOIN main.COUNTRIES AS COUNTRIES
    ON COUNTRIES.co_id = DEVICES.de_purchase_country_id
    AND COUNTRIES.co_name = _t6.co_name
  GROUP BY
    1,
    2
)
SELECT
  _t1.co_name COLLATE utf8mb4_bin AS country_name,
  _s3.start_of_year,
  COALESCE(_s23.n_rows, 0) AS n_purchases
FROM _t1 AS _t1
CROSS JOIN _t2 AS _t2
CROSS JOIN _s3 AS _s3
LEFT JOIN _s23 AS _s23
  ON _s23.co_name = _t1.co_name AND _s23.start_of_year = _s3.start_of_year
ORDER BY
  1,
  2
