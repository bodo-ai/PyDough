WITH _t0 AS (
  SELECT
    sales.car_id,
    SUM(sales.sale_price) AS sum_sale_price
  FROM main.sales AS sales
  JOIN main.salespersons AS salespersons
    ON sales.salesperson_id = salespersons._id AND salespersons.first_name = 'John'
  GROUP BY
    1
)
SELECT
  car_id AS _id,
  sum_sale_price AS total
FROM _t0
WHERE
  NOT sum_sale_price IS NULL AND sum_sale_price > 0
