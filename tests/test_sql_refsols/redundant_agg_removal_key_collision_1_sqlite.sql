SELECT
  sales.car_id AS _id,
  COUNT(sales._id) AS n
FROM main.sales AS sales
JOIN main.salespersons AS salespersons
  ON sales.salesperson_id = salespersons._id AND salespersons.first_name = 'John'
GROUP BY
  1
