SELECT
  sales.car_id AS _id,
  COUNT(sales._id) AS n
FROM main.sales AS sales
JOIN main.cars AS cars
  ON cars._id = sales.car_id AND cars.make = 'Toyota'
GROUP BY
  1
