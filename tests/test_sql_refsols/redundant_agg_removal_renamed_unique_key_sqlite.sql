SELECT
  car_id AS _id,
  MIN(_id) AS min_sale_id,
  car_id AS min_car_id
FROM main.sales
GROUP BY
  1
ORDER BY
  1
