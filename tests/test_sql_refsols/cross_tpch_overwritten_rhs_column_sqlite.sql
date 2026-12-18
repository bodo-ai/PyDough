SELECT
  region.r_regionkey AS rk,
  nation.n_nationkey AS nk,
  LOWER(nation.n_name) AS name
FROM tpch.region AS region
JOIN tpch.nation AS nation
  ON nation.n_nationkey <= 2
WHERE
  region.r_regionkey <= 1
