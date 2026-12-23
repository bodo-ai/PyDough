WITH _t2 AS (
  SELECT
    doc_id
  FROM main.treatments
), _s0 AS (
  SELECT
    doc_id,
    COUNT(*) AS n_rows
  FROM _t2
  GROUP BY
    1
), _s1 AS (
  SELECT
    doc_id,
    first_name,
    last_name
  FROM main.doctors
), _s4 AS (
  SELECT
    CASE
      WHEN '-' IS NULL OR _s1.first_name IS NULL OR _s1.last_name IS NULL
      THEN NULL
      ELSE CONCAT_WS('-', _s1.first_name, _s1.last_name)
    END AS treatment_id,
    SUM(_s0.n_rows) AS sum_n_rows
  FROM _s0 AS _s0
  JOIN _s1 AS _s1
    ON _s0.doc_id = _s1.doc_id
  GROUP BY
    1
), _s5 AS (
  SELECT
    CASE
      WHEN '-' IS NULL OR _s3.first_name IS NULL OR _s3.last_name IS NULL
      THEN NULL
      ELSE CONCAT_WS('-', _s3.first_name, _s3.last_name)
    END AS treatment_id,
    COUNT(DISTINCT _s2.doc_id) AS ndistinct_doc_id
  FROM _t2 AS _s2
  JOIN _s1 AS _s3
    ON _s2.doc_id = _s3.doc_id
  GROUP BY
    1
)
SELECT
  _s4.treatment_id,
  _s4.sum_n_rows AS n,
  _s5.ndistinct_doc_id AS d
FROM _s4 AS _s4
JOIN _s5 AS _s5
  ON _s4.treatment_id = _s5.treatment_id
ORDER BY
  1 NULLS FIRST
LIMIT 3
