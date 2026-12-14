"""
TODO
"""

from collections.abc import Callable

import pytest

from tests.relational_testing_utilities import PyDoughRelOptTest


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({n:n_name,c:c_count},[],None)
 AGGREGATE({n_name},{c_count={COUNT()}})
  JOIN(n_nationkey==c_nationkey,INNER,PA,SA)
   SCAN(NATION,{n_nationkey, n_name}})
   SCAN(CUSTOMER,{c_nationkey}})
            """,
                ["Agg Split"],
                "simple_aggregate_join-split",
            ),
            id="simple_aggregate_join-split",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({n:n_name,c:c_count},[],None)
 AGGREGATE({n_name},{c_count={COUNT()}})
  JOIN(n_nationkey==c_nationkey,INNER,PA,SA)
   SCAN(NATION,{n_nationkey, n_name}})
   SCAN(CUSTOMER,{c_nationkey}})
            """,
                None,
                "simple_aggregate_join-all",
            ),
            id="simple_aggregate_join-all",
        ),
    ]
)
def tpch_relational_rewrite_tests(request):
    return request.param


def test_relational_rewrites(
    tpch_relational_rewrite_tests: PyDoughRelOptTest,
    get_plan_test_filename: Callable[[str], str],
    update_tests: bool,
):
    """
    TODO
    """
    file_path: str = get_plan_test_filename(tpch_relational_rewrite_tests.test_name)
    tpch_relational_rewrite_tests.run_test(file_path, update_tests)
