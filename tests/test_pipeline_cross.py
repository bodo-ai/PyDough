"""Relational, SQL and execution regression tests for CROSS on TPC-H."""

from collections.abc import Callable

import pandas as pd
import pytest

import tests.test_pydough_functions.cross_test_functions as queries
from pydough import to_df
from pydough.configs import PyDoughSession
from pydough.database_connectors import DatabaseContext, DatabaseDialect
from pydough.unqualified import UnqualifiedNode
from tests.test_pydough_functions.cross_outputs import (
    CROSS_TOTAL,
    CUSTOMER_KEYS,
    CUSTOMER_TOTALS,
    FILTERED_RUNNING_ROWS,
    MULTI_COLUMNS,
    MULTI_ROWS,
    NATION_KEYS,
    NATION_ORDERS,
    NEIGHBOR_COLUMNS,
    NEIGHBOR_ROWS,
    ORDER_IDS,
    ORDERS,
    OUTER_TOTAL,
    REGION_KEYS,
    RHS_TOTAL,
    RUNNING_COLUMNS,
    RUNNING_ROWS,
)

from .testing_utilities import (
    PyDoughPandasTest,
    graph_fetcher,
    transform_and_exec_pydough,
)


def cross_case(
    query: Callable[[], UnqualifiedNode], expected: Callable[[], pd.DataFrame]
):
    """Register a query and its expected frame under the existing snapshot name."""
    name = "cross_tpch_" + query.__name__.removeprefix("cross_")
    return pytest.param(
        PyDoughPandasTest(query, "TPCH", expected, name, fix_column_names=False),
        id=name,
    )


@pytest.fixture(
    params=[
        cross_case(
            queries.cross_top,
            lambda: pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_crossed,
            lambda: pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_reversed_crossed,
            lambda: pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_top2,
            lambda: pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_crossed2,
            lambda: pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_top_neighbors,
            lambda: pd.DataFrame(NEIGHBOR_ROWS, columns=NEIGHBOR_COLUMNS),
        ),
        cross_case(
            queries.cross_crossed_neighbors,
            lambda: pd.DataFrame(NEIGHBOR_ROWS, columns=NEIGHBOR_COLUMNS),
        ),
        cross_case(
            queries.cross_unfiltered_neighbors,
            lambda: pd.DataFrame(
                [(k, *row) for k in CUSTOMER_KEYS for row in NEIGHBOR_ROWS],
                columns=["k", *NEIGHBOR_COLUMNS],
            ),
        ),
        cross_case(
            queries.cross_post_cross_window,
            lambda: pd.DataFrame(
                [
                    (k, c, oid, CROSS_TOTAL)
                    for k in CUSTOMER_KEYS
                    for c, oid, *_ in ORDERS
                ],
                columns=["k", "c", "oid", "cross_total"],
            ),
        ),
        cross_case(
            queries.cross_filtered_top,
            lambda: pd.DataFrame(FILTERED_RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_filtered_crossed,
            lambda: pd.DataFrame(FILTERED_RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_mixed_windows,
            lambda: pd.DataFrame(
                [(k, *row, CROSS_TOTAL) for k in CUSTOMER_KEYS for row in RUNNING_ROWS],
                columns=["k", *RUNNING_COLUMNS, "cross_total"],
            ),
        ),
        cross_case(
            queries.cross_top_multi,
            lambda: pd.DataFrame(MULTI_ROWS, columns=MULTI_COLUMNS),
        ),
        cross_case(
            queries.cross_crossed_multi,
            lambda: pd.DataFrame(MULTI_ROWS, columns=MULTI_COLUMNS),
        ),
        cross_case(
            queries.cross_nested_partition_windows,
            lambda: pd.DataFrame(
                [
                    (r, k, *row, CROSS_TOTAL, OUTER_TOTAL)
                    for r in REGION_KEYS
                    for k in CUSTOMER_KEYS
                    for row in RUNNING_ROWS
                ],
                columns=["r", "k", *RUNNING_COLUMNS, "inner_total", "outer_total"],
            ),
        ),
        cross_case(
            queries.cross_without_windows,
            lambda: pd.DataFrame(
                [
                    (k, c, oid, amount)
                    for k in CUSTOMER_KEYS
                    for c, oid, amount, *_ in ORDERS
                ],
                columns=["k", "c", "oid", "amount"],
            ),
        ),
        cross_case(
            queries.cross_correlated_partition_source,
            lambda: pd.DataFrame(
                [(1, *row) for row in FILTERED_RUNNING_ROWS]
                + [(2, 2, 1071617, 221397.35), (2, 2, 3986496, 534089.57)],
                columns=["k", *RUNNING_COLUMNS],
            ),
        ),
        cross_case(
            queries.cross_rhs_window_no_per,
            lambda: pd.DataFrame(
                [
                    (k, oid, rank, RHS_TOTAL)
                    for k in CUSTOMER_KEYS
                    for rank, oid in enumerate(ORDER_IDS, start=1)
                ],
                columns=["k", "oid", "r", "tot"],
            ),
        ),
        cross_case(
            queries.cross_rhs_window_per_nation,
            lambda: pd.DataFrame(
                [
                    (k, oid, total)
                    for k in CUSTOMER_KEYS
                    for total, order_ids in NATION_ORDERS
                    for oid in order_ids
                ],
                columns=["k", "oid", "s"],
            ),
        ),
        cross_case(
            queries.cross_rhs_window_per_customer,
            lambda: pd.DataFrame(
                [
                    (nk, oid, CUSTOMER_TOTALS[c])
                    for nk in NATION_KEYS
                    for c, oid, *_ in ORDERS
                ],
                columns=["nk", "oid", "s"],
            ),
        ),
        cross_case(
            queries.cross_rhs_partition_aggregate,
            lambda: pd.DataFrame(
                [
                    (c, {1: 6, 2: 7}[c], oid, running)
                    for c, oid, running in RUNNING_ROWS
                ],
                columns=["c", "n", "oid", "running"],
            ),
        ),
        cross_case(
            queries.cross_rhs_lhs_filter_after_window,
            lambda: pd.DataFrame(
                [
                    (c, oid, running)
                    for c, oid, amount, running, *_ in ORDERS
                    if amount > 100000
                ],
                columns=RUNNING_COLUMNS,
            ),
        ),
        cross_case(
            queries.cross_rhs_lhs_filter_before_window,
            lambda: pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS),
        ),
        cross_case(
            queries.cross_filter_before_global_window,
            lambda: pd.DataFrame(
                [(c, oid, CUSTOMER_TOTALS[c]) for c, oid, *_ in ORDERS],
                columns=["k", "oid", "total"],
            ),
        ),
        cross_case(
            queries.cross_rhs_filter_after_global_window,
            lambda: pd.DataFrame(
                [(c, oid, RHS_TOTAL) for c, oid, *_ in ORDERS],
                columns=["k", "oid", "total"],
            ),
        ),
        cross_case(
            queries.cross_rhs_top_k_before_window,
            lambda: pd.DataFrame(
                [(k, oid, 107685.64) for k in CUSTOMER_KEYS for oid in ORDER_IDS[:2]],
                columns=["k", "oid", "tot"],
            ),
        ),
        cross_case(
            queries.cross_rhs_top_k_after_window,
            lambda: pd.DataFrame(
                [(k, oid, RHS_TOTAL) for k in CUSTOMER_KEYS for oid in ORDER_IDS[:2]],
                columns=["k", "oid", "tot"],
            ),
        ),
        cross_case(
            queries.cross_nested_global_windows,
            lambda: pd.DataFrame(
                [
                    (rk, k, oid, RHS_TOTAL, CROSS_TOTAL, OUTER_TOTAL)
                    for rk in REGION_KEYS
                    for k in CUSTOMER_KEYS
                    for oid in ORDER_IDS
                ],
                columns=["rk", "k", "oid", "t", "inner_total", "outer_total"],
            ),
        ),
        cross_case(
            queries.cross_lhs_has_multiple_levels,
            lambda: pd.DataFrame(
                [
                    (rk, k, oid, RHS_TOTAL)
                    for rk in REGION_KEYS
                    for k in CUSTOMER_KEYS
                    for oid in ORDER_IDS
                ],
                columns=["rk", "k", "oid", "t"],
            ),
        ),
        cross_case(
            queries.cross_window_inside_aggregate,
            lambda: pd.DataFrame(
                [(1, 42016944.84), (2, 42016944.84)], columns=["k", "total"]
            ),
        ),
        cross_case(
            queries.cross_window_in_rhs_child_subtree,
            lambda: pd.DataFrame(
                [
                    (nk, ck, total)
                    for nk in NATION_KEYS
                    for ck, total in [(1, 3526577.46), (2, 7197914.01)]
                ],
                columns=["nk", "ck", "total"],
            ),
        ),
        cross_case(
            queries.cross_explicit_per_after_join,
            lambda: pd.DataFrame(
                [
                    (k, c, oid, 2 * CUSTOMER_TOTALS[c])
                    for k in CUSTOMER_KEYS
                    for c, oid, *_ in ORDERS
                ],
                columns=["k", "c", "oid", "total"],
            ),
        ),
        cross_case(
            queries.cross_rhs_per_lhs_ancestor,
            lambda: pd.DataFrame(
                [
                    (1, nk, oid, 2 * len(ORDER_IDS), CROSS_TOTAL)
                    for nk in (1, 2)
                    for oid in ORDER_IDS
                ],
                columns=["rk", "nk", "oid", "n", "total"],
            ),
        ),
        cross_case(
            queries.cross_nested_per_inner_lhs,
            lambda: pd.DataFrame(
                [
                    (rk, k, oid, RHS_TOTAL)
                    for rk in REGION_KEYS
                    for k in CUSTOMER_KEYS
                    for oid in ORDER_IDS
                ],
                columns=["rk", "k", "oid", "t"],
            ),
        ),
        cross_case(
            queries.cross_range_lhs,
            lambda: pd.DataFrame(
                [
                    (i, oid, rank, RHS_TOTAL)
                    for i in (0, 1)
                    for rank, oid in enumerate(ORDER_IDS, start=1)
                ],
                columns=["i", "oid", "r", "tot"],
            ),
        ),
        # #631: both input identities and pre-CROSS aggregate values.
        cross_case(
            queries.cross_rhs_child_count,
            lambda: pd.DataFrame(
                [(nk, ck, n) for nk in NATION_KEYS for ck, n in [(1, 6), (2, 7)]],
                columns=["nk", "ck", "n"],
            ),
        ),
        cross_case(
            queries.cross_rhs_child_sum,
            lambda: pd.DataFrame(
                [
                    (nk, ck, CUSTOMER_TOTALS[ck])
                    for nk in NATION_KEYS
                    for ck in CUSTOMER_KEYS
                ],
                columns=["nk", "ck", "total"],
            ),
        ),
        # #632: child window and TOP_K must run before the parent join.
        cross_case(
            queries.cross_rhs_child_global_window,
            lambda: pd.DataFrame(
                [
                    (nk, ck, RHS_TOTAL * n)
                    for nk in NATION_KEYS
                    for ck, n in [(1, 6), (2, 7)]
                ],
                columns=["nk", "ck", "total"],
            ),
        ),
        cross_case(
            queries.cross_rhs_child_top_k,
            lambda: pd.DataFrame(
                [
                    (k, nk, total)
                    for k in CUSTOMER_KEYS
                    for nk, total in [(0, 0.0), (1, 7498.12)]
                ],
                columns=["k", "nk", "top_total"],
            ),
        ),
        cross_case(
            queries.cross_range_rhs_window,
            lambda: pd.DataFrame(
                [
                    (k, i, i, running)
                    for k in CUSTOMER_KEYS
                    for i, running in [(1, 1), (2, 3), (3, 6)]
                ],
                columns=["k", "i", "rank", "running"],
            ),
        ),
        cross_case(
            queries.cross_overwritten_rhs_property,
            lambda: pd.DataFrame(
                [
                    (k, oid, amount + 100)
                    for k in CUSTOMER_KEYS
                    for _, oid, amount, *_ in ORDERS
                ],
                columns=["k", "oid", "amount"],
            ),
        ),
        cross_case(
            queries.cross_empty_lhs,
            lambda: pd.DataFrame(columns=["k", "oid"]),
        ),
        cross_case(
            queries.cross_empty_rhs,
            lambda: pd.DataFrame(columns=["k", "oid"]),
        ),
    ],
)
def cross_pipeline_test_data(request: pytest.FixtureRequest) -> PyDoughPandasTest:
    return request.param


def test_pipeline_until_relational_tpch_cross(
    cross_pipeline_test_data: PyDoughPandasTest,
    get_sample_graph: graph_fetcher,
    get_plan_test_filename: Callable[[str], str],
    update_tests: bool,
) -> None:
    """Compare the relational plan with the checked-in reference."""
    file_path = get_plan_test_filename(cross_pipeline_test_data.test_name)
    cross_pipeline_test_data.run_relational_test(
        get_sample_graph, file_path, update_tests
    )


def test_pipeline_until_sql_tpch_cross_sqlite(
    cross_pipeline_test_data: PyDoughPandasTest,
    get_sample_graph: graph_fetcher,
    empty_sqlite_tpch_session: PyDoughSession,
    get_sql_test_filename: Callable[[str, DatabaseDialect], str],
    update_tests: bool,
) -> None:
    """Compare generated SQLite SQL with the checked-in snapshot."""
    database = empty_sqlite_tpch_session.database
    file_path = get_sql_test_filename(
        cross_pipeline_test_data.test_name, database.dialect
    )
    cross_pipeline_test_data.run_sql_test(
        get_sample_graph, file_path, update_tests, database
    )


@pytest.mark.execute
def test_pipeline_e2e_tpch_cross_sqlite(
    cross_pipeline_test_data: PyDoughPandasTest,
    get_sample_graph: graph_fetcher,
    sqlite_tpch_db_context: DatabaseContext,
) -> None:
    """Compare execution results with the case's expected DataFrame."""
    cross_pipeline_test_data.run_e2e_test(
        get_sample_graph, sqlite_tpch_db_context, rtol=1e-9, atol=0.01
    )


@pytest.mark.execute
@pytest.mark.parametrize(
    "top, crossed",
    [
        pytest.param(queries.cross_top, queries.cross_crossed, id="crossed"),
        pytest.param(queries.cross_top, queries.cross_reversed_crossed, id="reversed"),
        pytest.param(queries.cross_top2, queries.cross_crossed2, id="crossed2"),
        pytest.param(
            queries.cross_top_neighbors, queries.cross_crossed_neighbors, id="neighbors"
        ),
        pytest.param(
            queries.cross_filtered_top, queries.cross_filtered_crossed, id="filtered"
        ),
        pytest.param(queries.cross_top_multi, queries.cross_crossed_multi, id="multi"),
    ],
)
def test_pipeline_e2e_cross_tpch_matches_standalone_sqlite(
    top: Callable[[], UnqualifiedNode],
    crossed: Callable[[], UnqualifiedNode],
    get_sample_graph: graph_fetcher,
    sqlite_tpch_db_context: DatabaseContext,
) -> None:
    """Check that adding CROSS and matching the customer preserves window values."""
    graph = get_sample_graph("TPCH")
    session = PyDoughSession()
    session.metadata = graph
    session.database = sqlite_tpch_db_context

    def execute(query: Callable[[], UnqualifiedNode]) -> pd.DataFrame:
        node = transform_and_exec_pydough(query, graph, None, session=session)
        result = to_df(node, session=session)
        return result.sort_values(["c", "oid"]).reset_index(drop=True)

    pd.testing.assert_frame_equal(execute(crossed), execute(top), rtol=1e-9, atol=0.01)
