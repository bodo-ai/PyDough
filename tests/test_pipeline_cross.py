"""SQL generation and execution tests for CROSS window scope on SQLite TPC-H."""

from collections.abc import Callable

import pytest

import tests.test_pydough_functions.cross_test_functions as queries
from pydough.database_connectors import DatabaseContext, DatabaseDialect
from tests.test_pydough_functions.cross_outputs import (
    cross_tpch_empty_lhs_output,
    cross_tpch_explicit_per_after_join_output,
    cross_tpch_filter_after_rhs_window_output,
    cross_tpch_filtered_product_partition_output,
    cross_tpch_filtered_running_output,
    cross_tpch_mixed_windows_output,
    cross_tpch_multi_output,
    cross_tpch_neighbor_output,
    cross_tpch_nested_global_windows_output,
    cross_tpch_nested_partition_windows_output,
    cross_tpch_nested_per_inner_lhs_output,
    cross_tpch_overwritten_rhs_column_output,
    cross_tpch_overwritten_rhs_property_output,
    cross_tpch_post_cross_window_output,
    cross_tpch_post_cross_window_per_lhs_ancestor_output,
    cross_tpch_range_lhs_output,
    cross_tpch_range_rhs_window_output,
    cross_tpch_rhs_child_count_output,
    cross_tpch_rhs_child_global_window_output,
    cross_tpch_rhs_child_sum_output,
    cross_tpch_rhs_child_top_k_output,
    cross_tpch_rhs_filter_after_global_window_output,
    cross_tpch_rhs_partition_aggregate_output,
    cross_tpch_rhs_top_k_after_window_output,
    cross_tpch_rhs_top_k_before_window_output,
    cross_tpch_rhs_window_no_per_output,
    cross_tpch_rhs_window_per_customer_output,
    cross_tpch_rhs_window_per_nation_output,
    cross_tpch_running_output,
    cross_tpch_table_scan_child_aggregation_output,
    cross_tpch_total_window_per_lhs_after_filter_output,
    cross_tpch_unfiltered_neighbors_output,
    cross_tpch_window_in_rhs_child_subtree_output,
    cross_tpch_window_inside_aggregate_output,
    cross_tpch_without_windows_output,
)

from .testing_utilities import (
    PyDoughMatchOutputTest,
    PyDoughPandasTest,
    graph_fetcher,
)


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_top,
                "TPCH",
                cross_tpch_running_output,
                "cross_tpch_top",
            ),
            id="cross_tpch_top",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_crossed,
                "TPCH",
                cross_tpch_running_output,
                "cross_tpch_crossed",
            ),
            id="cross_tpch_crossed",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_reversed_crossed,
                "TPCH",
                cross_tpch_running_output,
                "cross_tpch_reversed_crossed",
            ),
            id="cross_tpch_reversed_crossed",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_top2,
                "TPCH",
                cross_tpch_running_output,
                "cross_tpch_top2",
            ),
            id="cross_tpch_top2",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_crossed2,
                "TPCH",
                cross_tpch_running_output,
                "cross_tpch_crossed2",
            ),
            id="cross_tpch_crossed2",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_top_neighbors,
                "TPCH",
                cross_tpch_neighbor_output,
                "cross_tpch_top_neighbors",
            ),
            id="cross_tpch_top_neighbors",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_crossed_neighbors,
                "TPCH",
                cross_tpch_neighbor_output,
                "cross_tpch_crossed_neighbors",
            ),
            id="cross_tpch_crossed_neighbors",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_unfiltered_neighbors,
                "TPCH",
                cross_tpch_unfiltered_neighbors_output,
                "cross_tpch_unfiltered_neighbors",
            ),
            id="cross_tpch_unfiltered_neighbors",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_post_cross_window,
                "TPCH",
                cross_tpch_post_cross_window_output,
                "cross_tpch_post_cross_window",
            ),
            id="cross_tpch_post_cross_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_filtered_top,
                "TPCH",
                cross_tpch_filtered_running_output,
                "cross_tpch_filtered_top",
            ),
            id="cross_tpch_filtered_top",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_filtered_crossed,
                "TPCH",
                cross_tpch_filtered_running_output,
                "cross_tpch_filtered_crossed",
            ),
            id="cross_tpch_filtered_crossed",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_mixed_windows,
                "TPCH",
                cross_tpch_mixed_windows_output,
                "cross_tpch_mixed_windows",
            ),
            id="cross_tpch_mixed_windows",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_top_multi,
                "TPCH",
                cross_tpch_multi_output,
                "cross_tpch_top_multi",
            ),
            id="cross_tpch_top_multi",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_crossed_multi,
                "TPCH",
                cross_tpch_multi_output,
                "cross_tpch_crossed_multi",
            ),
            id="cross_tpch_crossed_multi",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_table_scan_child_aggregation,
                "TPCH",
                cross_tpch_table_scan_child_aggregation_output,
                "cross_tpch_table_scan_child_aggregation",
            ),
            id="cross_tpch_table_scan_child_aggregation",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_nested_partition_windows,
                "TPCH",
                cross_tpch_nested_partition_windows_output,
                "cross_tpch_nested_partition_windows",
            ),
            id="cross_tpch_nested_partition_windows",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_without_windows,
                "TPCH",
                cross_tpch_without_windows_output,
                "cross_tpch_without_windows",
            ),
            id="cross_tpch_without_windows",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_filtered_product_partition,
                "TPCH",
                cross_tpch_filtered_product_partition_output,
                "cross_tpch_filtered_product_partition",
            ),
            id="cross_tpch_filtered_product_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_window_no_per,
                "TPCH",
                cross_tpch_rhs_window_no_per_output,
                "cross_tpch_rhs_window_no_per",
            ),
            id="cross_tpch_rhs_window_no_per",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_window_per_nation,
                "TPCH",
                cross_tpch_rhs_window_per_nation_output,
                "cross_tpch_rhs_window_per_nation",
            ),
            id="cross_tpch_rhs_window_per_nation",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_window_per_customer,
                "TPCH",
                cross_tpch_rhs_window_per_customer_output,
                "cross_tpch_rhs_window_per_customer",
            ),
            id="cross_tpch_rhs_window_per_customer",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_partition_aggregate,
                "TPCH",
                cross_tpch_rhs_partition_aggregate_output,
                "cross_tpch_rhs_partition_aggregate",
            ),
            id="cross_tpch_rhs_partition_aggregate",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_lhs_filter_after_rhs_window,
                "TPCH",
                cross_tpch_filter_after_rhs_window_output,
                "cross_tpch_rhs_lhs_filter_after_rhs_window",
            ),
            id="cross_tpch_rhs_lhs_filter_after_rhs_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_running_window_per_lhs_after_filter,
                "TPCH",
                cross_tpch_running_output,
                "cross_tpch_running_window_per_lhs_after_filter",
            ),
            id="cross_tpch_running_window_per_lhs_after_filter",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_total_window_per_lhs_after_filter,
                "TPCH",
                cross_tpch_total_window_per_lhs_after_filter_output,
                "cross_tpch_total_window_per_lhs_after_filter",
            ),
            id="cross_tpch_total_window_per_lhs_after_filter",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_filter_after_global_window,
                "TPCH",
                cross_tpch_rhs_filter_after_global_window_output,
                "cross_tpch_rhs_filter_after_global_window",
            ),
            id="cross_tpch_rhs_filter_after_global_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_top_k_before_window,
                "TPCH",
                cross_tpch_rhs_top_k_before_window_output,
                "cross_tpch_rhs_top_k_before_window",
            ),
            id="cross_tpch_rhs_top_k_before_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_top_k_after_window,
                "TPCH",
                cross_tpch_rhs_top_k_after_window_output,
                "cross_tpch_rhs_top_k_after_window",
            ),
            id="cross_tpch_rhs_top_k_after_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_nested_global_windows,
                "TPCH",
                cross_tpch_nested_global_windows_output,
                "cross_tpch_nested_global_windows",
            ),
            id="cross_tpch_nested_global_windows",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_lhs_has_multiple_levels,
                "TPCH",
                cross_tpch_nested_per_inner_lhs_output,
                "cross_tpch_lhs_has_multiple_levels",
            ),
            id="cross_tpch_lhs_has_multiple_levels",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_window_inside_aggregate,
                "TPCH",
                cross_tpch_window_inside_aggregate_output,
                "cross_tpch_window_inside_aggregate",
            ),
            id="cross_tpch_window_inside_aggregate",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_window_in_rhs_child_subtree,
                "TPCH",
                cross_tpch_window_in_rhs_child_subtree_output,
                "cross_tpch_window_in_rhs_child_subtree",
            ),
            id="cross_tpch_window_in_rhs_child_subtree",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_explicit_per_after_join,
                "TPCH",
                cross_tpch_explicit_per_after_join_output,
                "cross_tpch_explicit_per_after_join",
            ),
            id="cross_tpch_explicit_per_after_join",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_post_cross_window_per_lhs_ancestor,
                "TPCH",
                cross_tpch_post_cross_window_per_lhs_ancestor_output,
                "cross_tpch_post_cross_window_per_lhs_ancestor",
            ),
            id="cross_tpch_post_cross_window_per_lhs_ancestor",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_nested_per_inner_lhs,
                "TPCH",
                cross_tpch_nested_per_inner_lhs_output,
                "cross_tpch_nested_per_inner_lhs",
            ),
            id="cross_tpch_nested_per_inner_lhs",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_range_lhs,
                "TPCH",
                cross_tpch_range_lhs_output,
                "cross_tpch_range_lhs",
            ),
            id="cross_tpch_range_lhs",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_child_count,
                "TPCH",
                cross_tpch_rhs_child_count_output,
                "cross_tpch_rhs_child_count",
            ),
            id="cross_tpch_rhs_child_count",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_child_sum,
                "TPCH",
                cross_tpch_rhs_child_sum_output,
                "cross_tpch_rhs_child_sum",
            ),
            id="cross_tpch_rhs_child_sum",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_child_global_window,
                "TPCH",
                cross_tpch_rhs_child_global_window_output,
                "cross_tpch_rhs_child_global_window",
            ),
            id="cross_tpch_rhs_child_global_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_rhs_child_top_k,
                "TPCH",
                cross_tpch_rhs_child_top_k_output,
                "cross_tpch_rhs_child_top_k",
            ),
            id="cross_tpch_rhs_child_top_k",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_range_rhs_window,
                "TPCH",
                cross_tpch_range_rhs_window_output,
                "cross_tpch_range_rhs_window",
            ),
            id="cross_tpch_range_rhs_window",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_overwritten_rhs_property,
                "TPCH",
                cross_tpch_overwritten_rhs_property_output,
                "cross_tpch_overwritten_rhs_property",
            ),
            id="cross_tpch_overwritten_rhs_property",
            marks=pytest.mark.skip("CROSS exports bypass RHS renamings"),
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_overwritten_rhs_column,
                "TPCH",
                cross_tpch_overwritten_rhs_column_output,
                "cross_tpch_overwritten_rhs_column",
            ),
            id="cross_tpch_overwritten_rhs_column",
            marks=pytest.mark.skip("CROSS exports bypass RHS renamings"),
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_empty_lhs,
                "TPCH",
                cross_tpch_empty_lhs_output,
                "cross_tpch_empty_lhs",
            ),
            id="cross_tpch_empty_lhs",
        ),
        pytest.param(
            PyDoughPandasTest(
                queries.cross_tpch_empty_rhs,
                "TPCH",
                cross_tpch_empty_lhs_output,
                "cross_tpch_empty_rhs",
            ),
            id="cross_tpch_empty_rhs",
        ),
    ],
)
def cross_pipeline_test_data(request: pytest.FixtureRequest) -> PyDoughPandasTest:
    return request.param


def test_pipeline_until_relational_cross(
    cross_pipeline_test_data: PyDoughPandasTest,
    get_sample_graph: graph_fetcher,
    sqlite_tpch_db_context: DatabaseContext,
    get_plan_test_filename: Callable[[str], str],
    update_tests: bool,
) -> None:
    """Compare generated relational plans with the checked-in snapshot."""
    file_path: str = get_plan_test_filename(cross_pipeline_test_data.test_name)
    cross_pipeline_test_data.run_relational_test(
        get_sample_graph, file_path, update_tests
    )


def test_pipeline_until_sql_cross(
    cross_pipeline_test_data: PyDoughPandasTest,
    get_sample_graph: graph_fetcher,
    sqlite_tpch_db_context: DatabaseContext,
    get_sql_test_filename: Callable[[str, DatabaseDialect], str],
    update_tests: bool,
) -> None:
    """Compare generated SQLite SQL with the checked-in snapshot."""
    file_path = get_sql_test_filename(
        cross_pipeline_test_data.test_name, sqlite_tpch_db_context.dialect
    )
    cross_pipeline_test_data.run_sql_test(
        get_sample_graph, file_path, update_tests, sqlite_tpch_db_context
    )


@pytest.mark.execute
def test_pipeline_e2e_cross(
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
    "test_data",
    [
        pytest.param(
            PyDoughMatchOutputTest(
                queries.cross_tpch_top, queries.cross_tpch_crossed, "TPCH"
            ),
            id="crossed",
        ),
        pytest.param(
            PyDoughMatchOutputTest(
                queries.cross_tpch_top, queries.cross_tpch_reversed_crossed, "TPCH"
            ),
            id="reversed",
        ),
        pytest.param(
            PyDoughMatchOutputTest(
                queries.cross_tpch_top2, queries.cross_tpch_crossed2, "TPCH"
            ),
            id="crossed2",
        ),
        pytest.param(
            PyDoughMatchOutputTest(
                queries.cross_tpch_top_neighbors,
                queries.cross_tpch_crossed_neighbors,
                "TPCH",
            ),
            id="neighbors",
        ),
        pytest.param(
            PyDoughMatchOutputTest(
                queries.cross_tpch_filtered_top,
                queries.cross_tpch_filtered_crossed,
                "TPCH",
            ),
            id="filtered",
        ),
        pytest.param(
            PyDoughMatchOutputTest(
                queries.cross_tpch_top_multi, queries.cross_tpch_crossed_multi, "TPCH"
            ),
            id="multi",
        ),
    ],
)
def test_cross_matches_standalone(
    test_data: PyDoughMatchOutputTest,
    get_sample_graph: graph_fetcher,
    sqlite_tpch_db_context: DatabaseContext,
) -> None:
    """
    Check that adding CROSS and matching the customer preserves window values.
    """
    test_data.run_matching_output_test(get_sample_graph, sqlite_tpch_db_context)
