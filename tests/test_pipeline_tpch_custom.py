"""
Integration tests for the PyDough workflow with custom questions on the TPC-H
dataset.
"""

import dataclasses
import logging
import re
import sys
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest

import pydough
from pydough import init_pydough_context, to_df
from pydough.configs import PyDoughConfigs
from pydough.database_connectors import DatabaseContext
from pydough.database_connectors.database_connector import DatabaseDialect
from pydough.errors import PyDoughException
from pydough.metadata import GraphMetadata
from pydough.unqualified import (
    UnqualifiedNode,
)
from tests.test_pydough_functions.bad_pydough_functions import (
    bad_cross_1,
    bad_cross_2,
    bad_cross_3,
    bad_cross_4,
    bad_cross_5,
    bad_cross_6,
    bad_cross_7,
    bad_cross_8,
    bad_cross_9,
    bad_cross_10,
    bad_cross_11,
    bad_cross_12,
    bad_name_1,
    bad_name_2,
    bad_name_3,
    bad_name_4,
    bad_name_5,
    bad_name_6,
    bad_name_7,
    bad_name_8,
    bad_name_9,
    bad_name_10,
    bad_name_11,
    bad_name_12,
    bad_name_13,
    bad_name_14,
    bad_name_15,
    bad_name_16,
    bad_name_17,
    bad_name_18,
    bad_name_19,
    bad_name_20,
    bad_name_21,
    bad_name_22,
    bad_name_23,
    bad_name_24,
    bad_name_25,
    bad_quantile_1,
    bad_quantile_2,
    bad_quantile_3,
    bad_quantile_4,
    bad_quantile_5,
    bad_quantile_6,
    bad_slice_1,
    bad_slice_2,
    bad_slice_3,
    bad_slice_4,
    bad_slice_5,
    bad_slice_6,
    bad_slice_7,
    bad_slice_8,
    bad_slice_9,
    bad_slice_10,
    bad_slice_11,
    bad_slice_12,
    bad_slice_13,
    bad_slice_14,
)
from tests.test_pydough_functions.simple_pydough_functions import (
    agg_partition,
    aggregation_analytics_1,
    aggregation_analytics_2,
    aggregation_analytics_3,
    avg_acctbal_wo_debt,
    avg_gap_prev_urgent_same_clerk,
    avg_order_diff_per_customer,
    bad_child_reuse_1,
    bad_child_reuse_2,
    bad_child_reuse_3,
    bad_child_reuse_4,
    bad_child_reuse_5,
    chained_partition_transformed_key,
    cross_similar_partitions,
    cross_table_scan_child_aggregation,
    cross_table_scan_reverse_singular,
    customer_largest_order_deltas,
    customer_most_recent_orders,
    datetime_current,
    datetime_relative,
    deep_best_analysis,
    double_cross,
    double_partition,
    dumb_aggregation,
    duplicate_orderings_aliases,
    duplicate_orderings_join_keys,
    duplicate_orderings_mixed_direction,
    duplicate_top_k_merged_into_root,
    duplicate_top_k_orderings,
    duplicate_top_k_then_order_by,
    duplicate_window_and_final_keys,
    duplicate_window_keys_best,
    duplicate_window_keys_in_filter,
    duplicate_window_order_keys,
    duplicate_window_partition_join_keys,
    duplicate_window_partition_keys,
    duplicate_window_partition_multi_level,
    extract_colors,
    first_order_in_year,
    first_order_per_customer,
    floor_and_ceil,
    floor_and_ceil_2,
    function_sampler,
    global_acctbal_breakdown,
    group_by_key_repeated_alias,
    highest_priority_per_year,
    iff_with_aggregates_on_different_collections,
    isin_mixed_literal_list,
    isin_non_literal_arg,
    join_strings_too_few_values,
    month_year_sliding_windows,
    n_orders_first_day,
    nation_acctbal_breakdown,
    nation_best_order,
    nation_window_aggs,
    nested_decorrelation_cumulative_thresholds,
    nested_decorrelation_multiple_aggregates,
    odate_and_rdate_avggap,
    order_info_per_priority,
    order_quarter_test,
    orders_versus_first_orders,
    parent_calc_access_error,
    part_reduced_size,
    partition_by_child_reference,
    partition_by_literal,
    partition_by_shadowed_name,
    partition_child_inherited_term,
    partition_filter_1995_only,
    partition_filter_1996_only,
    partition_filtered_nested_subcollection_count,
    partition_four_colors_same_keys,
    partition_key_name_collision,
    partition_same_filter_different_order,
    partition_same_keys_different_filter,
    partition_same_keys_different_filter_distinct_aggs,
    partition_same_keys_different_filter_shared_name,
    partition_same_keys_same_filter,
    partition_self_reference,
    partition_subset_filter,
    parts_quantity_increase_95_96,
    percentile_customers_per_region,
    percentile_nations,
    prev_next_regions,
    quantile_function_test_1,
    quantile_function_test_2,
    quantile_function_test_3,
    quantile_function_test_4,
    quarter_function_test,
    rank_nations_by_region,
    rank_nations_per_region_by_customers,
    rank_parts_per_supplier_region_by_size,
    rank_with_filters_a,
    rank_with_filters_b,
    rank_with_filters_c,
    region_acctbal_breakdown,
    region_nation_window_aggs,
    region_orders_from_nations_richest,
    regional_first_order_best_line_part,
    regional_suppliers_percentile,
    replace_non_string_arg,
    richest_customer_per_region,
    shadowed_calc_term,
    simple_cross_1,
    simple_cross_2,
    simple_cross_3,
    simple_cross_4,
    simple_cross_5,
    simple_cross_6,
    simple_cross_7,
    simple_cross_8,
    simple_cross_9,
    simple_cross_10,
    simple_cross_11,
    simple_cross_12,
    simple_cross_13,
    simple_cross_14,
    simple_cross_15,
    simple_cross_16,
    simple_filter_top_five,
    simple_int_float_string_cast,
    simple_scan,
    simple_scan_top_five,
    simple_smallest_or_largest,
    simple_var_std,
    simple_var_std_with_nulls,
    simple_week_sampler_tpch,
    singular1,
    singular2,
    singular3,
    singular4,
    singular5,
    singular6,
    singular7,
    string_format_specifiers_sqlite,
    supplier_best_part,
    supplier_pct_national_qty,
    suppliers_bal_diffs,
    top_customers_by_orders,
    triple_partition,
    wealthiest_supplier,
    window_filter_order_1,
    window_filter_order_2,
    window_filter_order_3,
    window_filter_order_4,
    window_filter_order_5,
    window_filter_order_6,
    window_filter_order_7,
    window_filter_order_8,
    window_filter_order_9,
    window_filter_order_10,
    window_kwargs_child_reuse,
    year_month_nation_orders,
    yoy_change_in_num_orders,
)
from tests.test_pydough_functions.user_collections import (
    cross_generated_collection_reverse_singular,
    dataframe_collection_bad_1,
    dataframe_collection_bad_2,
    dataframe_collection_bad_3,
    dataframe_collection_bad_4,
    dataframe_collection_bad_5,
    dataframe_collection_bad_6,
    dataframe_collection_bad_7,
    dataframe_collection_bad_8,
    dataframe_collection_bad_9,
    dataframe_collection_bad_10,
    dataframe_collection_bad_11,
    dataframe_collection_bad_12,
    dataframe_collection_bad_13,
    dataframe_collection_bad_14,
    dataframe_collection_bad_15,
    dataframe_collection_bad_16,
    dataframe_collection_bad_17,
    dataframe_collection_best,
    dataframe_collection_correlation,
    dataframe_collection_cross,
    dataframe_collection_datatypes,
    dataframe_collection_highest_rating,
    dataframe_collection_inf,
    dataframe_collection_language_highest_rating,
    dataframe_collection_numbers,
    dataframe_collection_partition,
    dataframe_collection_strings,
    dataframe_collection_taught_recently,
    dataframe_collection_teacher_class,
    dataframe_collection_teacher_count,
    dataframe_collection_teacher_lowest_rating,
    dataframe_collection_top_k,
    dataframe_collection_unique_partition,
    dataframe_collection_where,
    dataframe_collection_where_date,
    dataframe_collection_window_functions,
    simple_dataframe_collection_1,
    simple_dataframe_collection_2,
    simple_dataframe_collection_3,
    simple_dataframe_collection_4,
    simple_range_1,
    simple_range_2,
    simple_range_3,
    simple_range_4,
    simple_range_5,
    simple_range_9,
    user_collection_distinct_name_dataframes,
    user_collection_distinct_range_schemas,
    user_collection_distinct_ranges_count,
    user_collection_distinct_ranges_sum,
    user_collection_same_name_dataframes,
    user_collection_same_name_ranges,
    user_range_collection_1,
    user_range_collection_2,
    user_range_collection_3,
    user_range_collection_4,
    user_range_collection_5,
    user_range_collection_6,
    user_range_collection_7,
    user_range_collection_8,
)

from .conftest import tpch_custom_test_data_dialect_replacements
from .testing_utilities import (
    PyDoughPandasTest,
    get_day_of_week,
    get_start_of_week,
    graph_fetcher,
    harmonize_types,
    run_e2e_error_test,
)

SQLITE_ONLY_SKIPPED_DIALECTS: set[str] = {
    dialect.name for dialect in DatabaseDialect if dialect != DatabaseDialect.SQLITE
}


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughPandasTest(
                """
result = (
    orders
    .PARTITION(name="dates", by=order_date)
    .CALCULATE(order_year=YEAR(order_date))
    .PARTITION(name="years", by=order_year)
    .CALCULATE(n_orders_in_year=COUNT(dates.orders))
    .dates
    .CALCULATE(order_date, pct_of_year=100.0 * COUNT(orders) / n_orders_in_year)
    .TOP_K(3, by=(pct_of_year.DESC(), order_date.ASC()))
)
                """,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_date": ["1998-01-21", "1998-03-21", "1998-02-16"],
                        "pct_of_year": [0.522365, 0.517875, 0.517127],
                    }
                ),
                "nested_partition_child_aggregation",
                order_sensitive=True,
            ),
            id="nested_partition_child_aggregation",
        ),
        # These joins are built before dialect-specific SQL generation.
        pytest.param(
            PyDoughPandasTest(
                partition_by_shadowed_name,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["algeria", "argentina", "brazil"],
                        "region_key": [0, 1, 1],
                    }
                ),
                "partition_by_shadowed_name",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="partition_by_shadowed_name",
        ),
        pytest.param(
            PyDoughPandasTest(
                """
result = (
    nations.CALCULATE(name=LOWER(name), region_key=STRING(region_key))
    .PARTITION(name="groups", by=(name, region_key))
    .CALCULATE(
        name, region_key, highest=MAX(nations.region.key),
        n=NDISTINCT(nations.customers.key),
    )
    .TOP_K(3, by=name.ASC())
)
                """,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["algeria", "argentina", "brazil"],
                        "region_key": ["0", "1", "1"],
                        "highest": [0, 1, 1],
                        "n": [5925, 5975, 5999],
                    }
                ),
                "partition_shadowed_multiple_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="partition_shadowed_multiple_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                """
result = (
    nations.CALCULATE(name=LOWER(name))
    .PARTITION(name="groups", by=name)
    .WHERE(COUNT(nations.customers) > 6000)
    .CALCULATE(n=NDISTINCT(nations.customers.key))
    .TOP_K(3, by=n.DESC())
)
                """,
                "TPCH",
                lambda: pd.DataFrame({"n": [6161, 6100, 6100]}),
                "partition_shadowed_unprojected_key",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="partition_shadowed_unprojected_key",
        ),
        pytest.param(
            PyDoughPandasTest(
                """
result = (
    nations.CALCULATE(name=LOWER(name))
    .PARTITION(name="groups", by=name)
    .CALCULATE(bucket="all")
    .PARTITION(name="buckets", by=bucket)
    .CALCULATE(total=COUNT(groups.nations))
    .groups.CALCULATE(name, total, region_key=MAX(nations.region.key))
    .TOP_K(3, by=name.ASC())
)
                """,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["algeria", "argentina", "brazil"],
                        "total": [25, 25, 25],
                        "region_key": [0, 1, 1],
                    }
                ),
                "partition_shadowed_nested_child",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="partition_shadowed_nested_child",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_scan_top_five,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3, 4, 5],
                    }
                ),
                "simple_scan_top_five",
            ),
            id="simple_scan_top_five",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_filter_top_five,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [5989315, 5935174, 5881093, 5876066, 5866437],
                    }
                ),
                "simple_filter_top_five",
                columns=["key"],
            ),
            id="simple_filter_top_five",
        ),
        pytest.param(
            PyDoughPandasTest(
                rank_nations_by_region,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "ALGERIA",
                            "ETHIOPIA",
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "UNITED STATES",
                            "INDIA",
                            "INDONESIA",
                            "JAPAN",
                            "CHINA",
                            "VIETNAM",
                            "FRANCE",
                            "GERMANY",
                            "ROMANIA",
                            "RUSSIA",
                            "UNITED KINGDOM",
                            "EGYPT",
                            "IRAN",
                            "IRAQ",
                            "JORDAN",
                            "SAUDI ARABIA",
                        ],
                        "rank": [1] * 5 + [6] * 5 + [11] * 5 + [16] * 5 + [21] * 5,
                    }
                ),
                "rank_nations_by_region",
            ),
            id="rank_nations_by_region",
        ),
        pytest.param(
            PyDoughPandasTest(
                rank_nations_per_region_by_customers,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["KENYA", "CANADA", "INDONESIA", "FRANCE", "JORDAN"],
                        "rank": [1] * 5,
                    }
                ),
                "rank_nations_per_region_by_customers",
            ),
            id="rank_nations_per_region_by_customers",
        ),
        pytest.param(
            PyDoughPandasTest(
                rank_parts_per_supplier_region_by_size,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4],
                        "region": [
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "EUROPE",
                            "AFRICA",
                            "EUROPE",
                            "MIDDLE EAST",
                            "MIDDLE EAST",
                            "AFRICA",
                            "AFRICA",
                            "ASIA",
                        ],
                        "rank": [
                            84220,
                            86395,
                            86395,
                            85307,
                            95711,
                            98092,
                            98092,
                            96476,
                            55909,
                            56227,
                            57062,
                            57062,
                            69954,
                            69954,
                            70899,
                        ],
                    }
                ),
                "rank_parts_per_supplier_region_by_size",
            ),
            id="rank_parts_per_supplier_region_by_size",
        ),
        pytest.param(
            PyDoughPandasTest(
                rank_with_filters_a,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [
                            "Customer#000015980",
                            "Customer#000025320",
                            "Customer#000089900",
                        ],
                        "r": [9, 25, 29],
                    }
                ),
                "rank_with_filters_a",
            ),
            id="rank_with_filters_a",
        ),
        pytest.param(
            PyDoughPandasTest(
                rank_with_filters_b,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [
                            "Customer#000015980",
                            "Customer#000025320",
                            "Customer#000089900",
                        ],
                        "r": [9, 25, 29],
                    }
                ),
                "rank_with_filters_b",
            ),
            id="rank_with_filters_b",
        ),
        pytest.param(
            PyDoughPandasTest(
                rank_with_filters_c,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "pname": [
                            "frosted powder drab burnished grey",
                            "lace khaki orange bisque beige",
                            "steel chartreuse navy ivory brown",
                            "forest azure almond antique violet",
                            "blanched floral red maroon papaya",
                        ],
                        "psize": [46, 47, 48, 49, 50],
                    }
                ),
                "rank_with_filters_c",
                columns={"pname": "name", "psize": "size"},
            ),
            id="rank_with_filters_c",
        ),
        pytest.param(
            PyDoughPandasTest(
                percentile_nations,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "CHINA",
                            "EGYPT",
                            "ETHIOPIA",
                            "FRANCE",
                            "GERMANY",
                            "INDIA",
                            "INDONESIA",
                            "IRAN",
                            "IRAQ",
                            "JAPAN",
                            "JORDAN",
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "PERU",
                            "ROMANIA",
                            "RUSSIA",
                            "SAUDI ARABIA",
                            "UNITED KINGDOM",
                            "UNITED STATES",
                            "VIETNAM",
                        ],
                        "p1": [1] * 5 + [2] * 5 + [3] * 5 + [4] * 5 + [5] * 5,
                        "p2": [1] * 5 + [2] * 5 + [3] * 5 + [4] * 5 + [5] * 5,
                    }
                ),
                "percentile_nations",
                columns={"name": "name", "p1": "p", "p2": "p"},
            ),
            id="percentile_nations",
        ),
        pytest.param(
            PyDoughPandasTest(
                percentile_customers_per_region,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000059661",
                            "Customer#000063999",
                            "Customer#000071528",
                            "Customer#000074375",
                            "Customer#000089686",
                            "Customer#000098778",
                            "Customer#000100935",
                            "Customer#000102081",
                            "Customer#000110285",
                            "Customer#000136477",
                        ],
                    }
                ),
                "percentile_customers_per_region",
            ),
            id="percentile_customers_per_region",
        ),
        pytest.param(
            PyDoughPandasTest(
                regional_suppliers_percentile,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Supplier#000009997",
                            "Supplier#000009978",
                            "Supplier#000009998",
                            "Supplier#000009995",
                            "Supplier#000009999",
                            "Supplier#000010000",
                            "Supplier#000009991",
                            "Supplier#000009996",
                        ]
                    }
                ),
                "regional_suppliers_percentile",
                columns=["name"],
            ),
            id="regional_suppliers_percentile",
        ),
        pytest.param(
            PyDoughPandasTest(
                function_sampler,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "a": [
                            "ASIA-INDIA-74",
                            "AMERICA-CANADA-51",
                            "EUROPE-GERMANY-40",
                            "AMERICA-ARGENTINA-60",
                            "AMERICA-UNITED STATES-76",
                            "MIDDLE EAST-IRAN-80",
                            "MIDDLE EAST-IRAQ-12",
                            "AMERICA-ARGENTINA-69",
                            "AFRICA-MOROCCO-48",
                            "EUROPE-UNITED KINGDOM-17",
                        ],
                        "b": [
                            15.6,
                            61.5,
                            39.2,
                            27.5,
                            35.1,
                            56.4,
                            40.2,
                            38.0,
                            58.4,
                            70.4,
                        ],
                        "c": [None] * 4
                        + ["Customer#000122476"]
                        + [None] * 4
                        + ["Customer#000057817"],
                        "d": [0, 0, 0, 1, 0, 0, 1, 1, 0, 0],
                        "e": [1] * 9 + [0],
                        "f": [
                            16.0,
                            61.0,
                            39.0,
                            28.0,
                            35.0,
                            56.0,
                            40.0,
                            38.0,
                            58.0,
                            70.0,
                        ],
                    }
                ),
                "function_sampler",
            ),
            id="function_sampler",
        ),
        pytest.param(
            PyDoughPandasTest(
                order_info_per_priority,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_priority": [
                            "1-URGENT",
                            "2-HIGH",
                            "3-MEDIUM",
                            "4-NOT SPECIFIED",
                            "5-LOW",
                        ],
                        "order_key": [3586919, 1474818, 972901, 1750466, 631651],
                        "order_total_price": [
                            522644.48,
                            491348.26,
                            508668.52,
                            555285.16,
                            504509.06,
                        ],
                    }
                ),
                "order_info_per_priority",
            ),
            id="order_info_per_priority",
        ),
        pytest.param(
            PyDoughPandasTest(
                year_month_nation_orders,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": [
                            "MOZAMBIQUE",
                            "MOZAMBIQUE",
                            "CHINA",
                            "ALGERIA",
                            "INDONESIA",
                        ],
                        "order_year": [1992, 1997, 1993, 1996, 1996],
                        "order_month": [10, 7, 8, 4, 5],
                        "n_orders": [198, 194, 188, 186, 185],
                    }
                ),
                "year_month_nation_orders",
            ),
            id="year_month_nation_orders",
        ),
        pytest.param(
            PyDoughPandasTest(
                floor_and_ceil,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "floor_frac": [5],
                        "ceil_frac": [6],
                        "floor_frac_neg": [-6],
                        "ceil_frac_neg": [-5],
                        "floor_int": [6],
                        "ceil_int": [6],
                        "floor_int_neg": [-6],
                        "ceil_int_neg": [-6],
                    }
                ),
                "floor_and_ceil",
            ),
            id="floor_and_ceil",
        ),
        pytest.param(
            PyDoughPandasTest(
                floor_and_ceil_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "supplier_key": [
                            5851,
                            5991,
                            7511,
                            7846,
                            1186,
                            8300,
                            4578,
                            8755,
                            1635,
                            7358,
                        ],
                        "part_key": [
                            185850,
                            15990,
                            45006,
                            137845,
                            116163,
                            175782,
                            117044,
                            43746,
                            51634,
                            87357,
                        ],
                        "complete_parts": [
                            9994,
                            9997,
                            9980,
                            9989,
                            9984,
                            9983,
                            9989,
                            9970,
                            9966,
                            9961,
                        ],
                        "total_cost": [
                            9994000,
                            9988903,
                            9979801,
                            9979211,
                            9973517,
                            9967627,
                            9964028,
                            9963919,
                            9963609,
                            9958411,
                        ],
                    }
                ),
                "floor_and_ceil_2",
            ),
            id="floor_and_ceil_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                datetime_current,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "d1": [f"{pd.Timestamp.now(tz='UTC').year}-05-31"],
                        "d2": [
                            f"{pd.Timestamp.now(tz='UTC').year}-{pd.Timestamp.now(tz='UTC').month:02}-02 00:00:00"
                        ],
                        "d3": [
                            (
                                pd.Timestamp.now(tz="UTC").normalize()
                                + pd.Timedelta(hours=12, minutes=-150, seconds=2)
                            ).strftime("%Y-%m-%d %H:%M:%S")
                        ],
                    },
                ),
                "datetime_current",
            ),
            id="datetime_current",
        ),
        pytest.param(
            PyDoughPandasTest(
                datetime_relative,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "d1": [
                            f"{y}-01-01"
                            for y in [1992] * 3 + [1994] * 3 + [1996] * 3 + [1997]
                        ],
                        "d2": [
                            "1992-04-01",
                            "1992-04-01",
                            "1992-08-01",
                            "1994-05-01",
                            "1994-08-01",
                            "1994-12-01",
                            "1996-06-01",
                            "1996-07-01",
                            "1996-12-01",
                            "1997-03-01",
                        ],
                        "d3": [
                            "1981-12-29 04:57:01",
                            "1982-01-12 04:57:01",
                            "1982-05-15 04:57:01",
                            "1984-02-14 04:57:01",
                            "1984-05-21 04:57:01",
                            "1984-09-17 04:57:01",
                            "1986-03-22 04:57:01",
                            "1986-03-25 04:57:01",
                            "1986-09-02 04:57:01",
                            "1986-12-16 04:57:01",
                        ],
                        "d4": ["2025-07-04 12:00:00"] * 10,
                        "d5": ["2025-07-04 12:58:00"] * 10,
                        "d6": ["2025-07-26 02:45:25"] * 10,
                    },
                ),
                "datetime_relative",
            ),
            id="datetime_relative",
        ),
        pytest.param(
            PyDoughPandasTest(
                agg_partition,
                "TPCH",
                lambda: pd.DataFrame({"best_year": [228637]}),
                "agg_partition",
            ),
            id="agg_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                double_partition,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": [1992, 1993, 1994, 1995, 1996, 1997, 1998],
                        "best_month": [19439, 19319, 19546, 19502, 19724, 19519, 19462],
                    }
                ),
                "double_partition",
            ),
            id="double_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                triple_partition,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "avgpct": [
                            1.8038152,
                            1.9968418,
                            1.6850716,
                            1.7673618,
                            1.7373118,
                        ],
                    }
                ),
                "triple_partition",
                columns={"region": "supp_region", "avgpct": "avg_percentage"},
            ),
            id="triple_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                first_order_per_customer,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000097444",
                            "Customer#000092695",
                            "Customer#000142948",
                            "Customer#000095797",
                            "Customer#000050726",
                        ],
                        "first_order_date": [
                            "1992-03-01",
                            "1992-09-10",
                            "1992-09-07",
                            "1992-06-18",
                            "1992-11-01",
                        ],
                        "first_order_price": [
                            454639.91,
                            448940.71,
                            447699.76,
                            446979.77,
                            443394.94,
                        ],
                    }
                ),
                "first_order_per_customer",
            ),
            id="first_order_per_customer",
        ),
        pytest.param(
            PyDoughPandasTest(
                prev_next_regions,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "two_preceding": [None, None, "AFRICA", "AMERICA", "ASIA"],
                        "one_preceding": [None, "AFRICA", "AMERICA", "ASIA", "EUROPE"],
                        "current": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "one_following": [
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                            None,
                        ],
                        "two_following": ["ASIA", "EUROPE", "MIDDLE EAST", None, None],
                    }
                ),
                "prev_next_regions",
            ),
            id="prev_next_regions",
        ),
        pytest.param(
            PyDoughPandasTest(
                avg_order_diff_per_customer,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000015038",
                            "Customer#000026734",
                            "Customer#000075320",
                            "Customer#000097888",
                            "Customer#000102875",
                        ],
                        "avg_diff": [2361.0, 2260.0, 2309.0, 2269.0, 2309.0],
                    }
                ),
                "avg_order_diff_per_customer",
            ),
            id="avg_order_diff_per_customer",
        ),
        pytest.param(
            PyDoughPandasTest(
                yoy_change_in_num_orders,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": range(1992, 1999),
                        "current_year_orders": [
                            227089,
                            226645,
                            227597,
                            228637,
                            228626,
                            227783,
                            133623,
                        ],
                        "pct_change": [
                            None,
                            -0.195518,
                            0.420040,
                            0.456948,
                            -0.0048111,
                            -0.368724,
                            -41.337589,
                        ],
                    }
                ),
                "yoy_change_in_num_orders",
            ),
            id="yoy_change_in_num_orders",
        ),
        pytest.param(
            PyDoughPandasTest(
                first_order_in_year,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_date": [f"{yr}-01-01" for yr in range(1992, 1999)],
                        "key": [3271, 15233, 290, 14178, 4640, 5895, 20064],
                    }
                ),
                "first_order_in_year",
            ),
            id="first_order_in_year",
        ),
        pytest.param(
            PyDoughPandasTest(
                customer_largest_order_deltas,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000046238",
                            "Customer#000056794",
                            "Customer#000079627",
                            "Customer#000085429",
                            "Customer#000092803",
                        ],
                        "largest_diff": [
                            201862.1534,
                            208623.953,
                            201089.5987,
                            274455.2228,
                            204431.6412,
                        ],
                    }
                ),
                "customer_largest_order_deltas",
            ),
            id="customer_largest_order_deltas",
        ),
        pytest.param(
            PyDoughPandasTest(
                suppliers_bal_diffs,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Supplier#000004473",
                            "Supplier#000000188",
                            "Supplier#000005963",
                            "Supplier#000004115",
                            "Supplier#000007267",
                        ],
                        "region_name": [
                            "ASIA",
                            "MIDDLE EAST",
                            "AMERICA",
                            "EUROPE",
                            "EUROPE",
                        ],
                        "acctbal_delta": [44.43, 43.25, 43.15, 41.54, 41.48],
                    }
                ),
                "suppliers_bal_diffs",
            ),
            id="suppliers_bal_diffs",
        ),
        pytest.param(
            PyDoughPandasTest(
                month_year_sliding_windows,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": [1994] * 5 + [1996] * 4 + [1997] * 2 + [1998] * 4,
                        "month": [1, 3, 5, 8, 12, 4, 7, 10, 12, 7, 10, 1, 3, 5, 7],
                    }
                ),
                "month_year_sliding_windows",
            ),
            id="month_year_sliding_windows",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular1,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"],
                        "nation_4_name": [None, None, None, None, "EGYPT"],
                    }
                ),
                "singular1",
            ),
            id="singular1",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "EGYPT",
                            "ETHIOPIA",
                            "FRANCE",
                            "GERMANY",
                            "INDIA",
                            "INDONESIA",
                            "IRAN",
                            "IRAQ",
                            "JAPAN",
                            "JORDAN",
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "PERU",
                            "CHINA",
                            "ROMANIA",
                            "SAUDI ARABIA",
                            "VIETNAM",
                            "RUSSIA",
                            "UNITED KINGDOM",
                            "UNITED STATES",
                        ],
                        "okey": [None] * 15 + [454791] + [None] * 9,
                    }
                ),
                "singular2",
            ),
            id="singular2",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000000003",
                            "Customer#000000005",
                            "Customer#000000001",
                            "Customer#000000004",
                            "Customer#000000002",
                        ],
                    }
                ),
                "singular3",
            ),
            id="singular3",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular4,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000047056",
                            "Customer#000019210",
                            "Customer#000094175",
                            "Customer#000012947",
                            "Customer#000139547",
                        ]
                    }
                ),
                "singular4",
            ),
            id="singular4",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular5,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "container": [
                            "LG CASE",
                            "WRAP CAN",
                            "SM BAG",
                            "SM PKG",
                            "LG BOX",
                        ],
                        "highest_price_ship_date": [
                            "1992-08-10",
                            "1992-08-28",
                            "1992-09-22",
                            "1992-10-27",
                            "1992-10-31",
                        ],
                    }
                ),
                "singular5",
                order_sensitive=True,
            ),
            id="singular5",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular6,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            f"Customer#{i:09}"
                            for i in [28763, 98677, 37480, 29545, 85243]
                        ],
                        "receipt_date": [
                            "1992-02-03",
                            "1992-02-18",
                            "1992-04-03",
                            "1992-07-21",
                            "1992-08-15",
                        ],
                        "nation_name": [
                            "ARGENTINA",
                            "FRANCE",
                            "FRANCE",
                            "IRAQ",
                            "UNITED KINGDOM",
                        ],
                    }
                ),
                "singular6",
            ),
            id="singular6",
        ),
        pytest.param(
            PyDoughPandasTest(
                singular7,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "supplier_name": [
                            "Supplier#000008210",
                            "Supplier#000002891",
                            "Supplier#000008529",
                            "Supplier#000009337",
                            "Supplier#000000114",
                        ],
                        "part_name": [
                            "navajo azure ivory rosy gainsboro",
                            "magenta firebrick puff moccasin drab",
                            "deep midnight hot white sky",
                            "cornflower dark steel burlywood salmon",
                            "smoke navajo spring cream cornflower",
                        ],
                        "n_orders": [7, 5, 5, 5, 4],
                    }
                ),
                "singular7",
                order_sensitive=True,
            ),
            id="singular7",
        ),
        pytest.param(
            PyDoughPandasTest(
                parts_quantity_increase_95_96,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "spring wheat sandy cornsilk cornflower",
                            "cyan almond peach honeydew medium",
                            "royal blush forest papaya navajo",
                        ],
                        "qty_95": [11, 8, 30],
                        "qty_96": [156, 152, 167],
                    }
                ),
                "parts_quantity_increase_95_96",
            ),
            id="parts_quantity_increase_95_96",
        ),
        pytest.param(
            PyDoughPandasTest(
                avg_gap_prev_urgent_same_clerk,
                "TPCH",
                lambda: pd.DataFrame({"avg_delta": [7.9820674]}),
                "avg_gap_prev_urgent_same_clerk",
            ),
            id="avg_gap_prev_urgent_same_clerk",
        ),
        pytest.param(
            PyDoughPandasTest(
                top_customers_by_orders,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_key": [3451, 102004, 102022, 79300, 117082],
                        "n_orders": [41, 41, 41, 40, 40],
                    }
                ),
                "top_customers_by_orders",
            ),
            id="top_customers_by_orders",
        ),
        pytest.param(
            PyDoughPandasTest(
                customer_most_recent_orders,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000036487",
                            "Customer#000088562",
                            "Customer#000059543",
                        ],
                        "total_recent_value": [1614134.33, 1592016.2, 1565721.92],
                    }
                ),
                "customer_most_recent_orders",
            ),
            id="customer_most_recent_orders",
        ),
        pytest.param(
            PyDoughPandasTest(
                richest_customer_per_region,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "nation_name": [
                            "MOROCCO",
                            "UNITED STATES",
                            "VIETNAM",
                            "GERMANY",
                            "SAUDI ARABIA",
                        ],
                        "customer_name": [
                            "Customer#000061453",
                            "Customer#000002487",
                            "Customer#000081976",
                            "Customer#000144232",
                            "Customer#000076011",
                        ],
                        "balance": [9999.99, 9999.72, 9998.36, 9999.74, 9998.68],
                    }
                ),
                "richest_customer_per_region",
            ),
            id="richest_customer_per_region",
        ),
        pytest.param(
            PyDoughPandasTest(
                n_orders_first_day,
                "TPCH",
                lambda: pd.DataFrame({"n_orders": [621]}),
                "n_orders_first_day",
            ),
            id="n_orders_first_day",
        ),
        pytest.param(
            PyDoughPandasTest(
                wealthiest_supplier,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["Supplier#000009450"],
                        "account_balance": [9999.72],
                    }
                ),
                "wealthiest_supplier",
            ),
            id="wealthiest_supplier",
        ),
        pytest.param(
            PyDoughPandasTest(
                supplier_best_part,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "supplier_name": [
                            "Supplier#000006340",
                            "Supplier#000000580",
                            "Supplier#000006090",
                        ],
                        "part_name": [
                            "black sky red lavender navy",
                            "dark red antique mint gainsboro",
                            "cream navajo thistle dodger red",
                        ],
                        "total_quantity": [131, 103, 99],
                        "n_shipments": [4, 3, 3],
                    }
                ),
                "supplier_best_part",
            ),
            id="supplier_best_part",
        ),
        pytest.param(
            PyDoughPandasTest(
                region_orders_from_nations_richest,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_orders": [74, 19, 62, 73, 41],
                    }
                ),
                "region_orders_from_nations_richest",
            ),
            id="region_orders_from_nations_richest",
        ),
        pytest.param(
            PyDoughPandasTest(
                regional_first_order_best_line_part,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "part_name": [
                            "tomato saddle brown cornsilk khaki",
                            "coral midnight cyan burlywood maroon",
                            "azure peru burnished seashell green",
                            "ivory peach linen lemon powder",
                            "cyan sienna ivory powder forest",
                        ],
                    }
                ),
                "regional_first_order_best_line_part",
            ),
            id="regional_first_order_best_line_part",
        ),
        pytest.param(
            PyDoughPandasTest(
                orders_versus_first_orders,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_name": [
                            "Customer#000063541",
                            "Customer#000066847",
                            "Customer#000072955",
                            "Customer#000082832",
                            "Customer#000003661",
                        ],
                        "order_key": [985892, 4451681, 2699750, 2005667, 4447044],
                        "days_since_first_order": [2399, 2399, 2398, 2398, 2396],
                    }
                ),
                "orders_versus_first_orders",
            ),
            id="orders_versus_first_orders",
        ),
        pytest.param(
            PyDoughPandasTest(
                nation_window_aggs,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": [
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "CHINA",
                            "JAPAN",
                            "VIETNAM",
                            "FRANCE",
                            "GERMANY",
                            "ROMANIA",
                            "RUSSIA",
                            "JORDAN",
                            "SAUDI ARABIA",
                        ],
                        "key_sum": [205] * 15,
                        "key_avg": [13.666666] * 15,
                        "n_short_comment": [6] * 15,
                        "n_nations": [15] * 15,
                    }
                ),
                "nation_window_aggs",
            ),
            id="nation_window_aggs",
        ),
        pytest.param(
            PyDoughPandasTest(
                region_nation_window_aggs,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": [
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "CHINA",
                            "JAPAN",
                            "VIETNAM",
                            "FRANCE",
                            "GERMANY",
                            "ROMANIA",
                            "RUSSIA",
                            "JORDAN",
                            "SAUDI ARABIA",
                        ],
                        "key_sum": [45] * 3 + [22] * 3 + [51] * 3 + [54] * 4 + [33] * 2,
                        "key_avg": [15.0] * 3
                        + [7.333333] * 3
                        + [17.0] * 3
                        + [13.5] * 4
                        + [16.5] * 2,
                        "n_short_comment": [1] * 3 + [0] * 3 + [2] * 7 + [1] * 2,
                        "n_nations": [3] * 9 + [4] * 4 + [2] * 2,
                    }
                ),
                "region_nation_window_aggs",
            ),
            id="region_nation_window_aggs",
        ),
        pytest.param(
            PyDoughPandasTest(
                supplier_pct_national_qty,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "supplier_name": [
                            "Supplier#000002367",
                            "Supplier#000003027",
                            "Supplier#000004494",
                            "Supplier#000005363",
                            "Supplier#000005639",
                        ],
                        "nation_name": [
                            "ALGERIA",
                            "ALGERIA",
                            "ALGERIA",
                            "MOROCCO",
                            "KENYA",
                        ],
                        "supplier_quantity": [11, 23, 17, 24, 32],
                        "national_qty_pct": [
                            15.068493150684931,
                            31.506849315068493,
                            23.28767123287671,
                            100.0,
                            100.0,
                        ],
                    }
                ),
                "supplier_pct_national_qty",
            ),
            id="supplier_pct_national_qty",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " regions"
                " .nations"
                " .customers"
                " .BEST(by=account_balance.DESC(), per='regions')"
                " .CALCULATE(key)"
                ")",
                "TPCH",
                lambda: pd.DataFrame({"key": [2487, 61453, 76011, 81976, 144232]}),
                "richest_customer_key_per_region",
            ),
            id="richest_customer_key_per_region",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " lines"
                " .TOP_K(7, by=(order_key.ASC(), line_number.ASC()))"
                " .CALCULATE(order_key, line_number, part_size=part_and_supplier.part.size, supplier_nation=part_and_supplier.supplier.nation.key)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_key": [1, 1, 1, 1, 1, 1, 2],
                        "line_number": [1, 2, 3, 4, 5, 6, 1],
                        "part_size": [9, 47, 16, 20, 44, 46, 19],
                        "supplier_nation": [23, 13, 5, 24, 20, 8, 0],
                    }
                ),
                "top_lineitems_info_1",
            ),
            id="top_lineitems_info_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " parts"
                " .CALCULATE(part_size=size, selected_part_key=key)"
                " .supply_records.CALCULATE(selected_supplier_key=supplier_key)"
                " .CROSS(nations.CALCULATE(supplier_nation=key).suppliers.supply_records.lines)"
                " .WHERE((part_key == selected_part_key) & (supplier_key == selected_supplier_key))"
                " .TOP_K(7, by=(order_key.ASC(), line_number.ASC()))"
                " .CALCULATE(order_key, line_number, part_size, supplier_nation)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_key": [1, 1, 1, 1, 1, 1, 2],
                        "line_number": [1, 2, 3, 4, 5, 6, 1],
                        "part_size": [9, 47, 16, 20, 44, 46, 19],
                        "supplier_nation": [23, 13, 5, 24, 20, 8, 0],
                    }
                ),
                "top_lineitems_info_2",
            ),
            id="top_lineitems_info_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key).WHERE(nation_key == 1)"
                " .nation"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [18],
                    }
                ),
                "many_net_filter_1",
            ),
            id="many_net_filter_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation.WHERE(key == 2)"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [10],
                    }
                ),
                "many_net_filter_2",
            ),
            id="many_net_filter_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation"
                " .customers.WHERE(nation_key == 3)"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [14],
                    }
                ),
                "many_net_filter_3",
            ),
            id="many_net_filter_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key).WHERE(nation_key == 4)"
                " .nation"
                " .region"
                " .nations"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [88],
                    }
                ),
                "many_net_filter_4",
            ),
            id="many_net_filter_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation.WHERE(key == 5)"
                " .region"
                " .nations"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [81],
                    }
                ),
                "many_net_filter_5",
            ),
            id="many_net_filter_5",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation"
                " .region"
                " .nations.WHERE(key == 6)"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [77],
                    }
                ),
                "many_net_filter_6",
            ),
            id="many_net_filter_6",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation"
                " .region"
                " .nations"
                " .customers.WHERE(nation_key == 7)"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [81],
                    }
                ),
                "many_net_filter_7",
            ),
            id="many_net_filter_7",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation.WHERE(region_key == 0)"
                " .region"
                " .nations"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [403],
                    }
                ),
                "many_net_filter_8",
            ),
            id="many_net_filter_8",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation"
                " .region.WHERE(key == 1)"
                " .nations"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [399],
                    }
                ),
                "many_net_filter_9",
            ),
            id="many_net_filter_9",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key)"
                " .nation"
                " .region"
                " .nations.WHERE(region_key == 2)"
                " .customers"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [401],
                    }
                ),
                "many_net_filter_10",
            ),
            id="many_net_filter_10",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT("
                " suppliers.CALCULATE(sk = key).WHERE(~ISIN(nation_key, list(range(0, 25, 3))))"
                " .nation.WHERE(region_key < 3)"
                " .region"
                " .nations.WHERE(region_key > 0)"
                " .customers.WHERE(~ISIN(nation_key, list(range(1, 25, 3))))"
                " .WHERE(key == sk)"
                "))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [269],
                    }
                ),
                "many_net_filter_11",
            ),
            id="many_net_filter_11",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_1,
                "TPCH",
                lambda: pd.DataFrame({"n": [969]}),
                "window_filter_order_1",
            ),
            id="window_filter_order_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_2,
                "TPCH",
                lambda: pd.DataFrame({"n": [969]}),
                "window_filter_order_2",
            ),
            id="window_filter_order_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_3,
                "TPCH",
                lambda: pd.DataFrame({"n": [969]}),
                "window_filter_order_3",
            ),
            id="window_filter_order_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_4,
                "TPCH",
                lambda: pd.DataFrame({"n": [1936]}),
                "window_filter_order_4",
            ),
            id="window_filter_order_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_5,
                "TPCH",
                lambda: pd.DataFrame({"n": [8229]}),
                "window_filter_order_5",
            ),
            id="window_filter_order_5",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_6,
                "TPCH",
                lambda: pd.DataFrame({"n": [8229]}),
                "window_filter_order_6",
            ),
            id="window_filter_order_6",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_7,
                "TPCH",
                lambda: pd.DataFrame({"n": [22984]}),
                "window_filter_order_7",
            ),
            id="window_filter_order_7",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_8,
                "TPCH",
                lambda: pd.DataFrame({"n": [906]}),
                "window_filter_order_8",
            ),
            id="window_filter_order_8",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_9,
                "TPCH",
                lambda: pd.DataFrame({"n": [525]}),
                "window_filter_order_9",
            ),
            id="window_filter_order_9",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_10,
                "TPCH",
                lambda: pd.DataFrame({"n": [0]}),
                "window_filter_order_10",
            ),
            id="window_filter_order_10",
        ),
        pytest.param(
            PyDoughPandasTest(
                highest_priority_per_year,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_year": range(1992, 1999),
                        "highest_priority": [
                            "4-NOT SPECIFIED",
                            "5-LOW",
                            "1-URGENT",
                            "2-HIGH",
                            "1-URGENT",
                            "4-NOT SPECIFIED",
                            "5-LOW",
                        ],
                        "priority_pct": [
                            20.15817586,
                            20.14074875,
                            20.15711982,
                            20.14109702,
                            20.12631984,
                            20.08666142,
                            20.21358598,
                        ],
                    }
                ),
                "highest_priority_per_year",
            ),
            id="highest_priority_per_year",
        ),
        pytest.param(
            PyDoughPandasTest(
                nation_best_order,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": [
                            "CHINA",
                            "INDIA",
                            "INDONESIA",
                            "JAPAN",
                            "VIETNAM",
                        ],
                        "customer_name": [
                            "Customer#000100978",
                            "Customer#000131215",
                            "Customer#000141403",
                            "Customer#000100159",
                            "Customer#000090235",
                        ],
                        "order_key": [3312576, 2854465, 5925477, 1395745, 5983202],
                        "order_value": [
                            472728.8,
                            465198.5,
                            435458.79,
                            502742.76,
                            447386.22,
                        ],
                        "value_percentage": [
                            0.05775783,
                            0.05645062,
                            0.05276872,
                            0.06349147,
                            0.05597731,
                        ],
                    }
                ),
                "nation_best_order",
            ),
            id="nation_best_order",
        ),
        pytest.param(
            PyDoughPandasTest(
                nation_acctbal_breakdown,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": [
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "UNITED STATES",
                        ],
                        "n_red_acctbal": [551, 536, 567, 560, 540],
                        "n_black_acctbal": [5424, 5463, 5453, 5415, 5443],
                        "median_red_acctbal": [
                            -508.82,
                            -472.575,
                            -510.96,
                            -493.74,
                            -505.86,
                        ],
                        "median_black_acctbal": [
                            4928.855,
                            4871.61,
                            4909.01,
                            4906.32,
                            5121.41,
                        ],
                        "median_overall_acctbal": [
                            4433.16,
                            4413.11,
                            4436.05,
                            4399.28,
                            4582.11,
                        ],
                    }
                ),
                "nation_acctbal_breakdown",
            ),
            id="nation_acctbal_breakdown",
        ),
        pytest.param(
            PyDoughPandasTest(
                region_acctbal_breakdown,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_red_acctbal": [2739, 2754, 2729, 2726, 2744],
                        "n_black_acctbal": [27025, 27198, 27454, 27471, 27160],
                        "median_red_acctbal": [
                            -504.68,
                            -496.385,
                            -480.64,
                            -515.045,
                            -494.435,
                        ],
                        "median_black_acctbal": [
                            5005.21,
                            4941.92,
                            5008.5,
                            4993.3,
                            4990.1,
                        ],
                        "median_overall_acctbal": [
                            4498.735,
                            4449.68,
                            4500.78,
                            4494.33,
                            4448.26,
                        ],
                    }
                ),
                "region_acctbal_breakdown",
            ),
            id="region_acctbal_breakdown",
        ),
        pytest.param(
            PyDoughPandasTest(
                global_acctbal_breakdown,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_red_acctbal": [13692],
                        "n_black_acctbal": [136308],
                        "median_red_acctbal": [-496.59],
                        "median_black_acctbal": [4988.755],
                        "median_overall_acctbal": [4477.3],
                    }
                ),
                "global_acctbal_breakdown",
            ),
            id="global_acctbal_breakdown",
        ),
        pytest.param(
            PyDoughPandasTest(
                extract_colors,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": list(range(1, 6)),
                        "c1": ["GOLDENROD", "BLUSH", "SPRING", "CORNFLOWER", "FOREST"],
                        "c2": ["LAVENDER", "THISTLE", "GREEN", "CHOCOLATE", "BROWN"],
                        "c3": ["SPRING", "BLUE", "YELLOW", "SMOKE", "CORAL"],
                        "c4": ["CHOCOLATE", "YELLOW", "PURPLE", "GREEN", "PUFF"],
                        "c5": ["LACE", "SADDLE", "CORNSILK", "PINK", "CREAM"],
                        "c6": [""] * 5,
                    }
                ),
                "extract_colors",
            ),
            id="extract_colors",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_int_float_string_cast,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "i1": [1],
                        "i2": [2],
                        "i3": [3],
                        "i4": [4],
                        "i5": [-5],
                        "i6": [-6],
                        "f1": [1.0],
                        "f2": [2.2],
                        "f3": [3.0],
                        "f4": [4.3],
                        "f5": [-5.888],
                        "f6": [-6.0],
                        "f7": [0.0],
                        "s1": ["1"],
                        "s2": ["2.2"],
                        "s3": ["3"],
                        "s4": ["4.3"],
                        "s5": ["-5.888"],
                        "s6": ["-6.1"],
                        "s7": ["0.1"],
                        "s8": ["0.0"],
                        "s9": ["abc def"],
                    }
                ),
                "simple_int_float_string_cast",
            ),
            id="simple_int_float_string_cast",
        ),
        pytest.param(
            PyDoughPandasTest(
                string_format_specifiers_sqlite,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "d1": ["15"],
                        "d2": ["15"],
                        "d3": ["45.000"],
                        "d4": ["2023-07-15"],
                        "d5": ["14"],
                        "d6": ["02"],
                        "d7": ["196"],
                        "d8": ["2460141.1046875"],
                        "d9": ["14"],
                        "d10": [" 2"],
                        "d11": ["07"],
                        "d12": ["30"],
                        "d13": ["PM"],
                        "d14": ["pm"],
                        "d15": ["14:30"],
                        "d16": ["1689431445"],
                        "d17": ["45"],
                        "d18": ["14:30:45"],
                        "d19": ["6"],
                        "d20": ["6"],
                        "d21": ["28"],
                        "d22": ["2023"],
                        "d23": ["07-15-2023"],
                    }
                ),
                "string_format_specifiers",
            ),
            id="string_format_specifiers",
        ),
        pytest.param(
            PyDoughPandasTest(
                part_reduced_size,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "reduced_size": [2.8, 2.8, 4.0, 4.0, 2.8],
                        "retail_price_int": [901, 901, 901, 901, 901],
                        "message": [
                            "old size: 7",
                            "old size: 7",
                            "old size: 10",
                            "old size: 10",
                            "old size: 7",
                        ],
                        "discount": [0.1, 0.1, 0.1, 0.1, 0.09],
                        "date_dmy": [
                            "01-11-1995",
                            "02-11-1992",
                            "07-11-1997",
                            "06-08-1996",
                            "06-07-1997",
                        ],
                        "date_md": ["11/01", "11/02", "11/07", "08/06", "07/06"],
                        "am_pm": ["00:00AM"] * 5,
                    }
                ),
                "part_reduced_size",
            ),
            id="part_reduced_size",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_smallest_or_largest,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "s1": [10],
                        "s2": [20],
                        "s3": [0],
                        "s4": [-200],
                        "s5": [None],
                        "s6": [-0.34],
                        "s7": ["2023-01-01 00:00:00"],
                        "s8": [""],
                        "s9": [None],
                        "l1": [20],
                        "l2": [20],
                        "l3": [20],
                        "l4": [300],
                        "l5": [None],
                        "l6": [100.22],
                        "l7": ["2025-01-01 00:00:00"],
                        "l8": ["alphabet soup"],
                        "l9": [None],
                    }
                ),
                "simple_smallest_or_largest",
            ),
            id="simple_smallest_or_largest",
        ),
        pytest.param(
            PyDoughPandasTest(
                avg_acctbal_wo_debt,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "avg_bal_without_debt_erasure": [
                            4547.554121,
                            4536.852848,
                            4548.741422,
                            4539.072249,
                            4533.254352,
                        ],
                    },
                ),
                "avg_acctbal_wo_debt",
            ),
            id="avg_acctbal_wo_debt",
        ),
        pytest.param(
            PyDoughPandasTest(
                odate_and_rdate_avggap,
                "TPCH",
                lambda: pd.DataFrame({"avg_gap": [50.41427]}),
                "odate_and_rdate_avggap",
            ),
            id="odate_and_rdate_avggap",
        ),
        pytest.param(
            PyDoughPandasTest(
                dumb_aggregation,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": ["ALGERIA", "ARGENTINA"],
                        "a1": ["AFRICA", "AMERICA"],
                        "a2": ["AFRICA", "AMERICA"],
                        "a3": [0, 1],
                        "a4": [1, 0],
                        "a5": [1, 1],
                        "a6": [0, 1],
                        "a7": ["AFRICA", "AMERICA"],
                        "a8": [0, 1],
                    }
                ),
                "dumb_aggregation",
            ),
            id="dumb_aggregation",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_1,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "r1": ["AFRICA"] * 5
                        + ["AMERICA"] * 5
                        + ["ASIA"] * 5
                        + ["EUROPE"] * 5
                        + ["MIDDLE EAST"] * 5,
                        "r2": ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
                        * 5,
                    }
                ),
                "simple_cross_1",
            ),
            id="simple_cross_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                deep_best_analysis,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "r_name": [
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                            "MIDDLE EAST",
                            "AFRICA",
                            "EUROPE",
                            "EUROPE",
                            "ASIA",
                        ],
                        "n_name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "CHINA",
                            "EGYPT",
                            "ETHIOPIA",
                            "FRANCE",
                            "GERMANY",
                            "INDIA",
                        ],
                        "c_key": [
                            34047,
                            12437,
                            43044,
                            112796,
                            100214,
                            115942,
                            129934,
                            96205,
                            144232,
                            148812,
                        ],
                        "c_bal": [
                            9998.97,
                            9994.84,
                            9999.49,
                            9998.32,
                            9997.73,
                            9996.32,
                            9999.59,
                            9998.86,
                            9999.74,
                            9998.32,
                        ],
                        "cr_bal": [None] * 8 + [9999.74, None],
                        "s_key": [None] * 7 + [3836] + [None] * 2,
                        "p_key": [None] * 7 + [18833] + [None] * 2,
                        "p_qty": [None] * 7 + [9999] + [None] * 2,
                        "cg_key": [None] * 10,
                    }
                ),
                "deep_best_analysis",
                order_sensitive=True,
            ),
            id="deep_best_analysis",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "r1": ["AFRICA"] * 4
                        + ["AMERICA"] * 4
                        + ["ASIA"] * 4
                        + ["EUROPE"] * 4
                        + ["MIDDLE EAST"] * 4,
                        "r2": ["AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
                        + ["AFRICA", "ASIA", "EUROPE", "MIDDLE EAST"]
                        + ["AFRICA", "AMERICA", "EUROPE", "MIDDLE EAST"]
                        + ["AFRICA", "AMERICA", "ASIA", "MIDDLE EAST"]
                        + ["AFRICA", "AMERICA", "ASIA", "EUROPE"],
                    }
                ),
                "simple_cross_2",
            ),
            id="simple_cross_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "supplier_nation": ["INDIA"] * 5
                        + ["INDONESIA"] * 4
                        + ["JAPAN"] * 3
                        + ["CHINA"] * 5
                        + ["VIETNAM"] * 4,
                        "customer_nation": [
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "UNITED STATES",
                        ]
                        + ["ARGENTINA", "BRAZIL", "CANADA", "PERU"]
                        + ["CANADA", "PERU", "UNITED STATES"]
                        + ["ARGENTINA", "BRAZIL", "CANADA", "PERU", "UNITED STATES"]
                        + ["ARGENTINA", "BRAZIL", "CANADA", "UNITED STATES"],
                        "nation_combinations": [2, 1, 1, 2, 1]
                        + [2, 3, 2, 2]
                        + [2, 1, 2]
                        + [5, 1, 3, 3, 2]
                        + [4, 1, 3, 2],
                    }
                ),
                "simple_cross_3",
            ),
            id="simple_cross_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_4,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_other_regions": [2, 2, 2, 0, 0],
                    }
                ),
                "simple_cross_4",
            ),
            id="simple_cross_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_5,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_size": range(1, 11),
                        "best_order_priority": [
                            "4-NOT SPECIFIED",
                            None,
                            None,
                            "1-URGENT",
                            "3-MEDIUM",
                            None,
                            "4-NOT SPECIFIED",
                            "2-HIGH",
                            None,
                            None,
                        ],
                        "best_order_priority_qty": [
                            50,
                            None,
                            None,
                            33,
                            12,
                            None,
                            3,
                            34,
                            None,
                            None,
                        ],
                    }
                ),
                "simple_cross_5",
            ),
            id="simple_cross_5",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_6,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_pairs": [100],
                    }
                ),
                "simple_cross_6",
            ),
            id="simple_cross_6",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_7,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "original_part_key": [12850, 7635, 14848, 51810, 914],
                        "n_other_parts": [9, 8, 8, 8, 7],
                    }
                ),
                "simple_cross_7",
            ),
            id="simple_cross_7",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_8,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "supplier_region": ["ASIA", "MIDDLE EAST"],
                        "customer_region": ["AMERICA", "MIDDLE EAST"],
                        "region_combinations": [1] * 2,
                    }
                ),
                "simple_cross_8",
            ),
            id="simple_cross_8",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_9,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": ["ALGERIA"] * 4 + ["ARGENTINA"] * 4 + ["BRAZIL"] * 2,
                        "n2": [
                            "ETHIOPIA",
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "UNITED STATES",
                            "ARGENTINA",
                            "CANADA",
                        ],
                    }
                ),
                "simple_cross_9",
            ),
            id="simple_cross_9",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_10,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_other_nations": [1, 1, 2, 2, 2],
                    }
                ),
                "simple_cross_10",
            ),
            id="simple_cross_10",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_11,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [621],
                    }
                ),
                "simple_cross_11",
            ),
            id="simple_cross_11",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_12,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_priorities": ["1-URGENT"] * 5
                        + ["2-HIGH"] * 5
                        + ["3-MEDIUM"] * 5
                        + ["4-NOT SPECIFIED"] * 5
                        + ["5-LOW"] * 5,
                        "market_segments": [
                            "AUTOMOBILE",
                            "BUILDING",
                            "FURNITURE",
                            "HOUSEHOLD",
                            "MACHINERY",
                        ]
                        * 5,
                    }
                ),
                "simple_cross_12",
            ),
            id="simple_cross_12",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_13,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "a": ["foo"],
                        "b": ["bar"],
                        "c": ["fizz"],
                        "d": ["buzz"],
                        "e": ["foobar"],
                        "f": ["fizzbuzz"],
                        "g": ["yay"],
                    }
                ),
                "simple_cross_13",
            ),
            id="simple_cross_13",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_14,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"],
                        "x": ["foo"] * 5,
                        "n": [1, 3, 1, 0, 0],
                    }
                ),
                "simple_cross_14",
            ),
            id="simple_cross_14",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_15,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "a": ["*"] * 8 + ["A"] * 8,
                        "e": list("****EEEE") * 2,
                        "i": list("**II") * 4,
                        "o": list("*O") * 8,
                    }
                ),
                "simple_cross_15",
            ),
            id="simple_cross_15",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_cross_16,
                "TPCH",
                lambda: pd.DataFrame({"n1": [142], "n2": [8]}),
                "simple_cross_16",
            ),
            id="simple_cross_16",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " TPCH"
                " .CALCULATE(avg_cust_bal=AVG(customers.account_balance))"
                " .customers"
                " .CALCULATE(pct_diff=100.0*(account_balance-avg_cust_bal)/avg_cust_bal, nation_name=nation.name)"
                " .PARTITION(name='nation_industry', by=(nation_name, market_segment))"
                " .CALCULATE(market_segment, max_pct_diff=MAX(customers.pct_diff))"
                " .PARTITION(name='industry', by=market_segment)"
                " .CALCULATE(market_segment, avg_max_pct_diff=ROUND(AVG(nation_industry.max_pct_diff), 2))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "market_segment": [
                            "AUTOMOBILE",
                            "BUILDING",
                            "FURNITURE",
                            "HOUSEHOLD",
                            "MACHINERY",
                        ],
                        "avg_max_pct_diff": [122.27, 122.25, 122.3, 122.23, 122.25],
                    }
                ),
                "global_double_partition",
            ),
            id="global_double_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " TPCH"
                " .CALCULATE(avg_cust_bal=AVG(customers.account_balance))"
                " .customers"
                " .CALCULATE(pct_diff=100.0*(account_balance-avg_cust_bal)/avg_cust_bal, nation_name=nation.name)"
                " .PARTITION(name='nation_industry', by=(nation_name, market_segment))"
                " .CALCULATE(market_segment, max_pct_diff=MAX(customers.pct_diff))"
                " .PARTITION(name='industry', by=market_segment)"
                " .CALCULATE(market_segment, avg_max_pct_diff=ROUND(AVG(nation_industry.max_pct_diff), 2), avg_bal=ROUND(avg_cust_bal, 2))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "market_segment": [
                            "AUTOMOBILE",
                            "BUILDING",
                            "FURNITURE",
                            "HOUSEHOLD",
                            "MACHINERY",
                        ],
                        "avg_max_pct_diff": [122.27, 122.25, 122.3, 122.23, 122.25],
                        "avg_bal": [4495.51] * 5,
                    }
                ),
                "global_double_partition_interweave_a",
            ),
            id="global_double_partition_interweave_a",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " TPCH"
                " .CALCULATE(avg_cust_bal=AVG(customers.account_balance))"
                " .customers"
                " .CALCULATE(nation_name=nation.name)"
                " .PARTITION(name='nation_industry', by=(nation_name, market_segment))"
                " .CALCULATE(market_segment, pct_diff=100.0*(AVG(customers.account_balance)-avg_cust_bal)/avg_cust_bal)"
                " .PARTITION(name='industry', by=market_segment)"
                " .CALCULATE(market_segment, max_nation_pct_diff=ROUND(MAX(nation_industry.pct_diff), 2))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "market_segment": [
                            "AUTOMOBILE",
                            "BUILDING",
                            "FURNITURE",
                            "HOUSEHOLD",
                            "MACHINERY",
                        ],
                        "max_nation_pct_diff": [3.6, 2.87, 3.56, 4.45, 3.13],
                    }
                ),
                "global_double_partition_interweave_b",
            ),
            id="global_double_partition_interweave_b",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_var_std,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["ALGERIA", "ARGENTINA"],
                        "var": [9.268000e06, 1.003823e07],
                        "std": [3044.339064, 3168.316441],
                        "sample_var": [9.290120e06, 1.006259e07],
                        "sample_std": [3047.969762, 3172.159155],
                        "pop_var": [9.268000e06, 1.003823e07],
                        "pop_std": [3044.339064, 3168.316441],
                    }
                ),
                "simple_var_std",
            ),
            id="simple_var_std",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_var_std_with_nulls,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "var_samp_0_nnull": [None],
                        "var_samp_1_nnull": [None],
                        "var_samp_2_nnull": [27206154.83045],
                        "var_pop_0_nnull": [None],
                        "var_pop_1_nnull": [0.0],
                        "var_pop_2_nnull": [13603077.415225],
                        "std_samp_0_nnull": [None],
                        "std_samp_1_nnull": [None],
                        "std_samp_2_nnull": [5215.951958],
                        "std_pop_0_nnull": [None],
                        "std_pop_1_nnull": [0.0],
                        "std_pop_2_nnull": [3688.235],
                    }
                ),
                "simple_var_std_with_nulls",
            ),
            id="simple_var_std_with_nulls",
        ),
        pytest.param(
            PyDoughPandasTest(
                quarter_function_test,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "_expr0": [1],
                        "_expr1": [1],
                        "_expr2": [1],
                        "_expr3": [2],
                        "_expr4": [2],
                        "_expr5": [2],
                        "_expr6": [3],
                        "_expr7": [3],
                        "_expr8": [3],
                        "_expr9": [4],
                        "_expr10": [4],
                        "_expr11": [4],
                        "_expr12": [1],
                        "q1_jan": ["2023-01-01"],
                        "q1_feb": ["2023-01-01"],
                        "q1_mar": ["2023-01-01"],
                        "q2_apr": ["2023-04-01"],
                        "q2_may": ["2023-04-01"],
                        "q2_jun": ["2023-04-01"],
                        "q3_jul": ["2023-07-01"],
                        "q3_aug": ["2023-07-01"],
                        "q3_sep": ["2023-07-01"],
                        "q4_oct": ["2023-10-01"],
                        "q4_nov": ["2023-10-01"],
                        "q4_dec": ["2023-10-01"],
                        "ts_q1": ["2024-01-01"],
                        "alias1": ["2023-04-01"],
                        "alias2": ["2023-07-01"],
                        "alias3": ["2023-10-01"],
                        "alias4": ["2023-01-01"],
                        "chain1": ["2023-04-02 02:00:00"],
                        "chain2": ["2023-07-01"],
                        "chain3": ["2023-10-01"],
                        "plus_1q": ["2023-04-15 12:30:45"],
                        "plus_2q": ["2023-07-15 12:30:45"],
                        "plus_3q": ["2023-10-15"],
                        "minus_1q": ["2022-10-15 12:30:45"],
                        "minus_2q": ["2022-07-15 12:30:45"],
                        "minus_3q": ["2022-04-15"],
                        "syntax1": ["2023-08-15"],
                        "syntax2": ["2024-02-15"],
                        "syntax3": ["2024-08-15"],
                        "syntax4": ["2022-08-15"],
                        "q_diff1": [1],
                        "q_diff2": [2],
                        "q_diff3": [3],
                        "q_diff4": [3],
                        "q_diff5": [4],
                        "q_diff6": [5],
                        "q_diff7": [6],
                        "q_diff8": [20],
                        "q_diff9": [-1],
                        "q_diff10": [-4],
                        "q_diff11": [1],
                        "q_diff12": [1],
                    }
                ),
                "quarter_function_test",
            ),
            id="quarter_function_test",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE("
                " n1=COUNT(customers.WHERE(MONOTONIC(500, account_balance, 600))), "
                " n2=COUNT(customers.WHERE((market_segment == 'BUILDING') & MONOTONIC(500, account_balance, 600))), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1379],
                        "n2": [268],
                    }
                ),
                "count_multiple_filters_a",
                skip_sql=True,
            ),
            id="count_multiple_filters_a",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE(MONOTONIC(500, account_balance, 600))\n"
                "c2 = customers.WHERE((market_segment == 'BUILDING') & MONOTONIC(500, account_balance, 600))\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                ").WHERE(HAS(c1))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1379],
                        "n2": [268],
                    }
                ),
                "count_multiple_filters_b",
                skip_sql=True,
            ),
            id="count_multiple_filters_b",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE(MONOTONIC(500, account_balance, 600))\n"
                "c2 = customers.WHERE((market_segment == 'BUILDING') & MONOTONIC(500, account_balance, 600))\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                ").WHERE(HAS(c2))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1379],
                        "n2": [268],
                    }
                ),
                "count_multiple_filters_c",
                skip_sql=True,
            ),
            id="count_multiple_filters_c",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE(MONOTONIC(500, account_balance, 600))\n"
                "c2 = customers.WHERE((market_segment == 'BUILDING') & MONOTONIC(500, account_balance, 600))\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                ").WHERE(HAS(c1) & HAS(c2))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1379],
                        "n2": [268],
                    }
                ),
                "count_multiple_filters_d",
                skip_sql=True,
            ),
            id="count_multiple_filters_d",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE("
                " n1=COUNT(customers.WHERE(MONOTONIC(500, account_balance, 600))), "
                " n2=COUNT(customers.WHERE(market_segment == 'BUILDING')), "
                " n3=COUNT(customers.WHERE((market_segment == 'BUILDING') & MONOTONIC(500, account_balance, 600))), "
                " n4=COUNT(customers.WHERE(MONOTONIC(500, account_balance, 600) & STARTSWITH(phone, '11'))), "
                " n5=COUNT(customers.WHERE(STARTSWITH(phone, '11') & (market_segment == 'BUILDING'))), "
                " n6=COUNT(customers.WHERE(MONOTONIC(500, account_balance, 600) & STARTSWITH(phone, '11') & (market_segment == 'BUILDING'))), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1379],
                        "n2": [30142],
                        "n3": [268],
                        "n4": [54],
                        "n5": [1261],
                        "n6": [19],
                    }
                ),
                "count_multiple_filters_e",
                skip_sql=True,
            ),
            id="count_multiple_filters_e",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE("
                " n1=COUNT(customers), "
                " n2=COUNT(customers.WHERE(market_segment == 'BUILDING')), "
                " n3=COUNT(customers.WHERE(MONOTONIC(500, account_balance, 600))), "
                " n4=COUNT(customers.WHERE(STARTSWITH(phone, '11'))), "
                " n5=COUNT(customers.WHERE(STARTSWITH(phone, '11') & (market_segment == 'BUILDING'))), "
                " n6=COUNT(customers.WHERE(STARTSWITH(phone, '11') & (market_segment == 'BUILDING') & MONOTONIC(500, account_balance, 600))), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [150000],
                        "n2": [30142],
                        "n3": [1379],
                        "n4": [5975],
                        "n5": [1261],
                        "n6": [19],
                    }
                ),
                "count_multiple_filters_f",
                skip_sql=True,
            ),
            id="count_multiple_filters_f",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE(PERCENTILE(by=account_balance.ASC()) == 100)\n"
                "c2 = customers.WHERE(nation.name == 'GERMANY').WHERE(PERCENTILE(by=account_balance.ASC()) == 100)\n"
                "c3 = customers.WHERE(nation.name == 'GERMANY')\n"
                "c4 = customers.WHERE(nation.name == 'CHINA').WHERE(PERCENTILE(by=account_balance.ASC()) == 100)\n"
                "c5 = customers.WHERE((PERCENTILE(by=account_balance.ASC()) == 100) & (nation.name == 'CHINA'))\n"
                "c6 = customers.WHERE(nation.name == 'CHINA')\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                " n4=COUNT(c4), "
                " n5=COUNT(c5), "
                " n6=COUNT(c6), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1500],
                        "n2": [59],
                        "n3": [5908],
                        "n4": [60],
                        "n5": [57],
                        "n6": [6024],
                    }
                ),
                "count_multiple_filters_g",
                skip_sql=True,
            ),
            id="count_multiple_filters_g",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(nations.customers.orders), "
                " n3=COUNT(nations.customers.orders.WHERE(order_priority == '1-URGENT')), "
                " n4=COUNT(nations.customers.orders.WHERE(order_priority == '2-HIGH')), "
                " n5=COUNT(nations.customers.orders.WHERE(order_priority == '3-MEDIUM')), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [298994, 299103, 301740, 303286, 296877],
                        "n3": [59767, 59902, 60166, 60373, 60135],
                        "n4": [59511, 60232, 60246, 60901, 59201],
                        "n5": [59597, 59230, 60485, 60375, 59036],
                    }
                ),
                "count_multiple_filters_h",
                skip_sql=True,
            ),
            id="count_multiple_filters_h",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(nations.customers.orders), "
                " n3=COUNT(nations.customers.orders.WHERE(order_priority == '1-URGENT')), "
                " n4=COUNT(nations.customers.orders.WHERE(order_priority == '2-HIGH')), "
                " n5=COUNT(nations.customers.orders.WHERE(order_priority == '3-MEDIUM')), "
                ").WHERE(HAS(nations.customers.orders.WHERE(order_priority == '2-HIGH')))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [298994, 299103, 301740, 303286, 296877],
                        "n3": [59767, 59902, 60166, 60373, 60135],
                        "n4": [59511, 60232, 60246, 60901, 59201],
                        "n5": [59597, 59230, 60485, 60375, 59036],
                    }
                ),
                "count_multiple_filters_i",
                skip_sql=True,
            ),
            id="count_multiple_filters_i",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(nations.customers.orders.WHERE(order_priority == '1-URGENT')), "
                " n3=COUNT(nations.customers.orders.WHERE(order_priority == '2-HIGH')), "
                " n4=COUNT(nations.customers.orders.WHERE(order_priority == '3-MEDIUM')), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [59767, 59902, 60166, 60373, 60135],
                        "n3": [59511, 60232, 60246, 60901, 59201],
                        "n4": [59597, 59230, 60485, 60375, 59036],
                    }
                ),
                "count_multiple_filters_j",
                skip_sql=True,
            ),
            id="count_multiple_filters_j",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(nations.customers.orders.WHERE(order_priority == '1-URGENT')), "
                " n3=COUNT(nations.customers.orders.WHERE(order_priority == '2-HIGH')), "
                " n4=COUNT(nations.customers.orders.WHERE(order_priority == '3-MEDIUM')), "
                ").WHERE(HAS(nations.customers.orders.WHERE(order_priority == '1-URGENT')))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [59767, 59902, 60166, 60373, 60135],
                        "n3": [59511, 60232, 60246, 60901, 59201],
                        "n4": [59597, 59230, 60485, 60375, 59036],
                    }
                ),
                "count_multiple_filters_k",
                skip_sql=True,
            ),
            id="count_multiple_filters_k",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(nations.customers.orders.WHERE((order_priority == '1-URGENT') | (order_priority == '2-HIGH'))), "
                " n3=COUNT(nations.customers.orders.WHERE((order_priority == '2-HIGH') | (order_priority == '3-MEDIUM'))), "
                " n4=COUNT(nations.customers.orders.WHERE((order_priority == '3-MEDIUM') | (order_priority == '4-NOT SPECIFIED'))), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [119278, 120134, 120412, 121274, 119336],
                        "n3": [119108, 119462, 120731, 121276, 118237],
                        "n4": [119665, 119193, 121015, 121129, 117975],
                    }
                ),
                "count_multiple_filters_l",
                skip_sql=True,
            ),
            id="count_multiple_filters_l",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = nations.customers.orders.WHERE((order_priority == '1-URGENT') | (order_priority == '2-HIGH'))\n"
                "c2 = nations.customers.orders.WHERE((order_priority == '2-HIGH') | (order_priority == '3-MEDIUM'))\n"
                "c3 = nations.customers.orders.WHERE((order_priority == '3-MEDIUM') | (order_priority == '4-NOT SPECIFIED'))\n"
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(c1), "
                " n3=COUNT(c2), "
                " n4=COUNT(c3), "
                ").WHERE(HAS(c1))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [119278, 120134, 120412, 121274, 119336],
                        "n3": [119108, 119462, 120731, 121276, 118237],
                        "n4": [119665, 119193, 121015, 121129, 117975],
                    }
                ),
                "count_multiple_filters_m",
                skip_sql=True,
            ),
            id="count_multiple_filters_m",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = nations.customers.orders.WHERE((order_priority == '1-URGENT') | (order_priority == '2-HIGH'))\n"
                "c2 = nations.customers.orders.WHERE((order_priority == '2-HIGH') | (order_priority == '3-MEDIUM'))\n"
                "c3 = nations.customers.orders.WHERE((order_priority == '3-MEDIUM') | (order_priority == '4-NOT SPECIFIED'))\n"
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(c1), "
                " n3=COUNT(c2), "
                " n4=COUNT(c3), "
                ").WHERE(HAS(c1) & HAS(c2))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [119278, 120134, 120412, 121274, 119336],
                        "n3": [119108, 119462, 120731, 121276, 118237],
                        "n4": [119665, 119193, 121015, 121129, 117975],
                    }
                ),
                "count_multiple_filters_n",
                skip_sql=True,
            ),
            id="count_multiple_filters_n",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = nations.customers.orders.WHERE((order_priority == '1-URGENT') | (order_priority == '2-HIGH'))\n"
                "c2 = nations.customers.orders.WHERE((order_priority == '2-HIGH') | (order_priority == '3-MEDIUM'))\n"
                "c3 = nations.customers.orders.WHERE((order_priority == '3-MEDIUM') | (order_priority == '4-NOT SPECIFIED'))\n"
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(c1), "
                " n3=COUNT(c2), "
                " n4=COUNT(c3), "
                ").WHERE(HAS(c1) & HAS(c3))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [119278, 120134, 120412, 121274, 119336],
                        "n3": [119108, 119462, 120731, 121276, 118237],
                        "n4": [119665, 119193, 121015, 121129, 117975],
                    }
                ),
                "count_multiple_filters_o",
                skip_sql=True,
            ),
            id="count_multiple_filters_o",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = nations.customers.orders.WHERE((order_priority == '1-URGENT') | (order_priority == '2-HIGH'))\n"
                "c2 = nations.customers.orders.WHERE((order_priority == '2-HIGH') | (order_priority == '3-MEDIUM'))\n"
                "c3 = nations.customers.orders.WHERE((order_priority == '3-MEDIUM') | (order_priority == '4-NOT SPECIFIED'))\n"
                "result = regions.CALCULATE("
                " region_name=name, "
                " n1=COUNT(nations.customers), "
                " n2=COUNT(c1), "
                " n3=COUNT(c2), "
                " n4=COUNT(c3), "
                ").WHERE(HAS(c1) & HAS(c2) & HAS(c3))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n1": [29764, 29952, 30183, 30197, 29904],
                        "n2": [119278, 120134, 120412, 121274, 119336],
                        "n3": [119108, 119462, 120731, 121276, 118237],
                        "n4": [119665, 119193, 121015, 121129, 117975],
                    }
                ),
                "count_multiple_filters_p",
                skip_sql=True,
            ),
            id="count_multiple_filters_p",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = orders.WHERE(order_priority == '1-URGENT')\n"
                "c2 = orders.WHERE(order_priority == '2-HIGH')\n"
                "c3 = orders.WHERE(order_priority == '3-MEDIUM')\n"
                "result = customers.WHERE(ISIN(key, [2, 3, 4, 17, 23, 26, 380, 827])).CALCULATE("
                " customer_key=key, "
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_key": [2, 3, 4, 17, 23, 26, 380, 827],
                        "n1": [4, 0, 3, 0, 2, 0, 2, 0],
                        "n2": [1, 0, 5, 0, 0, 1, 0, 4],
                        "n3": [0, 0, 7, 2, 3, 2, 0, 0],
                    }
                ),
                "count_multiple_filters_q",
                skip_sql=True,
            ),
            id="count_multiple_filters_q",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = orders.WHERE(order_priority == '1-URGENT')\n"
                "c2 = orders.WHERE(order_priority == '2-HIGH')\n"
                "c3 = orders.WHERE(order_priority == '3-MEDIUM')\n"
                "result = customers.WHERE(ISIN(key, [2, 3, 4, 17, 23, 26, 380, 827])).CALCULATE("
                " customer_key=key, "
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                ").WHERE(HAS(c1))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_key": [2, 4, 23, 380],
                        "n1": [4, 3, 2, 2],
                        "n2": [1, 5, 0, 0],
                        "n3": [0, 7, 3, 0],
                    }
                ),
                "count_multiple_filters_r",
                skip_sql=True,
            ),
            id="count_multiple_filters_r",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = orders.WHERE(order_priority == '1-URGENT')\n"
                "c2 = orders.WHERE(order_priority == '2-HIGH')\n"
                "c3 = orders.WHERE(order_priority == '3-MEDIUM')\n"
                "result = customers.WHERE(ISIN(key, [2, 3, 4, 17, 23, 26, 380, 827])).CALCULATE("
                " customer_key=key, "
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                ").WHERE(HAS(c2))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_key": [2, 4, 26, 827],
                        "n1": [4, 3, 0, 0],
                        "n2": [1, 5, 1, 4],
                        "n3": [0, 7, 2, 0],
                    }
                ),
                "count_multiple_filters_s",
                skip_sql=True,
            ),
            id="count_multiple_filters_s",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = orders.WHERE(order_priority == '1-URGENT')\n"
                "c2 = orders.WHERE(order_priority == '2-HIGH')\n"
                "c3 = orders.WHERE(order_priority == '3-MEDIUM')\n"
                "result = customers.WHERE(ISIN(key, [2, 3, 4, 17, 23, 26, 380, 827])).CALCULATE("
                " customer_key=key, "
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                ").WHERE(HAS(c3))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_key": [4, 17, 23, 26],
                        "n1": [3, 0, 2, 0],
                        "n2": [5, 0, 0, 1],
                        "n3": [7, 2, 3, 2],
                    }
                ),
                "count_multiple_filters_t",
                skip_sql=True,
            ),
            id="count_multiple_filters_t",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = orders.WHERE(order_priority == '1-URGENT')\n"
                "c2 = orders.WHERE(order_priority == '2-HIGH')\n"
                "c3 = orders.WHERE(order_priority == '3-MEDIUM')\n"
                "result = customers.WHERE(ISIN(key, [2, 3, 4, 17, 23, 26, 380, 827])).CALCULATE("
                " customer_key=key, "
                " n1=COUNT(c1), "
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                ").WHERE(HAS(c1) & HAS(c2) & HAS(c3))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_key": [4],
                        "n1": [3],
                        "n2": [5],
                        "n3": [7],
                    }
                ),
                "count_multiple_filters_u",
                skip_sql=True,
            ),
            id="count_multiple_filters_u",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE(market_segment == 'BUILDING')\n"
                "c2 = c1.WHERE(MONOTONIC(500, account_balance, 1000))\n"
                "c3 = c1.WHERE(~MONOTONIC(500, account_balance, 1000))\n"
                "result = TPCH.CALCULATE("
                " n2=COUNT(c2), "
                " n3=COUNT(c3), "
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n2": [1394],
                        "n3": [28748],
                    }
                ),
                "count_multiple_filters_v",
                skip_sql=True,
            ),
            id="count_multiple_filters_v",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE((market_segment == 'BUILDING') & STARTSWITH(phone, '30'))\n"
                "c2 = customers.WHERE((market_segment == 'BUILDING') & STARTSWITH(phone, '31'))\n"
                "c3 = customers.WHERE((market_segment == 'BUILDING') & STARTSWITH(phone, '32'))\n"
                "c4 = customers.WHERE((market_segment == 'HOUSEHOLD') & STARTSWITH(phone, '30'))\n"
                "c5 = customers.WHERE((market_segment == 'HOUSEHOLD') & STARTSWITH(phone, '31'))\n"
                "c6 = customers.WHERE((market_segment == 'HOUSEHOLD') & STARTSWITH(phone, '32'))\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1),"
                " n2=COUNT(c2),"
                " n3=COUNT(c3),"
                " n4=COUNT(c4),"
                " n5=COUNT(c5),"
                " n6=COUNT(c6),"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [1182],
                        "n2": [1230],
                        "n3": [1207],
                        "n4": [1206],
                        "n5": [1215],
                        "n6": [1265],
                    }
                ),
                "count_multiple_filters_w",
                skip_sql=True,
            ),
            id="count_multiple_filters_w",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE((market_segment == 'BUILDING') & STARTSWITH(phone, '1')).TOP_K(100, by=key.ASC())\n"
                "c2 = customers.WHERE((market_segment == 'BUILDING')).TOP_K(100, by=key.ASC())\n"
                "c3 = customers.TOP_K(100, by=key.ASC()).WHERE((market_segment == 'BUILDING') & STARTSWITH(phone, '1'))\n"
                "c4 = customers.TOP_K(100, by=key.ASC()).WHERE((market_segment == 'BUILDING'))\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1),"
                " n2=COUNT(c2),"
                " n3=COUNT(c3),"
                " n4=COUNT(c4),"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [100],
                        "n2": [100],
                        "n3": [10],
                        "n4": [20],
                    }
                ),
                "count_multiple_filters_x",
                skip_sql=True,
            ),
            id="count_multiple_filters_x",
        ),
        pytest.param(
            PyDoughPandasTest(
                "c1 = customers.WHERE((market_segment == 'BUILDING')).CALCULATE(n=RANKING(by=ROUND(account_balance/10).DESC(), allow_ties=True, dense=True)).WHERE(n==1)\n"
                "c2 = customers.WHERE((market_segment == 'BUILDING')).CALCULATE(n=RANKING(by=ROUND(account_balance/10).DESC(), allow_ties=True, dense=True)).WHERE(n==2)\n"
                "c3 = customers.CALCULATE(n=RANKING(by=ROUND(account_balance/10).DESC(), allow_ties=True, dense=True)).WHERE(n==1)\n"
                "c4 = customers.CALCULATE(n=RANKING(by=ROUND(account_balance/10).DESC(), allow_ties=True, dense=True)).WHERE(n==2)\n"
                "result = TPCH.CALCULATE("
                " n1=COUNT(c1),"
                " n2=COUNT(c2),"
                " n3=COUNT(c3),"
                " n4=COUNT(c4),"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n1": [20],
                        "n2": [44],
                        "n3": [78],
                        "n4": [161],
                    }
                ),
                "count_multiple_filters_y",
                skip_sql=True,
            ),
            id="count_multiple_filters_y",
        ),
        pytest.param(
            PyDoughPandasTest(
                order_quarter_test,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_date": ["1995-01-01"],
                        "quarter": [1],
                        "quarter_start": ["1995-01-01"],
                        "next_quarter": ["1995-04-01 00:00:00"],
                        "prev_quarter": ["1994-10-01 00:00:00"],
                        "two_quarters_ahead": ["1995-07-01 00:00:00"],
                        "two_quarters_behind": ["1994-07-01 00:00:00"],
                        "quarters_since_1995": [0],
                        "quarters_until_2000": [20],
                        "same_quarter_prev_year": ["1994-01-01 00:00:00"],
                        "same_quarter_next_year": ["1996-01-01 00:00:00"],
                    }
                ),
                "order_quarter_test",
            ),
            id="order_quarter_test",
        ),
        pytest.param(
            PyDoughPandasTest(
                double_cross,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "wk": list(range(1, 10)),
                        "n_lines": [9, 23, 58, 143, 195, 274, 348, 393, 503],
                        "n_orders": [891, 847, 870, 918, 893, 850, 854, 863, 824],
                        "lpo": [
                            0.0101,
                            0.0184,
                            0.0345,
                            0.0661,
                            0.0969,
                            0.1332,
                            0.1715,
                            0.2066,
                            0.2492,
                        ],
                    }
                ),
                "double_cross",
            ),
            id="double_cross",
        ),
        pytest.param(
            PyDoughPandasTest(
                "manufacture_counts = parts.PARTITION(name='manufacturers', by=manufacturer).CALCULATE(manufacturer, n_parts=COUNT(parts))\n"
                "industry_counts = customers.PARTITION(name='industries', by=market_segment).CALCULATE(industry=market_segment, n_custs=COUNT(customers))\n"
                "result = ("
                "    manufacture_counts"
                "    .CROSS(industry_counts)"
                "    .CALCULATE(manufacturer, n_parts, industry, n_custs)"
                ")\n"
                "",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "manufacturer": ["Manufacturer#1"] * 5
                        + ["Manufacturer#2"] * 5
                        + ["Manufacturer#3"] * 5
                        + ["Manufacturer#4"] * 5
                        + ["Manufacturer#5"] * 5,
                        "n_parts": [40084] * 5
                        + [39636] * 5
                        + [40304] * 5
                        + [39841] * 5
                        + [40135] * 5,
                        "industry": [
                            "AUTOMOBILE",
                            "BUILDING",
                            "FURNITURE",
                            "HOUSEHOLD",
                            "MACHINERY",
                        ]
                        * 5,
                        "n_custs": [29752, 30142, 29968, 30189, 29949] * 5,
                    }
                ),
                "pcrossp_a",
            ),
            id="pcrossp_a",
        ),
        pytest.param(
            PyDoughPandasTest(
                "manufacture_counts = parts.PARTITION(name='manufacturers', by=manufacturer).CALCULATE(manufacturer, n_parts=COUNT(parts))\n"
                "industry_counts = customers.PARTITION(name='industries', by=market_segment).CALCULATE(industry=market_segment, n_custs=COUNT(customers))\n"
                "result = ("
                "    industry_counts"
                "    .CROSS(manufacture_counts)"
                "    .CALCULATE(manufacturer, n_parts, industry, n_custs)"
                ")\n"
                "",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "manufacturer": ["Manufacturer#1"] * 5
                        + ["Manufacturer#2"] * 5
                        + ["Manufacturer#3"] * 5
                        + ["Manufacturer#4"] * 5
                        + ["Manufacturer#5"] * 5,
                        "n_parts": [40084] * 5
                        + [39636] * 5
                        + [40304] * 5
                        + [39841] * 5
                        + [40135] * 5,
                        "industry": [
                            "AUTOMOBILE",
                            "BUILDING",
                            "FURNITURE",
                            "HOUSEHOLD",
                            "MACHINERY",
                        ]
                        * 5,
                        "n_custs": [29752, 30142, 29968, 30189, 29949] * 5,
                    }
                ),
                "pcrossp_b",
            ),
            id="pcrossp_b",
        ),
        pytest.param(
            PyDoughPandasTest(
                "order_groupings = orders.CALCULATE(c_nation=customer.nation.name, o_year=YEAR(order_date)).WHERE(ISIN(c_nation, ['CANADA', 'ARGENTINA'])).PARTITION(name='order_groupings', by=[c_nation, o_year]).CALCULATE(c_nation, o_year)\n"
                "supplier_groupings = suppliers.CALCULATE(s_nation=nation.name).WHERE(ISIN(s_nation, ['CANADA', 'ARGENTINA'])).PARTITION(name='order_groupings', by=s_nation).CALCULATE(s_nation)\n"
                "result = ("
                "    order_groupings"
                "    .CROSS(supplier_groupings)"
                "    .WHERE(c_nation == s_nation)"
                "    .CALCULATE(c_nation, o_year)"
                ")\n"
                "",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "c_nation": ["ARGENTINA"] * 7 + ["CANADA"] * 7,
                        "o_year": [1992, 1993, 1994, 1995, 1996, 1997, 1998] * 2,
                    }
                ),
                "pcrossp_c",
            ),
            id="pcrossp_c",
        ),
        pytest.param(
            PyDoughPandasTest(
                "order_groupings = orders.CALCULATE(c_nation=customer.nation.name, o_year=YEAR(order_date)).WHERE(ISIN(c_nation, ['CANADA', 'ARGENTINA'])).PARTITION(name='order_groupings', by=[c_nation, o_year]).CALCULATE(c_nation, o_year)\n"
                "supplier_groupings = suppliers.CALCULATE(s_nation=nation.name).WHERE(ISIN(s_nation, ['CANADA', 'ARGENTINA'])).PARTITION(name='order_groupings', by=s_nation).CALCULATE(s_nation)\n"
                "result = ("
                "    supplier_groupings"
                "    .CROSS(order_groupings)"
                "    .WHERE(c_nation == s_nation)"
                "    .CALCULATE(c_nation, o_year)"
                ")\n"
                "",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "c_nation": ["ARGENTINA"] * 7 + ["CANADA"] * 7,
                        "o_year": [1992, 1993, 1994, 1995, 1996, 1997, 1998] * 2,
                    }
                ),
                "pcrossp_d",
            ),
            id="pcrossp_d",
        ),
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nation.WHERE(region.name == 'ASIA')\n"
                "result = TPCH.CALCULATE(n=COUNT(customers.WHERE(HAS(asian_nations))))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [30183],
                    }
                ),
                "redundant_has",
            ),
            id="redundant_has",
        ),
        # Nested HAS on singular chain (supplier -> nation -> region), both should optimize to INNER
        pytest.param(
            PyDoughPandasTest(
                "african_regions = region.WHERE(name == 'AFRICA')\n"
                "african_nations = nation.WHERE(HAS(african_regions))\n"
                "result = TPCH.CALCULATE(n=COUNT(suppliers.WHERE(HAS(african_nations))))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [1955],
                    }
                ),
                "redundant_has_nested",
            ),
            id="redundant_has_nested",
        ),
        # HAS on plural relationship (orders) - should NOT optimize, stays SEMI
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT(customers.WHERE(HAS(orders.WHERE(total_price > 400000)))))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [3533],
                    }
                ),
                "redundant_has_on_plural",
            ),
            id="redundant_has_on_plural",
        ),
        # HAS on singular relationship with additional filter
        pytest.param(
            PyDoughPandasTest(
                "european_nations = nation.WHERE(region.name == 'EUROPE')\n"
                "result = TPCH.CALCULATE(n=COUNT(suppliers.WHERE(HAS(european_nations))))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [1987],
                    }
                ),
                "redundant_has_singular_chain",
            ),
            id="redundant_has_singular_chain",
        ),
        # HAS on plural relationship (lineitems) - should NOT optimize, stays SEMI
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT(orders.WHERE(HAS(lines.WHERE(quantity > 49)))))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [115066],
                    }
                ),
                "redundant_has_on_plural_lineitems",
            ),
            id="redundant_has_on_plural_lineitems",
        ),
        # No optimization , stay as ANTI.
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT(suppliers.WHERE(HASNOT(nation.WHERE(region.name == 'AFRICA')))))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [8045],
                    }
                ),
                "redundant_has_not_on_singular",
            ),
            id="redundant_has_not_on_singular",
        ),
        # HAS containing CROSS with correlated filter back to outer context.
        # Customers who have a supplier from their same nation (via CROSS).
        # Should NOT optimize since CROSS creates a plural relationship.
        pytest.param(
            PyDoughPandasTest(
                "selected = customers.CALCULATE(my_nation_key=nation.key)\n"
                "result = TPCH.CALCULATE(\n"
                "    n=COUNT(selected.WHERE(HAS(\n"
                "        CROSS(suppliers).WHERE(nation.key == my_nation_key)\n"
                "    )))\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [150000],
                    }
                ),
                "has_cross_correlated",
            ),
            id="has_cross_correlated",
        ),
        # HAS containing CROSS with correlated filter and SINGULAR.
        # The filter ensures exactly one match per row, SINGULAR enforces it.
        # Optimizes to INNER JOIN since SINGULAR makes the relationship singular.
        pytest.param(
            PyDoughPandasTest(
                "selected = customers.CALCULATE(my_nation_key=nation.key)\n"
                "result = TPCH.CALCULATE(\n"
                "    n=COUNT(selected.WHERE(HAS(\n"
                "        CROSS(nations).WHERE(key == my_nation_key).SINGULAR()\n"
                "    )))\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [150000],
                    }
                ),
                "has_cross_correlated_singular",
            ),
            id="has_cross_correlated_singular",
        ),
        pytest.param(
            PyDoughPandasTest(
                bad_child_reuse_1,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "cust_key": [15980, 23828, 61453, 63655, 129934, 144232],
                        "n_orders": [8, 8, 29, 15, 22, 16],
                    }
                ),
                "bad_child_reuse_1",
            ),
            id="bad_child_reuse_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                bad_child_reuse_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "cust_key": [
                            15980,
                            23828,
                            27412,
                            39133,
                            61453,
                            63655,
                            96205,
                            129934,
                            144232,
                            148504,
                        ],
                        "n_orders": [8, 8, 17, 28, 29, 15, 21, 22, 16, 15],
                        "n_cust": [
                            5974,
                            5974,
                            5983,
                            5992,
                            5921,
                            6100,
                            6100,
                            5952,
                            5908,
                            5992,
                        ],
                    }
                ),
                "bad_child_reuse_2",
            ),
            id="bad_child_reuse_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                bad_child_reuse_3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "cust_key": [
                            15980,
                            23828,
                            27412,
                            39133,
                            61453,
                            63655,
                            96205,
                            129934,
                            144232,
                            148504,
                        ],
                        "n_orders": [8, 8, 17, 28, 29, 15, 21, 22, 16, 15],
                        "n_cust": [
                            5974,
                            5974,
                            5983,
                            5992,
                            5921,
                            6100,
                            6100,
                            5952,
                            5908,
                            5992,
                        ],
                    }
                ),
                "bad_child_reuse_3",
            ),
            id="bad_child_reuse_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                bad_child_reuse_4,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "cust_key": [
                            15980,
                            23828,
                            26876,
                            68822,
                            72359,
                            89900,
                            100214,
                            118361,
                            125284,
                            138209,
                        ],
                        "n_orders": [8, 8, 8, 9, 8, 6, 10, 8, 7, 6],
                    }
                ),
                "bad_child_reuse_4",
            ),
            id="bad_child_reuse_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                bad_child_reuse_5,
                "TPCH",
                lambda: pd.DataFrame(
                    {"key": [2487, 43044, 69321, 76146], "n_orders": [0] * 4}
                ),
                "bad_child_reuse_5",
            ),
            id="bad_child_reuse_5",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_same_keys_different_filter,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_1995": [34546133183.6],
                        "total_1996": [34609364760.86],
                    }
                ),
                "partition_same_keys_different_filter",
            ),
            id="partition_same_keys_different_filter",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_same_keys_different_filter_shared_name,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_1995": [34546133183.6],
                        "total_1996": [34609364760.86],
                    }
                ),
                "partition_same_keys_different_filter_shared_name",
            ),
            id="partition_same_keys_different_filter_shared_name",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_filter_1995_only,
                "TPCH",
                lambda: pd.DataFrame({"total_1995": [34546133183.6]}),
                "partition_filter_1995_only",
            ),
            id="partition_filter_1995_only",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_filter_1996_only,
                "TPCH",
                lambda: pd.DataFrame({"total_1996": [34609364760.86]}),
                "partition_filter_1996_only",
            ),
            id="partition_filter_1996_only",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_same_keys_same_filter,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_a": [34546133183.6],
                        "total_b": [34546133183.6],
                    }
                ),
                "partition_same_keys_same_filter",
            ),
            id="partition_same_keys_same_filter",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_same_keys_different_filter_distinct_aggs,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "min_1995": [137576.669632295],
                        "max_1995": [184446.394754171],
                        "min_1996": [151379.828894614],
                        "max_1996": [151379.828894614],
                    }
                ),
                "partition_same_keys_different_filter_distinct_aggs",
            ),
            id="partition_same_keys_different_filter_distinct_aggs",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_four_colors_same_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "max_smoke": [466],
                        "max_rose": [471],
                        "max_turquoise": [478],
                        "max_spring": [469],
                    }
                ),
                "partition_four_colors_same_keys",
            ),
            id="partition_four_colors_same_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_subset_filter,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_1995": [34546133183.6],
                        "total_1995_urgent": [6858584755.04],
                    }
                ),
                "partition_subset_filter",
            ),
            id="partition_subset_filter",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_same_filter_different_order,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_a": [34546133183.6],
                        "total_b": [34546133183.6],
                    }
                ),
                "partition_same_filter_different_order",
            ),
            id="partition_same_filter_different_order",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT(customers.WHERE(HAS(orders.WHERE(order_priority == '1-URGENT')) == 1)))",
                "TPCH",
                lambda: pd.DataFrame({"n": [92333]}),
                "has_equals_one",
            ),
            id="has_equals_one",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT(customers.WHERE(HASNOT(orders.WHERE(order_priority == '1-URGENT')) == 1)))",
                "TPCH",
                lambda: pd.DataFrame({"n": [57667]}),
                "hasnot_equals_one",
            ),
            id="hasnot_equals_one",
        ),
        pytest.param(
            PyDoughPandasTest(
                aggregation_analytics_1,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_name": [
                            "ghost cornflower purple chartreuse blue",
                            "hot maroon purple navajo floral",
                            "lavender deep powder cream orchid",
                            "navajo blush honeydew slate forest",
                            "red almond goldenrod tomato cornsilk",
                            "linen blanched mint pale blue",
                            "rose sienna maroon cornsilk azure",
                            "pale rosy blanched navy black",
                        ],
                        "revenue": [
                            0.0,
                            0.0,
                            0.0,
                            0.0,
                            0.0,
                            15376.45,
                            24876.23,
                            31277.99,
                        ],
                    }
                ),
                "aggregation_analytics_1",
                order_sensitive=True,
            ),
            id="aggregation_analytics_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                aggregation_analytics_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_name": [
                            "sky misty beige azure lace",
                            "azure pale hot ghost brown",
                            "steel sky lavender green khaki",
                            "lime lemon indian papaya wheat",
                        ],
                        "revenue": [1276.69, 11278.96, 34936.07, 35220.91],
                    }
                ),
                "aggregation_analytics_2",
                order_sensitive=True,
            ),
            id="aggregation_analytics_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                aggregation_analytics_3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_name": [
                            "lawn puff chartreuse smoke firebrick",
                            "moccasin cornsilk azure royal rose",
                            "lime blush midnight chartreuse grey",
                        ],
                        "revenue": [106.53, 158.72, 179.28],
                    }
                ),
                "aggregation_analytics_3",
                order_sensitive=True,
            ),
            id="aggregation_analytics_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                quantile_function_test_1,
                "TPCH",
                lambda: pd.DataFrame({"seventieth_order_price": [200536.2]}),
                "quantile_function_test_1",
            ),
            id="quantile_function_test_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                quantile_function_test_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                        ],
                        "nation_name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "CHINA",
                        ],
                        "orders_min": [1052.98, 1085.81, 1062.33, 1040.95, 1146.71],
                        "orders_1_percent": [
                            5999.3,
                            7003.64,
                            5048.08,
                            4057.84,
                            5441.97,
                        ],
                        "orders_10_percent": [
                            39638.93,
                            35979.56,
                            39705.76,
                            38877.67,
                            37364.74,
                        ],
                        "orders_25_percent": [
                            80248.44,
                            74602.29,
                            78630.93,
                            75621.71,
                            79468.12,
                        ],
                        "orders_median": [
                            145362.1,
                            140232.54,
                            143825.37,
                            143063.83,
                            145382.11,
                        ],
                        "orders_75_percent": [
                            219335.6,
                            216272.55,
                            212565.84,
                            215758.39,
                            216461.21,
                        ],
                        "orders_90_percent": [
                            276313.4,
                            273094.87,
                            270427.82,
                            274811.54,
                            274194.5,
                        ],
                        "orders_99_percent": [
                            363376.69,
                            359892.4,
                            360018.62,
                            359149.24,
                            358762.01,
                        ],
                        "orders_max": [
                            470709.7,
                            439803.36,
                            455713.74,
                            452718.68,
                            472728.8,
                        ],
                    }
                ),
                "quantile_function_test_2",
            ),
            id="quantile_function_test_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                quantile_function_test_3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                        ],
                        "nation_name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "CHINA",
                        ],
                        "orders_min": [1052.98, 1085.81, 1062.33, 1040.95, 1146.71],
                        "orders_1_percent": [
                            5999.3,
                            7003.64,
                            5048.08,
                            4057.84,
                            5441.97,
                        ],
                        "orders_10_percent": [
                            39638.93,
                            35979.56,
                            39705.76,
                            38877.67,
                            37364.74,
                        ],
                        "orders_25_percent": [
                            80248.44,
                            74602.29,
                            78630.93,
                            75621.71,
                            79468.12,
                        ],
                        "orders_median": [
                            145362.1,
                            140232.54,
                            143825.37,
                            143063.83,
                            145382.11,
                        ],
                        "orders_75_percent": [
                            219335.6,
                            216272.55,
                            212565.84,
                            215758.39,
                            216461.21,
                        ],
                        "orders_90_percent": [
                            276313.4,
                            273094.87,
                            270427.82,
                            274811.54,
                            274194.5,
                        ],
                        "orders_99_percent": [
                            363376.69,
                            359892.4,
                            360018.62,
                            359149.24,
                            358762.01,
                        ],
                        "orders_max": [
                            470709.7,
                            439803.36,
                            455713.74,
                            452718.68,
                            472728.8,
                        ],
                    }
                ),
                "quantile_function_test_3",
            ),
            id="quantile_function_test_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                quantile_function_test_4,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                        ],
                        "nation_name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "CHINA",
                        ],
                        "orders_min": [5390.99, 2622.17, 10183.86, 10722.74, 15050.91],
                        "orders_1_percent": [
                            5390.99,
                            2622.17,
                            10183.86,
                            10722.74,
                            15050.91,
                        ],
                        "orders_10_percent": [
                            56337.7,
                            60753.17,
                            19861.78,
                            40190.75,
                            51271.16,
                        ],
                        "orders_25_percent": [
                            93604.69,
                            106187.25,
                            76036.8,
                            65426.56,
                            85049.94,
                        ],
                        "orders_median": [
                            157615.53,
                            160145.36,
                            147766.19,
                            108165.94,
                            134156.84,
                        ],
                        "orders_75_percent": [
                            210510.63,
                            222249.89,
                            209519.89,
                            165556.88,
                            195812.23,
                        ],
                        "orders_90_percent": [
                            282754.57,
                            298230.29,
                            263862.04,
                            230003.53,
                            246470.76,
                        ],
                        "orders_99_percent": [
                            389176.08,
                            349270.55,
                            354968.79,
                            350760.86,
                            398201.08,
                        ],
                        "orders_max": [
                            389176.08,
                            349270.55,
                            354968.79,
                            350760.86,
                            398201.08,
                        ],
                    }
                ),
                "quantile_function_test_4",
            ),
            id="quantile_function_test_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                "orders_1995 = orders.WHERE(YEAR(order_date) == 1995)\n"
                "orders_1996 = orders.WHERE(YEAR(order_date) == 1996)\n"
                "\n"
                "calc_1995 = customers.CALCULATE(\n"
                "    v=SUM(orders_1995.total_price)\n"
                ")\n"
                "calc_1996 = customers.CALCULATE(\n"
                "    v=SUM(orders_1996.total_price)\n"
                ")\n"
                "\n"
                "result = TPCH.CALCULATE(\n"
                "    total_1995=SUM(calc_1995.v),\n"
                "    total_1996=SUM(calc_1996.v),\n"
                ")\n",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_1995": [34546133183.599998],
                        "total_1996": [34609364760.86],
                    }
                ),
                "child_ref_equality_calculate",
            ),
            id="child_ref_equality_calculate",
        ),
        pytest.param(
            PyDoughPandasTest(
                "orders_1995 = orders.WHERE(YEAR(order_date) == 1995)\n"
                "orders_1996 = orders.WHERE(YEAR(order_date) == 1996)\n"
                "\n"
                "customers_1995 = customers.WHERE(\n"
                "    SUM(orders_1995.total_price) > 100000\n"
                ")\n"
                "customers_1996 = customers.WHERE(\n"
                "    SUM(orders_1996.total_price) > 100000\n"
                ")\n"
                "result = TPCH.CALCULATE(\n"
                "    count_1995=COUNT(customers_1995),\n"
                "    count_1996=COUNT(customers_1996),\n"
                ")\n",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "count_1995": [77597.0],
                        "count_1996": [77765.0],
                    }
                ),
                "child_ref_equality_where",
            ),
            id="child_ref_equality_where",
        ),
        pytest.param(
            PyDoughPandasTest(
                "orders_1995 = orders.WHERE(YEAR(order_date) == 1995)\n"
                "orders_1996 = orders.WHERE(YEAR(order_date) == 1996)\n"
                "\n"
                "top_1995 = customers.TOP_K(\n"
                "    1,\n"
                "    by=(\n"
                "        SUM(orders_1995.total_price).DESC(),\n"
                "        key.ASC(),\n"
                "    )\n"
                ")\n"
                "top_1996 = customers.TOP_K(\n"
                "    1,\n"
                "    by=(\n"
                "        SUM(orders_1996.total_price).DESC(),\n"
                "        key.ASC(),\n"
                "    )\n"
                ")\n"
                "result = TPCH.CALCULATE(\n"
                "    customer_1995=MAX(top_1995.key),\n"
                "    customer_1996=MAX(top_1996.key),\n"
                ")\n",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_1995": [92734.0],
                        "customer_1996": [43645.0],
                    }
                ),
                "child_ref_equality_top_k",
            ),
            id="child_ref_equality_top_k",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = regions.CALCULATE(region_name=name, nation_names=LISTOF(nations.name)).ORDER_BY(region_name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "nation_names": [
                            ["ALGERIA", "ETHIOPIA", "KENYA", "MOROCCO", "MOZAMBIQUE"],
                            ["ARGENTINA", "BRAZIL", "CANADA", "PERU", "UNITED STATES"],
                            ["INDIA", "INDONESIA", "JAPAN", "CHINA", "VIETNAM"],
                            [
                                "FRANCE",
                                "GERMANY",
                                "ROMANIA",
                                "RUSSIA",
                                "UNITED KINGDOM",
                            ],
                            ["EGYPT", "IRAN", "IRAQ", "JORDAN", "SAUDI ARABIA"],
                        ],
                    }
                ),
                "array_data_01",
                order_sensitive=True,
                ignore_array_order=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="array_data_01",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = pydough.dataframe_collection(name='tbl', dataframe=array_df, unique_column_names=['idx'])",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "idx": [1, 2, 3, 4],
                        "arr_s": [["A"], [], ["B", "C"], ["D", "E", None, "F"]],
                        "arr_i": [[10], [], [20, 30], [40, 50, None, 60]],
                    }
                ),
                "array_data_02",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "SNOWFLAKE", "ORACLE", "MYSQL"},
                kwargs={
                    "array_df": pd.DataFrame(
                        {
                            "idx": [1, 2, 3, 4],
                            "arr_s": [["A"], [], ["B", "C"], ["D", "E", None, "F"]],
                            "arr_i": [[10], [], [20, 30], [40, 50, None, 60]],
                        }
                    )
                },
            ),
            id="array_data_02",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = pydough.dataframe_collection(name='tbl', dataframe=array_df, unique_column_names=['idx'])",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "idx": [1, 2, 3, 4],
                        "arr_f": [
                            [1.1],
                            [],
                            [-2.3, 0.0],
                            [3.14, None, float("nan"), float("inf"), float("-inf")],
                        ],
                    }
                ),
                "array_data_03",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "SNOWFLAKE", "ORACLE", "MYSQL"},
                kwargs={
                    "array_df": pd.DataFrame(
                        {
                            "idx": [1, 2, 3, 4],
                            "arr_f": [
                                [1.1],
                                [],
                                [-2.3, 0.0],
                                [3.14, None, float("nan"), float("inf"), float("-inf")],
                            ],
                        }
                    )
                },
            ),
            id="array_data_03",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = pydough.dataframe_collection(name='tbl', dataframe=array_df, unique_column_names=['idx'])",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "idx": [1, 2, 3, 4],
                        "arr_d": [
                            [datetime(2020, 1, 1, 0, 0, 0)],
                            [],
                            [
                                datetime(2021, 6, 15, 0, 0, 0),
                                datetime(2022, 12, 31, 0, 0, 0),
                            ],
                            [
                                datetime(1999, 7, 4, 0, 0, 0),
                                None,
                                datetime(2000, 1, 1, 0, 0, 0),
                            ],
                        ],
                        "arr_t": [
                            [pd.Timestamp("2020-01-01 12:00:00")],
                            [],
                            [pd.Timestamp("2021-06-15"), pd.Timestamp("2022-12-31")],
                            [
                                pd.Timestamp("1999-07-04 23:15:00"),
                                None,
                                pd.Timestamp("2000-01-01"),
                            ],
                        ],
                    }
                ),
                "array_data_04",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "SNOWFLAKE", "ORACLE", "MYSQL"},
                kwargs={
                    "array_df": pd.DataFrame(
                        {
                            "idx": [1, 2, 3, 4],
                            "arr_d": [
                                [date(2020, 1, 1)],
                                [],
                                [date(2021, 6, 15), date(2022, 12, 31)],
                                [date(1999, 7, 4), None, date(2000, 1, 1)],
                            ],
                            "arr_t": [
                                [pd.Timestamp("2020-01-01 12:00:00")],
                                [],
                                [
                                    pd.Timestamp("2021-06-15"),
                                    pd.Timestamp("2022-12-31"),
                                ],
                                [
                                    pd.Timestamp("1999-07-04 23:15:00"),
                                    None,
                                    pd.Timestamp("2000-01-01"),
                                ],
                            ],
                        }
                    )
                },
            ),
            id="array_data_04",
        ),
        pytest.param(
            PyDoughPandasTest(
                "array_data = regions.CALCULATE(region_name=name, nation_names=LISTOF(nations.name))\n"
                "result = ("
                "  array_data"
                "  .EXPLODE(nation_names, 'exploded_nations', index_name='nation_idx', value_name='nation_name', version='array', filtering=False, is_distinct=True)"
                "  .CALCULATE(region_name, nation_names, nation_name)"
                "  .ORDER_BY(region_name, nation_name)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": ["AFRICA"] * 5
                        + ["AMERICA"] * 5
                        + ["ASIA"] * 5
                        + ["EUROPE"] * 5
                        + ["MIDDLE EAST"] * 5,
                        "nation_names": (
                            [["ALGERIA", "ETHIOPIA", "KENYA", "MOROCCO", "MOZAMBIQUE"]]
                            * 5
                            + [
                                [
                                    "ARGENTINA",
                                    "BRAZIL",
                                    "CANADA",
                                    "PERU",
                                    "UNITED STATES",
                                ]
                            ]
                            * 5
                            + [["INDIA", "INDONESIA", "JAPAN", "CHINA", "VIETNAM"]] * 5
                            + [
                                [
                                    "FRANCE",
                                    "GERMANY",
                                    "ROMANIA",
                                    "RUSSIA",
                                    "UNITED KINGDOM",
                                ]
                            ]
                            * 5
                            + [["EGYPT", "IRAN", "IRAQ", "JORDAN", "SAUDI ARABIA"]] * 5
                        ),
                        "nation_name": [
                            "ALGERIA",
                            "ETHIOPIA",
                            "KENYA",
                            "MOROCCO",
                            "MOZAMBIQUE",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "PERU",
                            "UNITED STATES",
                            "CHINA",
                            "INDIA",
                            "INDONESIA",
                            "JAPAN",
                            "VIETNAM",
                            "FRANCE",
                            "GERMANY",
                            "ROMANIA",
                            "RUSSIA",
                            "UNITED KINGDOM",
                            "EGYPT",
                            "IRAN",
                            "IRAQ",
                            "JORDAN",
                            "SAUDI ARABIA",
                        ],
                    }
                ),
                "explode_01",
                order_sensitive=True,
                ignore_array_order=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_01",
        ),
        pytest.param(
            PyDoughPandasTest(
                "array_data = pydough.dataframe_collection(name='tbl', dataframe=array_df, unique_column_names=['key'])\n"
                "result = ("
                "  array_data"
                "  .CALCULATE(key, arr)"
                "  .EXPLODE(arr, 'exploded_array', index_name='arr_idx', value_name='arr_val', version='array', filtering=True, is_distinct=True)"
                "  .CALCULATE(key, arr, arr_idx, arr_val)"
                "  .ORDER_BY(key, arr_idx)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": ["A", "C", "C", "C", "C", "D", "D"],
                        "arr": [
                            [1],
                            [2, 3, None, 4],
                            [2, 3, None, 4],
                            [2, 3, None, 4],
                            [2, 3, None, 4],
                            [5, 6],
                            [5, 6],
                        ],
                        "arr_idx": [0, 0, 1, 2, 3, 0, 1],
                        "arr_val": [1, 2, 3, None, 4, 5, 6],
                    }
                ),
                "explode_02",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "SNOWFLAKE", "ORACLE", "MYSQL"},
                kwargs={
                    "array_df": pd.DataFrame(
                        {
                            "key": ["A", "B", "C", "D"],
                            "arr": [[1], [], [2, 3, None, 4], [5, 6]],
                        }
                    )
                },
            ),
            id="explode_02",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .CALCULATE(name)"
                "  .TOP_K(5, by=key.ASC())"
                "  .EXPLODE(name, 'exploded_customers', index_name='idx', value_name='val', version='string', delimiter='#')"
                "  .ORDER_BY(name, idx)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "val": [
                            "Customer",
                            "000000001",
                            "Customer",
                            "000000002",
                            "Customer",
                            "000000003",
                            "Customer",
                            "000000004",
                            "Customer",
                            "000000005",
                        ],
                        "idx": [0, 1] * 5,
                    }
                ),
                "explode_03",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_03",
        ),
        pytest.param(
            PyDoughPandasTest(
                "exploded_i = EXPLODE(name, 'exploded_names', index_name='idx', value_name='val', version='string', delimiter='I')\n"
                "exploded_e = EXPLODE(name, 'exploded_names', index_name='idx', value_name='val', version='string', delimiter='E')\n"
                "exploded_space = EXPLODE(name, 'exploded_names', index_name='idx', value_name='val', version='string', delimiter=' ')\n"
                "result = ("
                "  regions"
                "  .CALCULATE(region_name=name, n_e_chunks=COUNT(exploded_e), n_i_chunks=COUNT(exploded_i), n_space_chunks=COUNT(exploded_space))"
                "  .ORDER_BY(region_name)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_e_chunks": [1, 2, 1, 3, 3],
                        "n_i_chunks": [2, 2, 2, 1, 2],
                        "n_space_chunks": [1, 1, 1, 1, 2],
                    }
                ),
                "explode_04",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_04",
        ),
        pytest.param(
            PyDoughPandasTest(
                "exploded_data = ("
                "  EXPLODE(name, 'exploded_names', index_name='idx', value_name='val', version='string', delimiter='I')"
                "  .WHERE(HAS(nations, STARTSWITH(name, val[:1])))"
                ")\n"
                "result = ("
                "  regions"
                "  .CALCULATE(region_name=name, n_chunks=COUNT(exploded_data))"
                "  .ORDER_BY(region_name)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_chunks": [2, 2, 2, 1, 1],
                    }
                ),
                "explode_05",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_05",
            marks=pytest.mark.skip(
                "(gh #548) Skipping until PyDough supports accessing subcollections from an EXPLODE operator."
            ),
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .CALCULATE(customer_name=name)"
                "  .TOP_K(5, by=key.ASC())"
                "  .EXPLODE(name, 'exploded_customers', index_name='idx', value_name='val', version='string', delimiter='#')"
                "  .CALCULATE(idx, val)"
                "  .nation"
                "  .CALCULATE(customer_name, idx, val, nation_name=name)"
                "  .ORDER_BY(customer_name, idx)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "customer_name": ["Customer#000000001"] * 2
                        + ["Customer#000000002"] * 2
                        + ["Customer#000000003"] * 2
                        + ["Customer#000000004"] * 2
                        + ["Customer#000000005"] * 2,
                        "idx": [1, 2] * 5,
                        "val": [
                            "Customer",
                            "000000001",
                            "Customer",
                            "000000002",
                            "Customer",
                            "000000003",
                            "Customer",
                            "000000004",
                            "Customer",
                            "000000005",
                        ],
                        "nation_name": ["MOROCCO"] * 2
                        + ["JORDAN"] * 2
                        + ["ARGENTINA"] * 2
                        + ["EGYPT"] * 2
                        + ["CANADA"] * 2,
                    }
                ),
                "explode_06",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_06",
            marks=pytest.mark.skip(
                "(gh #548) Skipping until PyDough supports accessing subcollections from an EXPLODE operator."
            ),
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .CALCULATE(key, idx1, idx2, val2)"
                "  .ORDER_BY(key.ASC(), idx1.ASC(), idx2.ASC())"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 1, 1, 1, 2, 2, 3, 3, 3, 3],
                        "idx1": [0, 0, 1, 1, 0, 1, 0, 0, 1, 2],
                        "idx2": [0, 1, 0, 1, 0, 0, 0, 1, 0, 0],
                        "val2": [
                            "to the even",
                            " regular platelets",
                            " regular",
                            " ironic epitaphs nag e",
                            "l accounts",
                            " blithely ironic theodolites integrate boldly: caref",
                            " deposits eat slyly ironic",
                            " even instructions",
                            " express foxes detect slyly",
                            " blithely even accounts abov",
                        ],
                    }
                ),
                "explode_07",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_07",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=' ')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=',')"
                "  .WHERE(val3 != '')"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                "  .ORDER_BY(key.ASC(), idx1.ASC(), idx2.ASC(), idx3.ASC())"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1] * 10 + [2] * 8 + [3] * 14,
                        "idx1": [
                            0,
                            0,
                            0,
                            0,
                            0,
                            1,
                            1,
                            1,
                            1,
                            1,
                            0,
                            0,
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            1,
                            1,
                            1,
                            1,
                            2,
                            2,
                            2,
                            2,
                        ],
                        "idx2": [
                            0,
                            1,
                            2,
                            3,
                            4,
                            1,
                            2,
                            3,
                            4,
                            5,
                            0,
                            1,
                            1,
                            2,
                            3,
                            4,
                            5,
                            6,
                            1,
                            2,
                            3,
                            4,
                            5,
                            6,
                            1,
                            2,
                            3,
                            4,
                            1,
                            2,
                            3,
                            4,
                        ],
                        "idx3": [0] * 32,
                        "val3": [
                            "to",
                            "the",
                            "even",
                            "regular",
                            "platelets",
                            "regular",
                            "ironic",
                            "epitaphs",
                            "nag",
                            "e",
                            "l",
                            "accounts",
                            "blithely",
                            "ironic",
                            "theodolites",
                            "integrate",
                            "boldly:",
                            "caref",
                            "deposits",
                            "eat",
                            "slyly",
                            "ironic",
                            "even",
                            "instructions",
                            "express",
                            "foxes",
                            "detect",
                            "slyly",
                            "blithely",
                            "even",
                            "accounts",
                            "abov",
                        ],
                    }
                ),
                "explode_08",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_08",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  regions"
                "  .CALCULATE(name)"
                "  .EXPLODE(comment, 'words', value_name='val', index_name='idx', version='string', delimiter=' ')"
                "  .PARTITION(name='region_partition', by=name)"
                "  .CALCULATE(name, n_words=COUNT(words), words_list=LISTOF(words.val))"
                "  .ORDER_BY(name)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"],
                        "n_words": [17, 6, 6, 7, 13],
                        "words_list": [
                            [
                                "lar",
                                "deposits.",
                                "blithely",
                                "final",
                                "packages",
                                "cajole.",
                                "regular",
                                "waters",
                                "are",
                                "final",
                                "requests.",
                                "regular",
                                "accounts",
                                "are",
                                "according",
                                "to",
                                "",
                            ],
                            ["hs", "use", "ironic,", "even", "requests.", "s"],
                            ["ges.", "thinly", "even", "pinto", "beans", "ca"],
                            [
                                "ly",
                                "final",
                                "courts",
                                "cajole",
                                "furiously",
                                "final",
                                "excuse",
                            ],
                            [
                                "uickly",
                                "special",
                                "accounts",
                                "cajole",
                                "carefully",
                                "blithely",
                                "close",
                                "requests.",
                                "carefully",
                                "final",
                                "asymptotes",
                                "haggle",
                                "furiousl",
                            ],
                        ],
                    }
                ),
                "explode_09",
                order_sensitive=True,
                ignore_array_order=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_09",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .CALCULATE(cleaned_comment=STRIP(REPLACE(REPLACE(REPLACE(REPLACE(comment, ';', ''), ',', ''), ':', ''), '.', ''), ' '))"
                "  .EXPLODE(cleaned_comment, 'words', value_name='val', index_name='idx', version='string', delimiter=' ')"
                "  .CALCULATE(word_length=LENGTH(val))"
                "  .PARTITION(name='lengths', by=word_length)"
                "  .CALCULATE(word_length, n_words=COUNT(words), n_unique_words=NDISTINCT(words.val))"
                "  .ORDER_BY(word_length)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "word_length": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14],
                        "n_words": [
                            40111,
                            63249,
                            180758,
                            127312,
                            303297,
                            172864,
                            223795,
                            233379,
                            141958,
                            17193,
                            21597,
                            26271,
                            478,
                            168,
                        ],
                        "n_unique_words": [
                            27,
                            152,
                            298,
                            363,
                            346,
                            282,
                            226,
                            159,
                            112,
                            66,
                            38,
                            21,
                            11,
                            2,
                        ],
                    }
                ),
                "explode_10",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_10",
        ),
        pytest.param(
            PyDoughPandasTest(
                "supplier_words = ("
                "  suppliers"
                "  .CALCULATE(supp_comment=STRIP(REPLACE(REPLACE(REPLACE(REPLACE(comment, ';', ''), ',', ''), ':', ''), '.', ''), ' '))"
                "  .EXPLODE(supp_comment, 'supp_words', value_name='supp_word', index_name='supp_idx', version='string', delimiter=' ')"
                "  .PARTITION(name='s_words', by=supp_word)"
                "  .CALCULATE(supp_word)"
                ")\n"
                "customer_words = ("
                "  customers"
                "  .CALCULATE(cust_comment=STRIP(REPLACE(REPLACE(REPLACE(REPLACE(comment, ';', ''), ',', ''), ':', ''), '.', ''), ' '))"
                "  .EXPLODE(cust_comment, 'cust_words', value_name='cust_word', index_name='cust_idx', version='string', delimiter=' ')"
                "  .PARTITION(name='c_words', by=cust_word)"
                "  .CALCULATE(cust_word)"
                ")\n"
                "match_words = ("
                "  supplier_words"
                "  .WHERE(HAS(CROSS(customer_words).WHERE(supp_word == cust_word)))"
                ")\n"
                "result = TPCH.CALCULATE(n_double_words=COUNT(match_words))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_double_words": [1249],
                    }
                ),
                "explode_11",
                order_sensitive=True,
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_11",
        ),
        pytest.param(
            PyDoughPandasTest(
                "array_data = pydough.dataframe_collection(name='tbl', dataframe=array_df, unique_column_names=['key'])\n"
                "result = ("
                "  array_data"
                "  .CALCULATE(key)"
                "  .EXPLODE(arr, 'exploded_array', value_name='arr_val', version='array', filtering=True, is_distinct=True)"
                "  .PARTITION(name='groups', by=(key, arr_val))"
                "  .CALCULATE(key, arr_val)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": ["A", "C", "C", "C", "C", "D", "D"],
                        "arr_val": [1, 2, 3, None, 4, 5, 6],
                    }
                ),
                "explode_12",
                skipped_dialects={"ANSI", "SQLITE", "SNOWFLAKE", "ORACLE", "MYSQL"},
                kwargs={
                    "array_df": pd.DataFrame(
                        {
                            "key": ["A", "B", "C", "D"],
                            "arr": [[1], [], [2, 3, None, 4], [5, 6]],
                        }
                    )
                },
            ),
            id="explode_12",
        ),
        pytest.param(
            PyDoughPandasTest(
                "array_data = pydough.dataframe_collection(name='tbl', dataframe=array_df, unique_column_names=['key'])\n"
                "result = ("
                "  array_data"
                "  .CALCULATE(key)"
                "  .EXPLODE(arr, 'exploded_array', value_name='arr_val', index_name='idx', version='array', filtering=True, is_distinct=False)"
                "  .PARTITION(name='groups', by=(key, arr_val))"
                "  .CALCULATE(key, arr_val)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": ["A", "C", "C", "C", "C", "D", "D"],
                        "arr_val": [1, 2, 3, None, 4, 5, 6],
                    }
                ),
                "explode_13",
                skipped_dialects={"ANSI", "SQLITE", "SNOWFLAKE", "ORACLE", "MYSQL"},
                kwargs={
                    "array_df": pd.DataFrame(
                        {
                            "key": ["A", "B", "C", "D"],
                            "arr": [[1], [], [2, 3, None, 4, None], [5, 6, 5]],
                        }
                    )
                },
            ),
            id="explode_13",
        ),
        pytest.param(
            PyDoughPandasTest(
                "customer_words = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .WHERE(val3 != '')"
                ")\n"
                "result = ("
                "  customer_words"
                "  .BEST(per='customers', by=(idx1.ASC(), idx2.ASC(), idx3.ASC()))"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3],
                        "idx1": [0, 0, 0],
                        "idx2": [0, 0, 0],
                        "idx3": [0, 0, 1],
                        "val3": ["to", "l", "deposits"],
                    }
                ),
                "explode_14",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_14",
        ),
        pytest.param(
            PyDoughPandasTest(
                "customer_words = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .WHERE(val3 != '')"
                ")\n"
                "result = ("
                "  customer_words"
                "  .BEST(per='customers', by=(idx1.DESC(), idx2.ASC(), idx3.ASC()))"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3],
                        "idx1": [1, 1, 2],
                        "idx2": [0, 0, 0],
                        "idx3": [1, 1, 1],
                        "val3": ["regular", "blithely", "blithely"],
                    }
                ),
                "explode_15",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_15",
        ),
        pytest.param(
            PyDoughPandasTest(
                "customer_words = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .WHERE(val3 != '')"
                ")\n"
                "result = ("
                "  customer_words"
                "  .BEST(per='customers', by=(idx1.ASC(), idx2.DESC(), idx3.ASC()))"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3],
                        "idx1": [0, 0, 0],
                        "idx2": [1, 0, 1],
                        "idx3": [1, 0, 1],
                        "val3": ["regular", "l", "even"],
                    }
                ),
                "explode_16",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_16",
        ),
        pytest.param(
            PyDoughPandasTest(
                "customer_words = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .WHERE(val3 != '')"
                ")\n"
                "result = ("
                "  customer_words"
                "  .BEST(per='customers', by=(idx1.DESC(), idx2.DESC(), idx3.ASC()))"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3],
                        "idx1": [1, 1, 2],
                        "idx2": [1, 0, 0],
                        "idx3": [1, 1, 1],
                        "val3": ["ironic", "blithely", "blithely"],
                    }
                ),
                "explode_17",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_17",
        ),
        pytest.param(
            PyDoughPandasTest(
                "customer_words = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .WHERE(val3 != '')"
                ")\n"
                "result = ("
                "  customer_words"
                "  .BEST(per='exp2', by=idx3.DESC())"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 1, 1, 1, 2, 2, 3, 3, 3, 3],
                        "idx1": [0, 0, 1, 1, 0, 1, 0, 0, 1, 2],
                        "idx2": [0, 1, 0, 1, 0, 0, 0, 1, 0, 0],
                        "idx3": [2, 2, 1, 4, 1, 6, 4, 2, 4, 4],
                        "val3": [
                            "even",
                            "platelets",
                            "regular",
                            "e",
                            "accounts",
                            "caref",
                            "ironic",
                            "instructions",
                            "slyly",
                            "abov",
                        ],
                    }
                ),
                "explode_18",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_18",
        ),
        pytest.param(
            PyDoughPandasTest(
                "customer_words = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .WHERE(val3 != '')"
                ")\n"
                "result = ("
                "  customer_words"
                "  .BEST(per='exp1', by=(idx2.DESC(), idx3.DESC()))"
                "  .CALCULATE(key, idx1, idx2, idx3, val3)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 1, 2, 2, 3, 3, 3],
                        "idx1": [0, 1, 0, 1, 0, 1, 2],
                        "idx2": [1, 1, 0, 0, 1, 0, 0],
                        "idx3": [2, 4, 1, 6, 2, 4, 4],
                        "val3": [
                            "platelets",
                            "e",
                            "accounts",
                            "caref",
                            "instructions",
                            "slyly",
                            "abov",
                        ],
                    }
                ),
                "explode_19",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_19",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp', value_name='char', index_name='idx', version='string', delimiter='')"
                "  .WHERE(char != '')"
                "  .PARTITION(name='chars', by=char)"
                "  .CALCULATE(char, n=COUNT(exp))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "char": list(" ,.:abcdefghilnoprstuvxy"),
                        "exp": [
                            30,
                            3,
                            4,
                            1,
                            11,
                            4,
                            10,
                            4,
                            27,
                            2,
                            4,
                            5,
                            14,
                            16,
                            12,
                            13,
                            5,
                            11,
                            14,
                            19,
                            5,
                            4,
                            2,
                            7,
                        ],
                    }
                ),
                "explode_20",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_20",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  customers"
                "  .CALCULATE(key)"
                "  .TOP_K(3, by=key.ASC())"
                "  .EXPLODE(comment, 'exp1', value_name='val1', index_name='idx1', version='string', delimiter='.')"
                "  .EXPLODE(val1, 'exp2', value_name='val2', index_name='idx2', version='string', delimiter=',')"
                "  .EXPLODE(val2, 'exp3', value_name='val3', index_name='idx3', version='string', delimiter=' ')"
                "  .EXPLODE(val3, 'expr4', value_name='val4', index_name='idx4', version='string', delimiter='')"
                "  .WHERE(val4 != '')"
                "  .BEST(per='exp3', by=idx4.ASC())"
                "  .CALCULATE(key, idx1, idx2, idx3, idx4, val4)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            2,
                            2,
                            2,
                            2,
                            2,
                            2,
                            2,
                            2,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                            3,
                        ],
                        "idx1": [
                            0,
                            0,
                            0,
                            0,
                            0,
                            1,
                            1,
                            1,
                            1,
                            1,
                            0,
                            0,
                            1,
                            1,
                            1,
                            1,
                            1,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            1,
                            1,
                            1,
                            1,
                            2,
                            2,
                            2,
                            2,
                        ],
                        "idx2": [
                            0,
                            0,
                            0,
                            1,
                            1,
                            0,
                            1,
                            1,
                            1,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            1,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                        ],
                        "idx3": [
                            0,
                            1,
                            2,
                            1,
                            2,
                            1,
                            1,
                            2,
                            3,
                            4,
                            0,
                            1,
                            1,
                            2,
                            3,
                            4,
                            5,
                            6,
                            1,
                            2,
                            3,
                            4,
                            1,
                            2,
                            1,
                            2,
                            3,
                            4,
                            1,
                            2,
                            3,
                            4,
                        ],
                        "idx4": [0] * 32,
                        "val4": [
                            "t",
                            "t",
                            "e",
                            "r",
                            "p",
                            "r",
                            "i",
                            "e",
                            "n",
                            "e",
                            "l",
                            "a",
                            "b",
                            "i",
                            "t",
                            "i",
                            "b",
                            "c",
                            "d",
                            "e",
                            "s",
                            "i",
                            "e",
                            "i",
                            "e",
                            "f",
                            "d",
                            "s",
                            "b",
                            "e",
                            "a",
                            "a",
                        ],
                    }
                ),
                "explode_21",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_21",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  regions"
                "  .CALCULATE(name)"
                "  .EXPLODE(['A', 'E', 'I'], 'letters', value_name='letter', index_name='idx')"
                "  .CALCULATE(name, letter)"
                "  .WHERE(CONTAINS(name, letter))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "AFRICA",
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                            "MIDDLE EAST",
                            "MIDDLE EAST",
                        ],
                        "letter": [
                            "A",
                            "I",
                            "A",
                            "E",
                            "I",
                            "A",
                            "I",
                            "E",
                            "A",
                            "E",
                            "I",
                        ],
                    }
                ),
                "explode_22",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_22",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                "  TPCH"
                "  .EXPLODE('ALPHABET', 'letters', value_name='letter', index_name='idx', version='string', delimiter='')"
                "  .CALCULATE(idx, letter)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "idx": list(range(8)),
                        "letter": list("ALPHABET"),
                    }
                ),
                "explode_23",
                skipped_dialects={"ANSI", "SQLITE", "ORACLE", "MYSQL"},
            ),
            id="explode_23",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_range_1,
                "TPCH",
                lambda: pd.DataFrame({"value": range(10)}),
                "simple_range_1",
            ),
            id="simple_range_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_range_2,
                "TPCH",
                lambda: pd.DataFrame({"value": range(9, -1, -1)}),
                "simple_range_2",
            ),
            id="simple_range_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_range_3,
                "TPCH",
                lambda: pd.DataFrame({"foo": range(15, 20)}),
                "simple_range_3",
            ),
            id="simple_range_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_range_4,
                "TPCH",
                lambda: pd.DataFrame({"foo": range(10, 0, -1)}),
                "simple_range_4",
            ),
            id="simple_range_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_range_5,
                "TPCH",
                # TODO: even though generated SQL has CAST(NULL AS INT) AS x
                # it returns x as object datatype.
                # using `x: range(-1)` returns int64 so temp. using dtype=object
                lambda: pd.DataFrame({"x": pd.Series(range(-1), dtype="object")}),
                "simple_range_5",
            ),
            id="simple_range_5",
        ),
        pytest.param(
            PyDoughPandasTest(
                "r = pydough.range_collection('tbl', 'v', 0, 500, 13).CALCULATE(first_digit=INTEGER(STRING(v)[:1]))\n"
                "result = r.PARTITION(name='digits', by=first_digit).CALCULATE(first_digit, n=COUNT(tbl))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "first_digit": [0, 1, 2, 3, 4, 5, 6, 7, 9],
                        "n": [1, 9, 9, 8, 8, 1, 1, 1, 1],
                    }
                ),
                "simple_range_6",
                kwargs={"pydough": pydough},
            ),
            id="simple_range_6",
        ),
        pytest.param(
            PyDoughPandasTest(
                "r1 = pydough.range_collection('d1', 'x', 1, 7).CALCULATE(x)\n"
                "r2 = pydough.range_collection('d2', 'y', 1, 7)\n"
                "convolutions = r1.CROSS(r2).CALCULATE(s=x+y, p=x*y)\n"
                "result = convolutions.PARTITION(name='sums', by=s).CALCULATE(s, n=COUNT(d2), a=AVG(FLOAT(d2.p)))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "s": [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
                        "n": [1, 2, 3, 4, 5, 6, 5, 4, 3, 2, 1],
                        "a": [1, 2, 10 / 3, 5, 7, 28 / 3, 14, 19, 73 / 3, 30, 36],
                    }
                ),
                "simple_range_7",
                kwargs={"pydough": pydough},
            ),
            id="simple_range_7",
        ),
        pytest.param(
            PyDoughPandasTest(
                "r1 = pydough.range_collection('d1', 'x', 1, 5).CALCULATE(x)\n"
                "r2 = pydough.range_collection('d2', 'y', 1, 5).CALCULATE(y)\n"
                "r3 = pydough.range_collection('d3', 'z', 1, 5).CALCULATE(z)\n"
                "convolutions = r1.CROSS(r2).CROSS(r3).CALCULATE(s=x+y+z, p=x*y*z)\n"
                "result = convolutions.PARTITION(name='sums', by=s).CALCULATE(s, n=COUNT(d3), a=AVG(d3.p))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "s": [3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
                        "n": [1, 3, 6, 10, 12, 12, 10, 6, 3, 1],
                        "a": [1, 2, 3.5, 5.6, 9.25, 14.5, 21.9, 34, 48, 64],
                    }
                ),
                "simple_range_8",
                kwargs={"pydough": pydough},
            ),
            id="simple_range_8",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_range_9,
                "TPCH",
                lambda: pd.DataFrame(
                    {'"name space"': pd.Series(range(5), dtype="object")}
                ),
                "simple_range_9",
            ),
            id="simple_range_9",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_1,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_size": [
                            1,
                            6,
                            11,
                            16,
                            21,
                            26,
                            31,
                            36,
                            41,
                            46,
                            51,
                            56,
                            61,
                            66,
                            71,
                            76,
                            81,
                            86,
                            91,
                            96,
                        ],
                        "n_parts": [
                            228,
                            225,
                            206,
                            234,
                            228,
                            221,
                            231,
                            208,
                            245,
                            226,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                        ],
                    }
                ),
                "user_range_collection_1",
            ),
            id="user_range_collection_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "x": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
                        "n_prefix": [1, 56, 56, 55, 56, 55, 56, 55, 56, 55],
                        "n_suffix": [101, 0, 100, 0, 100, 0, 100, 0, 100, 0],
                    }
                ),
                "user_range_collection_2",
            ),
            id="user_range_collection_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "x": [0, 2, 4, 6, 8],
                        "n_prefix": [1, 56, 56, 56, 56],
                        "n_suffix": [101, 100, 100, 100, 100],
                    }
                ),
                "user_range_collection_3",
            ),
            id="user_range_collection_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_4,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_size": [1, 2, 4, 5, 6, 10],
                        "name": [
                            "azure lime burnished blush salmon",
                            "spring green chocolate azure navajo",
                            "cornflower bisque thistle floral azure",
                            "azure aquamarine tomato lace peru",
                            "antique cyan tomato azure dim",
                            "red cream rosy hot azure",
                        ],
                        "retail_price": [
                            1217.13,
                            1666.60,
                            1863.87,
                            1114.16,
                            1716.72,
                            1746.81,
                        ],
                    }
                ),
                "user_range_collection_4",
            ),
            id="user_range_collection_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_5,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "part_size": [1, 11, 21, 31, 41, 51, 6, 16, 26, 36, 46, 56],
                        "n_parts": [
                            1135,
                            1067,
                            1128,
                            1109,
                            1038,
                            0,
                            1092,
                            1154,
                            1065,
                            1094,
                            1088,
                            0,
                        ],
                    }
                ),
                "user_range_collection_5",
            ),
            id="user_range_collection_5",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_6,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": [
                            1990,
                            1991,
                            1992,
                            1993,
                            1994,
                            1995,
                            1996,
                            1997,
                            1998,
                            1999,
                            2000,
                        ],
                        "n_orders": [0, 0, 1, 2, 0, 0, 1, 1, 2, 0, 0],
                    }
                ),
                "user_range_collection_6",
            ),
            id="user_range_collection_6",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_7,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": [
                            1992,
                            1993,
                            1994,
                            1995,
                            1996,
                            1997,
                            1998,
                        ],
                        "n_orders": [
                            203737.13,
                            203737.13,
                            203737.13,
                            203737.13,
                            498914.98,
                            594563.26,
                            594563.26,
                        ],
                    }
                ),
                "user_range_collection_7",
            ),
            id="user_range_collection_7",
        ),
        pytest.param(
            PyDoughPandasTest(
                "numbers = pydough.range_collection(\n"
                '    "numbers",\n'
                '    "x",\n'
                "    9007199254740992,\n"
                "    9007199254740994,\n"
                ")\n"
                "\n"
                "integer_values = numbers.CALCULATE(\n"
                "    v=x + 1 == 9007199254740994\n"
                ")\n"
                "\n"
                "floating_values = numbers.CALCULATE(\n"
                "    v=x + 1.0 == 9007199254740994\n"
                ")\n"
                "\n"
                "result = TPCH.CALCULATE(\n"
                "    integer_count=COUNT(integer_values.WHERE(v)),\n"
                "    floating_count=COUNT(floating_values.WHERE(v)),\n"
                ")\n",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "integer_count": [1],
                        "floating_count": [0],
                    }
                ),
                "range_literal_calc_children",
            ),
            id="range_literal_calc_children",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_range_collection_8,
                "TPCH",
                lambda: pd.DataFrame({"rk": [0, 1, 2, 3, 4]}),
                "user_range_collection_8",
            ),
            id="user_range_collection_8",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_dataframe_collection_1,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "idx": range(8),
                        "color": [
                            "red",
                            "orange",
                            "yellow",
                            "green",
                            "blue",
                            "indigo",
                            "violet",
                            None,
                        ],
                    }
                ),
                "simple_dataframe_collection_1",
            ),
            id="simple_dataframe_collection_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_dataframe_collection_2,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "signup_date": pd.to_datetime(
                            [
                                "2024-01-10",
                                "2024-01-12",
                                "2024-02-01",
                                "2024-02-01",
                            ]
                        ),
                        "user_id": [1, 2, 3, 4],
                    }
                ),
                "simple_dataframe_collection_2",
            ),
            id="simple_dataframe_collection_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_dataframe_collection_3,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "user_id": [1, 2, 3, 4],
                        '"`name""["': ["Alice", "Bob", "Charlie", "David"],
                        '"space country"': ["US", "CR", "US", "MX"],
                        '"CAST"': [25, 30, 22, 30],
                    }
                ),
                "simple_dataframe_collection_3",
            ),
            id="simple_dataframe_collection_3",
        ),
        pytest.param(
            PyDoughPandasTest(
                simple_dataframe_collection_4,
                "TPCH",
                lambda: pd.DataFrame(
                    {"user_id": [1, 2, 3, 4], "country": ["US", "CR", "US", "MX"]}
                ),
                "simple_dataframe_collection_4",
            ),
            id="simple_dataframe_collection_4",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_datatypes,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "string_col": ["red", "orange", None],
                        "int_col": pd.Series(range(3), dtype="int64"),
                        "float_col": [1.5, 2.0, np.nan],
                        "nullable_int_col": pd.Series([1, None, 7]),
                        "bool_col": pd.Series([True, False, False], dtype="int64"),
                        "null_col": [None] * 3,
                        "datetime_col": pd.to_datetime(
                            ["2024-01-01", "2024-01-02", None]
                        ),
                    }
                ),
                "dataframe_collection_datatypes",
                order_sensitive=True,
            ),
            id="dataframe_collection_datatypes",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_strings,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "normal_strings": [
                            "hello",
                            "world",
                            "pydough",
                            None,
                            "test_string",
                        ],
                        "empty_string": [
                            "",
                            "not_empty",
                            "",
                            None,
                            " ",
                        ],
                        "special_characters": [
                            "'simple quoted'",
                            '"double quoted"',
                            "unicode_ß_ç_ü",
                            None,
                            "tap_space\tnewline_\n_test",
                        ],
                    }
                ),
                "dataframe_collection_strings",
            ),
            id="dataframe_collection_strings",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_numbers,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "pyd_numbers": [
                            10,
                            -3,
                            3.56,
                            np.nan,
                            None,
                        ],
                        "py_float": [
                            1.5,
                            0.0,
                            10.0001,
                            -2.25,
                            None,
                        ],
                        "np_float64": np.array(
                            [
                                1.5,
                                0.0,
                                4.4444444,
                                -2.25,
                                None,
                            ],
                            dtype="float64",
                        ),
                        "np_float32": np.array(
                            [
                                1.5,
                                3.33333,
                                0.0,
                                -2.25,
                                None,
                            ],
                            dtype="float32",
                        ),
                        "null_vs_nan": [
                            None,
                            np.nan,
                            float("nan"),
                            1.0,
                            0.0,
                        ],
                        "decimal_val": [
                            Decimal("1.50"),
                            Decimal("0.00"),
                            Decimal("-2.25"),
                            Decimal("NaN"),
                            None,
                        ],
                    }
                ),
                "dataframe_collection_numbers",
            ),
            id="dataframe_collection_numbers",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_inf,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "py_float": [
                            1.5,
                            float("nan"),
                            float("inf"),
                            float("-inf"),
                        ],
                        "np_float64": np.array(
                            [
                                -2.25,
                                np.nan,
                                np.inf,
                                -np.inf,
                            ],
                            dtype="float64",
                        ),
                        "np_float32": np.array(
                            [
                                0.0,
                                np.nan,
                                np.inf,
                                -np.inf,
                            ],
                            dtype="float32",
                        ),
                    }
                ),
                "dataframe_collection_inf",
                skipped_dialects={"MYSQL"},
            ),
            id="dataframe_collection_inf",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_cross,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "id": [1, 1, 2, 2, 3],
                        "name": ["John", "John", "Jane", "Jane", "Bob"],
                        "order_id": [101.0, 103.0, 102.0, 105.0, 104.0],
                        "amount": [250.00, 300.00, 150.50, 200.00, 450.75],
                    }
                ),
                "dataframe_collection_cross",
            ),
            id="dataframe_collection_cross",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_partition,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "product_category": ["A", "B"],
                        "avg_price": [16.495000, 28.320000],
                        "n_products": [2, 2],
                        "avg_discount": [0.10, 0.15],
                    }
                ),
                "dataframe_collection_partition",
            ),
            id="dataframe_collection_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_where,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "sup_region_name": [
                            "EUROPE",
                            "AMERICA",
                            "AFRICA",
                            "ASIA",
                            "MIDDLE EAST",
                        ],
                        "n_suppliers": [649, 387, 877, 988, 144],
                    }
                ),
                "dataframe_collection_where",
            ),
            id="dataframe_collection_where",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_where_date,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "clerk_id": [
                            "Clerk#000000456",
                            "Clerk#000000743",
                            "Clerk#000000547",
                        ],
                        "n_orders": [20, 16, 13],
                    }
                ),
                "dataframe_collection_where_date",
            ),
            id="dataframe_collection_where_date",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_top_k,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "firebrick spring powder moccasin light",
                            "light navy deep papaya olive",
                            "black rosy lemon blue gainsboro",
                            "cornsilk bisque lace slate deep",
                            "blanched firebrick royal purple chartreuse",
                        ],
                        "shipping_type": ["REG AIR", "TRUCK", "SHIP", "TRUCK", "SHIP"],
                        "extended_price": [
                            904.00,
                            905.00,
                            916.01,
                            908.00,
                            922.00,
                        ],
                        "added_discount": [0.15, 0.15, 0.16, 0.15, 0.16],
                        "final_price": [
                            768.4000,
                            769.2500,
                            769.4484,
                            771.8000,
                            774.4800,
                        ],
                    }
                ),
                "dataframe_collection_top_k",
            ),
            id="dataframe_collection_top_k",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_best,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000107698",
                            "Customer#000138094",
                            "Customer#000053551",
                            "Customer#000025090",
                            "Customer#000064043",
                        ],
                        "order_key": [5267200, 4318946, 1600323, 1591073, 823814],
                        "order_priority": [
                            "3-MEDIUM",
                            "4-NOT SPECIFIED",
                            "1-URGENT",
                            "4-NOT SPECIFIED",
                            "1-URGENT",
                        ],
                        "cheapest_order_price": [
                            901.7856,
                            902.5164,
                            910.245,
                            913.2978,
                            914.4240,
                        ],
                    }
                ),
                "dataframe_collection_best",
            ),
            id="dataframe_collection_best",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_window_functions,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000033690",
                            "Customer#000046655",
                            "Customer#000092396",
                            "Customer#000096460",
                            "Customer#000100101",
                            "Customer#000110091",
                            "Customer#000110568",
                            "Customer#000129387",
                        ],
                        "ranking_balance": [1, 2, 1, 4, 3, 2, 2, 1],
                        "n_orders": [0, 5, 8, 30, 0, 0, 0, 0],
                        "avg_month_orders": [
                            None,
                            14.2500,
                            8.7143,
                            2.4138,
                            None,
                            None,
                            None,
                            None,
                        ],
                        "avg_price_diff": [
                            None,
                            24912.557500,
                            -10995.104286,
                            -1091.415172,
                            None,
                            None,
                            None,
                            None,
                        ],
                        "proportion": [
                            0.125165,
                            0.125076,
                            0.125120,
                            0.124864,
                            0.124887,
                            0.124915,
                            0.124762,
                            0.125212,
                        ],
                        "above_avg": [1, 1, 1, 0, 0, 0, 0, 1],
                        "n_poorer": [7, 5, 6, 2, 3, 4, 1, 8],
                        "ratio": [
                            1248.953750,
                            1248.063750,
                            1248.500000,
                            1245.947500,
                            1246.173750,
                            1246.462500,
                            1244.931250,
                            1249.417500,
                        ],
                    }
                ),
                "dataframe_collection_window_functions",
            ),
            id="dataframe_collection_window_functions",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_taught_recently,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "class_name": [
                            "Programming Fundamentals",
                            "Imperative Programming",
                            "Functional Programming",
                            "Parallel Algorithms",
                            "Theoretical CS",
                        ],
                        "last_semester": ["2023-02-01"] * 5,
                        "teacher_first_name": ["Mike", "Anil", "David", "Anil", "Mike"],
                        "teacher_last_name": [
                            "Lee",
                            "Taylor",
                            "Smith",
                            "Smith",
                            "Smith",
                        ],
                    }
                ),
                "dataframe_collection_taught_recently",
            ),
            id="dataframe_collection_taught_recently",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_highest_rating,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "class_name": [
                            "Programming Fundamentals",
                            "Imperative Programming",
                            "Functional Programming",
                            "Parallel Algorithms",
                            "Theoretical CS",
                        ],
                        "last_semester": [
                            "2020-09-01",
                            "2021-02-01",
                            "2020-09-01",
                            "2021-09-01",
                            "2022-02-01",
                        ],
                        "teacher_first_name": ["Anil", "Anil", "Anil", "Mike", "David"],
                        "teacher_last_name": ["Lee", "Lee", "Taylor", "Lee", "Taylor"],
                    }
                ),
                "dataframe_collection_highest_rating",
            ),
            id="dataframe_collection_highest_rating",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_teacher_class,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "first_name": [
                            "Anil",
                            "Mike",
                            "David",
                            "Anil",
                            "Mike",
                            "David",
                            "Anil",
                            "Mike",
                            "David",
                        ],
                        "last_name": [
                            "Lee",
                            "Lee",
                            "Smith",
                            "Smith",
                            "Smith",
                            "Taylor",
                            "Taylor",
                            "Thomas",
                            "Thomas",
                        ],
                        "recent_semester": [
                            "2022-09-01",
                            "2023-02-01",
                            "2023-02-01",
                            "2023-02-01",
                            "2023-02-01",
                            "2022-02-01",
                            "2023-02-01",
                            "2022-09-01",
                            "2022-09-01",
                        ],
                        "class_name": [
                            "Theoretical CS",
                            "Programming Fundamentals",
                            "Functional Programming",
                            "Parallel Algorithms",
                            "Theoretical CS",
                            "Theoretical CS",
                            "Imperative Programming",
                            "Imperative Programming",
                            "Parallel Algorithms",
                        ],
                    }
                ),
                "dataframe_collection_teacher_class",
            ),
            id="dataframe_collection_teacher_class",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_teacher_lowest_rating,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "first_name": [
                            "Anil",
                            "Mike",
                            "David",
                            "Anil",
                            "Mike",
                            "David",
                            "Anil",
                            "Mike",
                            "David",
                        ],
                        "last_name": [
                            "Lee",
                            "Lee",
                            "Smith",
                            "Smith",
                            "Smith",
                            "Taylor",
                            "Taylor",
                            "Thomas",
                            "Thomas",
                        ],
                        "rating": [
                            11.58,
                            9.22,
                            11.27,
                            10.97,
                            4.99,
                            7.87,
                            11.93,
                            6.75,
                            3.94,
                        ],
                        "class_name": [
                            "Imperative Programming",
                            "Imperative Programming",
                            "Programming Fundamentals",
                            "Functional Programming",
                            "Theoretical CS",
                            "Theoretical CS",
                            "Functional Programming",
                            "Theoretical CS",
                            "Imperative Programming",
                        ],
                    }
                ),
                "dataframe_collection_teacher_lowest_rating",
            ),
            id="dataframe_collection_teacher_lowest_rating",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_language_highest_rating,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "language": ["C", "Python", "SML"],
                        "rating": [11.58, 11.39, 11.93],
                        "first_name": ["Anil", "Anil", "Anil"],
                        "last_name": ["Lee", "Lee", "Taylor"],
                    }
                ),
                "dataframe_collection_language_highest_rating",
            ),
            id="dataframe_collection_language_highest_rating",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_teacher_count,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "first_name": [
                            "Anil",
                            "Anil",
                            "Anil",
                            "David",
                            "David",
                            "David",
                            "Mike",
                            "Mike",
                            "Mike",
                        ],
                        "last_name": [
                            "Lee",
                            "Smith",
                            "Taylor",
                            "Smith",
                            "Taylor",
                            "Thomas",
                            "Lee",
                            "Smith",
                            "Thomas",
                        ],
                        "n_teachers": [25, 25, 25, 15, 10, 10, 15, 15, 10],
                    }
                ),
                "dataframe_collection_teacher_count",
            ),
            id="dataframe_collection_teacher_count",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_unique_partition,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "first_name": [
                            "Anil",
                            "Anil",
                            "Anil",
                            "David",
                            "David",
                            "David",
                            "Ian",
                            "Ian",
                            "Ian",
                            "Mike",
                            "Mike",
                            "Mike",
                        ],
                        "last_name": [
                            "Lee",
                            "Smith",
                            "Taylor",
                            "Smith",
                            "Taylor",
                            "Thomas",
                            "Lee",
                            "Taylor",
                            "Thomas",
                            "Lee",
                            "Smith",
                            "Thomas",
                        ],
                    }
                ),
                "dataframe_collection_unique_partition",
            ),
            id="dataframe_collection_unique_partition",
        ),
        pytest.param(
            PyDoughPandasTest(
                dataframe_collection_correlation,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "class_name": [
                            "Programming Fundamentals",
                            "Imperative Programming",
                            "Functional Programming",
                            "Parallel Algorithms",
                            "Theoretical CS",
                        ],
                        "language": ["Python", "C", "SML", "SML", None],
                        "n_other_classes": [0, 0, 1, 1, 0],
                    }
                ),
                "dataframe_collection_correlation",
            ),
            id="dataframe_collection_correlation",
        ),
        # Tests for distinct user-generated collections sharing an ancestor
        # context must not be incorrectly treated as equal/reused.
        pytest.param(
            PyDoughPandasTest(
                user_collection_distinct_ranges_count,
                "TPCH",
                lambda: pd.DataFrame({"count_first": [3], "count_second": [4]}),
                "user_collection_distinct_ranges_count",
            ),
            id="user_collection_distinct_ranges_count",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_collection_distinct_ranges_sum,
                "TPCH",
                lambda: pd.DataFrame({"sum_first": [6], "sum_second": [46]}),
                "user_collection_distinct_ranges_sum",
            ),
            id="user_collection_distinct_ranges_sum",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_collection_same_name_ranges,
                "TPCH",
                lambda: pd.DataFrame({"sum_first": [6], "sum_second": [46]}),
                "user_collection_same_name_ranges",
            ),
            id="user_collection_same_name_ranges",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_collection_distinct_range_schemas,
                "TPCH",
                lambda: pd.DataFrame({"sum_first": [6], "sum_second": [46]}),
                "user_collection_distinct_range_schemas",
            ),
            id="user_collection_distinct_range_schemas",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_collection_same_name_dataframes,
                "TPCH",
                lambda: pd.DataFrame({"sum_first": [6], "sum_second": [60]}),
                "user_collection_same_name_dataframes",
            ),
            id="user_collection_same_name_dataframes",
        ),
        pytest.param(
            PyDoughPandasTest(
                user_collection_distinct_name_dataframes,
                "TPCH",
                lambda: pd.DataFrame({"sum_first": [6], "sum_second": [60]}),
                "user_collection_distinct_name_dataframes",
            ),
            id="user_collection_distinct_name_dataframes",
        ),
        # base case (should rewrite)
        pytest.param(
            PyDoughPandasTest(
                "selected_orders = orders.WHERE((order_priority == '1-URGENT') & (YEAR(order_date) == 1994))\n"
                "result = TPCH.CALCULATE(n=COUNT(customers.WHERE(HAS(selected_orders))))",
                "TPCH",
                lambda: pd.DataFrame({"n": [36049]}),
                "rewrite_count_semi",
            ),
            id="rewrite_count_semi",
        ),
        # (should rewrite)
        pytest.param(
            PyDoughPandasTest(
                "customers_china = customers.WHERE((nation.region.name == 'ASIA') & (nation.name == 'CHINA'))\n"
                "result = TPCH.CALCULATE(n=COUNT(customers_china))",
                "TPCH",
                lambda: pd.DataFrame({"n": [6024]}),
                "rewrite_count_complex_lhs",
            ),
            id="rewrite_count_complex_lhs",
        ),
        # LEFT->RIGHT=PLURAL_FILTER, RIGHT->LEFT=SINGULAR_FILTER (should not rewrite)
        pytest.param(
            PyDoughPandasTest(
                "nations_europe = nations.WHERE(region.name == 'EUROPE')\n"
                "building_customers = customers.WHERE(market_segment == 'BUILDING')\n"
                "result = TPCH.CALCULATE(n=COUNT(nations_europe.WHERE(HAS(building_customers))))",
                "TPCH",
                lambda: pd.DataFrame({"n": [5]}),
                "rewrite_count_pf_sf",
            ),
            id="rewrite_count_pf_sf",
        ),
        # LEFT->RIGHT=PLURAL_FILTER, RIGHT->LEFT=SINGULAR_ACCESS(should rewrite)
        pytest.param(
            PyDoughPandasTest(
                "customers_selected = customers.WHERE((market_segment == 'AUTOMOBILE') & (account_balance < -975))\n"
                "result = TPCH.CALCULATE(n=COUNT(nations.WHERE(HAS(customers_selected))))",
                "TPCH",
                lambda: pd.DataFrame({"n": [23]}),
                "rewrite_count_pf_sa",
            ),
            id="rewrite_count_pf_sa",
        ),
        # LEFT->RIGHT=SINGULAR_FILTER, RIGHT->LEFT=PLURAL_FILTER (should not rewrite)
        # LHS matches at most one RHS row, RHS matches multiple LHS rows (some filters)
        pytest.param(
            PyDoughPandasTest(
                "customer_segmented = customer.WHERE((market_segment == 'AUTOMOBILE'))\n"
                "orders_selected = orders.WHERE((order_status == 'F'))\n"
                "result = TPCH.CALCULATE(n=COUNT(orders_selected.WHERE(HAS(customer_segmented))))",
                "TPCH",
                lambda: pd.DataFrame({"n": [145055]}),
                "rewrite_count_sf_pf",
            ),
            id="rewrite_count_sf_pf",
        ),
        # LEFT->RIGHT=SINGULAR_FILTER, RIGHT->LEFT=PLURAL_ACCESS (should not rewrite)
        pytest.param(
            PyDoughPandasTest(
                "parts_selected = part.WHERE(brand == 'Brand#23')\n"
                "result = TPCH.CALCULATE(n=COUNT(supply_records.WHERE(HAS(parts_selected))))",
                "TPCH",
                lambda: pd.DataFrame({"n": [31480]}),
                "rewrite_count_sf_pa",
            ),
            id="rewrite_count_sf_pa",
        ),
        pytest.param(
            PyDoughPandasTest(
                "selected_orders = customers.CALCULATE(c_key=key).orders.WHERE((order_priority == '1-URGENT') & (YEAR(order_date) == 1994))\n"
                "result = TPCH.CALCULATE(min_k=MIN(selected_orders.c_key), max_k=MAX(selected_orders.c_key), n=COUNT(selected_orders))",
                "TPCH",
                lambda: pd.DataFrame({"min_k": [2], "max_k": [149998], "n": [45877]}),
                "rewrite_min_inner",
            ),
            id="rewrite_min_inner",
        ),
        pytest.param(
            PyDoughPandasTest(
                "selected_orders = orders.WHERE((order_priority == '1-URGENT') & (YEAR(order_date) == 1994))\n"
                "result = TPCH.CALCULATE(min_k=MIN(customers.WHERE(HAS(selected_orders)).key))",
                "TPCH",
                lambda: pd.DataFrame({"min_k": [2]}),
                "rewrite_min_inner_rhs",
            ),
            id="rewrite_min_inner_rhs",
        ),
        pytest.param(
            PyDoughPandasTest(
                "selected_orders = orders.WHERE((clerk == 'Clerk#000000470') & (total_price == 252004.18))\n"
                "result = TPCH.CALCULATE(any_customer=ANYTHING(customers.WHERE(HAS(selected_orders)).name))",
                "TPCH",
                lambda: pd.DataFrame({"any_customer": ["Customer#000039136"]}),
                "rewrite_any_inner_rhs",
            ),
            id="rewrite_any_inner_rhs",
        ),
        pytest.param(
            PyDoughPandasTest(
                "nations_with_i = nations.WHERE(STARTSWITH(name, 'I'))\n"
                "result = TPCH.CALCULATE(min_region=MIN(regions.WHERE(HAS(nations_with_i)).key))",
                "TPCH",
                lambda: pd.DataFrame({"min_region": [2]}),
                "rewrite_min_region",
            ),
            id="rewrite_min_region",
        ),
        pytest.param(
            PyDoughPandasTest(
                "selected_orders = orders.WHERE(YEAR(order_date) == 1998).TOP_K(5, by=customer_key)\n"
                "result = selected_orders.CALCULATE(\n"
                "   order_date,\n"
                "   month_name_str=MONTHNAME('1995-10-26'),\n"
                "   month_name_col=MONTHNAME(order_date),\n"
                "   month_col_added=MONTHNAME(DATETIME(order_date, '+3 months')),\n"
                "   month_str_subs=MONTHNAME(DATETIME('1995-10-26', '-5 MONTH')),\n"
                "   month_now=MONTHNAME('now'),\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "order_date": [
                            "1998-05-16",
                            "1998-07-24",
                            "1998-02-18",
                            "1998-02-04",
                            "1998-01-01",
                        ],
                        "month_name_str": ["Oct", "Oct", "Oct", "Oct", "Oct"],
                        "month_name_col": ["May", "Jul", "Feb", "Feb", "Jan"],
                        "month_col_added": ["Aug", "Oct", "May", "May", "Apr"],
                        "month_str_subs": ["May", "May", "May", "May", "May"],
                        "month_now": [datetime.now().strftime("%b")] * 5,
                    }
                ),
                "monthname_function_1",
            ),
            id="monthname_function_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   customers\n"
                "   .CALCULATE(cmkt=market_segment, cnam=name)\n"
                "   .nation\n"
                "   .CALCULATE(nnam=name)\n"
                "   .PARTITION(name='nation_industry_group', by=(cmkt, nnam))\n"
                "   .CALCULATE(n_cust=COUNT(nation))\n"
                "   .nation\n"
                "   .region\n"
                "   .CALCULATE(r_name=name, n_name=nnam, c_industry=cmkt, c_name=cnam, n=n_cust)\n"
                "   .TOP_K(3, by=(n.DESC(), c_name.ASC()))\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "r_name": ["EUROPE"] * 3,
                        "n_name": ["ROMANIA"] * 3,
                        "c_industry": ["MACHINERY"] * 3,
                        "c_name": [
                            "Customer#000000043",
                            "Customer#000000208",
                            "Customer#000000372",
                        ],
                        "n": [1273] * 3,
                    }
                ),
                "partition_name_above_below",
                order_sensitive=True,
            ),
            id="partition_name_above_below",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   customers\n"
                "   .CALCULATE(\n"
                "      n_nationkey=JOIN_STRINGS(' - ', nation.name, nation.region.name),\n"
                "      region_name=nation.region.name,\n"
                "   )\n"
                "   .PARTITION(name='groups', by=(n_nationkey, region_name))\n"
                "   .CALCULATE(\n"
                "      n_nationkey,\n"
                "      region_name,\n"
                "      avg_balance=ROUND(AVG(customers.account_balance), 2),\n"
                "   )\n"
                "   .TOP_K(5, by=n_nationkey.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_nationkey": [
                            "ALGERIA - AFRICA",
                            "ARGENTINA - AMERICA",
                            "BRAZIL - AMERICA",
                            "CANADA - AMERICA",
                            "CHINA - ASIA",
                        ],
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "AMERICA",
                            "AMERICA",
                            "ASIA",
                        ],
                        "avg_balance": [
                            4442.70,
                            4485.00,
                            4471.02,
                            4489.26,
                            4438.95,
                        ],
                    }
                ),
                "project_join_transpose_name_collision_1",
                order_sensitive=True,
            ),
            id="project_join_transpose_name_collision_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   customers\n"
                "   .CALCULATE(\n"
                "      n_nationkey=JOIN_STRINGS(' - ', nation.name, nation.region.name),\n"
                "   )\n"
                "   .PARTITION(name='groups', by=n_nationkey)\n"
                "   .CALCULATE(\n"
                "      n_nationkey,\n"
                "      avg_balance=ROUND(AVG(customers.account_balance), 2),\n"
                "   )\n"
                "   .TOP_K(5, by=n_nationkey.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_nationkey": [
                            "ALGERIA - AFRICA",
                            "ARGENTINA - AMERICA",
                            "BRAZIL - AMERICA",
                            "CANADA - AMERICA",
                            "CHINA - ASIA",
                        ],
                        "avg_balance": [
                            4442.70,
                            4485.00,
                            4471.02,
                            4489.26,
                            4438.95,
                        ],
                    }
                ),
                "project_join_transpose_name_collision_2",
                order_sensitive=True,
            ),
            id="project_join_transpose_name_collision_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   customers\n"
                "   .WHERE(account_balance < 0)\n"
                "   .CALCULATE(cmkt=market_segment, cnam=name)\n"
                "   .nation\n"
                "   .CALCULATE(nnam=name)\n"
                "   .PARTITION(name='nation_industry_group', by=(cmkt, nnam))\n"
                "   .CALCULATE(n_cust=COUNT(nation))\n"
                "   .nation\n"
                "   .CALCULATE(n_name=nnam, c_industry=cmkt, c_name=cnam, n=n_cust, n_seg=COUNT(customers.WHERE((account_balance < 0) & (market_segment==cmkt))))\n"
                "   .TOP_K(3, by=(n_cust.DESC(), c_name.ASC()))\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_name": ["IRAN"] * 3,
                        "c_industry": ["HOUSEHOLD"] * 3,
                        "c_name": [
                            "Customer#000002005",
                            "Customer#000002193",
                            "Customer#000002658",
                        ],
                        "n_cust": [144] * 3,
                        "n_seg": [144] * 3,
                    }
                ),
                "partition_name_above_agg",
                order_sensitive=True,
            ),
            id="partition_name_above_agg",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   customers\n"
                "   .WHERE(account_balance < 0)\n"
                "   .CALCULATE(cmkt=market_segment, cnam=name)\n"
                "   .nation\n"
                "   .CALCULATE(nnam=name)\n"
                "   .PARTITION(name='nation_industry_group', by=(cmkt, nnam))\n"
                "   .CALCULATE(n_cust=COUNT(nation))\n"
                "   .nation\n"
                "   .BEST(per='nation_industry_group', by=cnam.ASC())\n"
                "   .CALCULATE(n_name=nnam, c_industry=cmkt, c_name=cnam, n=n_cust, n_seg=COUNT(customers.WHERE((account_balance < 0) & (market_segment==cmkt))))\n"
                "   .TOP_K(3, by=(n_cust.DESC(), c_name.ASC()))\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_name": ["IRAN", "CANADA", "ROMANIA"],
                        "c_industry": ["HOUSEHOLD", "BUILDING", "MACHINERY"],
                        "c_name": [
                            "Customer#000002005",
                            "Customer#000000064",
                            "Customer#000000372",
                        ],
                        "n_cust": [144, 129, 129],
                        "n_seg": [144, 129, 129],
                    }
                ),
                "partition_name_above_uni_agg",
                order_sensitive=True,
            ),
            id="partition_name_above_uni_agg",
        ),
        pytest.param(
            PyDoughPandasTest(
                iff_with_aggregates_on_different_collections,
                "TPCH",
                lambda: pd.DataFrame({"output": [10000]}),
                "iff_with_aggregates_on_different_collections",
            ),
            id="iff_with_aggregates_on_different_collections",
        ),
        pytest.param(
            PyDoughPandasTest(
                "# Get order years\n"
                "distinct_years = orders.CALCULATE(\n"
                "    order_year=YEAR(order_date)\n"
                ").PARTITION(\n"
                "    name='years', by=order_year\n"
                ").CALCULATE(\n"
                "    year=order_year\n"
                ")\n"
                "# Get customer base\n"
                "cust_base = customers.CALCULATE(\n"
                "    c_id=key,\n"
                ")\n"
                "# CROSS join customer base with distinct years to get all combinations of customers and years\n"
                "cust_years = cust_base.CROSS(distinct_years)\n"
                "# Reproduce issue\n"
                "result = cust_years.CALCULATE(\n"
                "    year=year,\n"
                "    bug=SUM(orders.WHERE(YEAR(order_date) == year).lines.extended_price)\n"
                ").TOP_K(5, by=bug.DESC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": [1996, 1996, 1996, 1996, 1996],
                        "bug": [
                            3.502894e10,
                            3.502894e10,
                            3.502894e10,
                            3.502894e10,
                            3.502894e10,
                        ],
                    }
                ),
                "compound_ref_correlation_extraction",
            ),
            id="compound_ref_correlation_extraction",
        ),
        pytest.param(
            PyDoughPandasTest(
                replace_non_string_arg,
                "TPCH",
                lambda: pd.DataFrame({"clean_key": ["2", "3", "4", "5", "one"]}),
                "replace_non_string_arg",
            ),
            id="replace_non_string_arg",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_key_name_collision,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2],
                        "total": [587762.91, 1028273.43],
                    }
                ),
                "partition_key_name_collision",
            ),
            id="partition_key_name_collision",
        ),
        pytest.param(
            PyDoughPandasTest(
                shadowed_calc_term,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3, 4, 5],
                        "x": [
                            "23-644-998-4944",
                            "20-715-308-7926",
                            "25-884-345-1592",
                            "20-500-807-1549",
                            "30-452-969-2072",
                        ],
                    }
                ),
                "shadowed_calc_term",
            ),
            id="shadowed_calc_term",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_child_inherited_term,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "rkey": [0, 1, 2, 3, 4],
                        "region_name": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "n_nations": [5, 5, 5, 5, 5],
                    }
                ),
                "partition_child_inherited_term",
            ),
            id="partition_child_inherited_term",
        ),
        pytest.param(
            PyDoughPandasTest(
                partition_filtered_nested_subcollection_count,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "k": ["x"],
                        "n_orders": [999334],
                        "n_lines": [5040415],
                    }
                ),
                "partition_filtered_nested_subcollection_count",
            ),
            id="partition_filtered_nested_subcollection_count",
        ),
        pytest.param(
            PyDoughPandasTest(
                chained_partition_transformed_key,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "algeria",
                            "argentina",
                            "brazil",
                            "canada",
                            "china",
                            "egypt",
                            "ethiopia",
                            "france",
                            "germany",
                            "india",
                            "indonesia",
                            "iran",
                            "iraq",
                            "japan",
                            "jordan",
                            "kenya",
                            "morocco",
                            "mozambique",
                            "peru",
                            "romania",
                            "russia",
                            "saudi arabia",
                            "united kingdom",
                            "united states",
                            "vietnam",
                        ],
                    }
                ),
                "chained_partition_transformed_key",
            ),
            id="chained_partition_transformed_key",
        ),
        pytest.param(
            PyDoughPandasTest(
                group_by_key_repeated_alias,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": list(range(25)),
                        "key_again": list(range(25)),
                        "cnt": [
                            5925,
                            5975,
                            5999,
                            6020,
                            5995,
                            5952,
                            6100,
                            5908,
                            6042,
                            6161,
                            6009,
                            5963,
                            5948,
                            6033,
                            5992,
                            5921,
                            5974,
                            5975,
                            6024,
                            6100,
                            5904,
                            6008,
                            6078,
                            6011,
                            5983,
                        ],
                    }
                ),
                "group_by_key_repeated_alias",
            ),
            id="group_by_key_repeated_alias",
        ),
        pytest.param(
            PyDoughPandasTest(
                cross_table_scan_reverse_singular,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "k": [0, 1],
                        "total": [133967761.21, 133967761.21],
                    }
                ),
                "cross_table_scan_reverse_singular",
            ),
            id="cross_table_scan_reverse_singular",
        ),
        pytest.param(
            PyDoughPandasTest(
                cross_table_scan_child_aggregation,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "moment_id": [1, 1, 2, 2, 3, 3],
                        "customer_id": [1, 2, 1, 2, 1, 2],
                        "total_ever": [
                            587762.91,
                            1028273.4299999999,
                            587762.91,
                            1028273.4299999999,
                            587762.91,
                            1028273.4299999999,
                        ],
                    }
                ),
                "cross_table_scan_child_aggregation",
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="cross_table_scan_child_aggregation",
        ),
        pytest.param(
            PyDoughPandasTest(
                cross_generated_collection_reverse_singular,
                "TPCH",
                lambda: pd.DataFrame({"k": [0, 1], "x": [0, 0]}),
                "cross_generated_collection_reverse_singular",
            ),
            id="cross_generated_collection_reverse_singular",
        ),
        pytest.param(
            PyDoughPandasTest(
                window_kwargs_child_reuse,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "total_prev1": [27446089],
                        "total_prev2": [22637897],
                        "total_default100": [27446189],
                        "total_default100_reordered": [27446189],
                        "max_pct2": [2],
                        "max_pct3": [3],
                        "total_relsum_prev": [60025687],
                        "total_relsum_cum": [148331483],
                    }
                ),
                "window_kwargs_child_reuse",
            ),
            id="window_kwargs_child_reuse",
        ),
        pytest.param(
            PyDoughPandasTest(
                nested_decorrelation_cumulative_thresholds,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "k": [0, 1, 2, 3, 4],
                        "total_value": [
                            0.0,
                            181861.27,
                            363722.54,
                            363722.54,
                            363722.54,
                        ],
                    }
                ),
                "nested_decorrelation_cumulative_thresholds",
            ),
            id="nested_decorrelation_cumulative_thresholds",
        ),
        pytest.param(
            PyDoughPandasTest(
                nested_decorrelation_multiple_aggregates,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "k": [0, 1, 2, 3, 4],
                        "total_value": [
                            0.0,
                            181861.27,
                            181861.27,
                            181861.27,
                            181861.27,
                        ],
                        "part_usage_score": [0, 194, 194, 194, 194],
                    }
                ),
                "nested_decorrelation_multiple_aggregates",
            ),
            id="nested_decorrelation_multiple_aggregates",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = order_priorities",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "1-URGENT",
                            "2-HIGH",
                            "3-MEDIUM",
                            "4-NOT SPECIFIED",
                            "5-LOW",
                        ],
                        "value": [1, 2, 3, 4, 5],
                    }
                ),
                "sql_macro_01",
            ),
            id="sql_macro_01",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = order_priorities.TOP_K(3, by=value.ASC()).CALCULATE(name, n_orders=COUNT(orders))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": ["1-URGENT", "2-HIGH", "3-MEDIUM"],
                        "n_orders": [300343, 300091, 298723],
                    }
                ),
                "sql_macro_02",
                order_sensitive=True,
            ),
            id="sql_macro_02",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = TPCH.CALCULATE(n=COUNT(colors))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [92],
                    }
                ),
                "sql_macro_03",
            ),
            id="sql_macro_03",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = colors.CALCULATE(color, n=COUNT(parts)).TOP_K(3, by=(n.DESC(), color.ASC()))",
                "TPCH",
                lambda: pd.DataFrame(
                    {"color": ["tomato", "cyan", "tan"], "n": [11150, 11082, 11075]}
                ),
                "sql_macro_04",
                order_sensitive=True,
            ),
            id="sql_macro_04",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = parts.TOP_K(3, by=key.ASC()).CALCULATE(name, a=MIN(colors.color), b=MAX(colors.color))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "goldenrod lavender spring chocolate lace",
                            "blush thistle blue yellow saddle",
                            "spring green yellow purple cornsilk",
                        ],
                        "a": ["chocolate", "blue", "cornsilk"],
                        "b": ["spring", "yellow", "yellow"],
                    }
                ),
                "sql_macro_05",
                order_sensitive=True,
            ),
            id="sql_macro_05",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = months.TOP_K(5, by=month.ASC()).CALCULATE(month, orders=COUNT(orders_made_in_month), lines_shipped=COUNT(lines_shipped_in_month), lines_committed=COUNT(lines_committed_in_month), lines_received=COUNT(lines_received_in_month))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "months": list(
                            pd.date_range("1-1-1992", "5-1-1992", freq="MS")
                        ),
                        "orders": [
                            19330,
                            18058,
                            19353,
                            18600,
                            19197,
                        ],
                        "lines_shipped": [
                            9524,
                            26740,
                            48238,
                            65233,
                            76368,
                        ],
                        "lines_committed": [
                            38,
                            19111,
                            58025,
                            75054,
                            76781,
                        ],
                        "lines_received": [
                            3018,
                            17633,
                            37986,
                            56013,
                            73290,
                        ],
                    }
                ),
                "sql_macro_06",
                order_sensitive=True,
            ),
            id="sql_macro_06",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = colors.TOP_K(5, by=color.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "colors": ["almond", "antique", "aquamarine", "azure", "beige"],
                    }
                ),
                "sql_macro_07",
                order_sensitive=True,
            ),
            id="sql_macro_07",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = colors.TOP_K(5, by=color.ASC()).CALCULATE(color, n_parts=COUNT(parts))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "colors": ["almond", "antique", "aquamarine", "azure", "beige"],
                        "n_parts": [10970, 10869, 10727, 10880, 10876],
                    }
                ),
                "sql_macro_08",
                order_sensitive=True,
            ),
            id="sql_macro_08",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " colors"
                " .CALCULATE(color)"
                " .TOP_K(5, by=color.ASC())"
                " .parts"
                " .BEST(by=(retail_price.DESC(), key.ASC()), per='colors')"
                " .CALCULATE(color, key, retail_price)"
                " .ORDER_BY(color.ASC())"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "colors": ["almond", "antique", "aquamarine", "azure", "beige"],
                        "key": [198999, 198999, 196999, 198999, 191998],
                        "retail_price": [2097.99, 2097.99, 2095.99, 2097.99, 2089.99],
                    }
                ),
                "sql_macro_09",
                order_sensitive=True,
            ),
            id="sql_macro_09",
        ),
        pytest.param(
            PyDoughPandasTest(
                "chosen_orders = orders.WHERE(PERCENTILE(by=(total_price.ASC(), key.ASC()), n_buckets=10) == 1)\n"
                "result = order_priorities.CALCULATE(prio=name, n_chosen=COUNT(chosen_orders))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "prio": [
                            "1-URGENT",
                            "2-HIGH",
                            "3-MEDIUM",
                            "4-NOT SPECIFIED",
                            "5-LOW",
                        ],
                        "n_chosen": [30037, 29768, 29971, 30172, 30052],
                    }
                ),
                "sql_macro_10",
            ),
            id="sql_macro_10",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " order_priorities"
                " .CALCULATE(total_val=SUM(orders.total_price))"
                " .CALCULATE(prio=value, cum_val=RELSUM(total_val, by=name.DESC(), cumulative=True))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "prio": [1, 2, 3, 4, 5],
                        "cum_val": [
                            226829306447.46,
                            181410577010.38,
                            135930800767.35,
                            90777192678.89,
                            45501158695.79,
                        ],
                    }
                ),
                "sql_macro_11",
            ),
            id="sql_macro_11",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " colors"
                " .CALCULATE(color)"
                " .EXPLODE(color, 'letters', value_name='letter', index_name='idx', version='string', delimiter='')"
                " .PARTITION(name='letter_groups', by=letter)"
                " .CALCULATE(letter, n_occur=COUNT(letters), n_colors=NDISTINCT(letters.color))"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "letters": list("abcdefghijklmnopqrstuvwyz"),
                        "n_occur": [
                            46,
                            12,
                            18,
                            24,
                            58,
                            9,
                            12,
                            18,
                            34,
                            1,
                            9,
                            37,
                            19,
                            37,
                            43,
                            13,
                            4,
                            38,
                            27,
                            24,
                            16,
                            6,
                            10,
                            13,
                            1,
                        ],
                        "n_colors": [
                            40,
                            12,
                            16,
                            21,
                            50,
                            7,
                            12,
                            18,
                            31,
                            1,
                            8,
                            33,
                            18,
                            34,
                            36,
                            11,
                            4,
                            35,
                            26,
                            22,
                            15,
                            6,
                            10,
                            13,
                            1,
                        ],
                    }
                ),
                "sql_macro_12",
                skipped_dialects={"ANSI", "SQLITE", "MYSQL", "ORACLE"},
            ),
            id="sql_macro_12",
        ),
        pytest.param(
            PyDoughPandasTest(
                "chosen_combinations = ("
                " order_priorities.CALCULATE(priority=name)"
                " .CROSS(colors.CALCULATE(color))"
                " .WHERE(HASNOT(parts.WHERE(size < 3).lines.WHERE((ship_date < DATETIME('1992-02-01')) & (ship_mode == 'RAIL')).order.WHERE((clerk < 'Clerk#000000100') & (order_date < DATETIME('1992-02-01')) & (order_priority == priority))))"
                ")\n"
                "result = TPCH.CALCULATE(n=COUNT(chosen_combinations))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n": [445],
                    }
                ),
                "sql_macro_13",
            ),
            id="sql_macro_13",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = ("
                " months.TOP_K(24, by=month.ASC())"
                " .PARTITION(name='years', by=year)"
                " .months"
                " .CALCULATE(n_orders=COUNT(orders_made_in_month))"
                " .CALCULATE(year, month_of_year, csum=RELSUM(n_orders, per='years', by=month_of_year.ASC(), cumulative=True), delta=n_orders-PREV(n_orders, per='years', by=month_of_year.ASC()))"
                " .ORDER_BY(year, month_of_year)"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "year": [1992] * 12 + [1993] * 12,
                        "month_of_year": list(range(1, 13)) * 2,
                        "csum": [
                            19330,
                            37388,
                            56741,
                            75341,
                            94538,
                            113178,
                            132439,
                            151498,
                            169955,
                            189227,
                            207650,
                            227089,
                            19318,
                            36669,
                            55924,
                            74584,
                            93603,
                            112358,
                            131677,
                            150883,
                            169576,
                            188815,
                            207475,
                            226645,
                        ],
                        "delta": [
                            None,
                            -1272,
                            1295,
                            -753,
                            597,
                            -557,
                            621,
                            -202,
                            -602,
                            815,
                            -849,
                            1016,
                            None,
                            -1967,
                            1904,
                            -595,
                            359,
                            -264,
                            564,
                            -113,
                            -513,
                            546,
                            -579,
                            510,
                        ],
                    }
                ),
                "sql_macro_14",
                order_sensitive=True,
            ),
            id="sql_macro_14",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   customers.CALCULATE(\n"
                "      n_nationkey=JOIN_STRINGS(' - ', nation.name, nation.region.name),\n"
                "   )\n"
                "   .PARTITION(name='groups', by=n_nationkey)\n"
                "   .CALCULATE(n_nationkey, n_customers=COUNT(customers))\n"
                "   .TOP_K(5, by=n_nationkey.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "n_nationkey": [
                            "ALGERIA - AFRICA",
                            "ARGENTINA - AMERICA",
                            "BRAZIL - AMERICA",
                            "CANADA - AMERICA",
                            "CHINA - ASIA",
                        ],
                        "n_customers": [5925, 5975, 5999, 6020, 6024],
                    }
                ),
                "agg_join_transpose_key_collision_1",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="agg_join_transpose_key_collision_1",
        ),
        pytest.param(
            PyDoughPandasTest(
                "result = (\n"
                "   lines.CALCULATE(\n"
                "      o_orderkey=JOIN_STRINGS('-', order.order_priority, order.order_status),\n"
                "   )\n"
                "   .PARTITION(name='groups', by=o_orderkey)\n"
                "   .CALCULATE(o_orderkey, n=COUNT(lines), q=SUM(lines.quantity))\n"
                "   .TOP_K(5, by=o_orderkey.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "o_orderkey": [
                            "1-URGENT-F",
                            "1-URGENT-O",
                            "1-URGENT-P",
                            "2-HIGH-F",
                            "2-HIGH-O",
                        ],
                        "n": [581258, 583070, 37253, 581949, 582675],
                        "q": [14841668, 14867390, 947555, 14848782, 14876006],
                    }
                ),
                "agg_join_transpose_key_collision_2",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="agg_join_transpose_key_collision_2",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_partition_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "c1": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "c2": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "oid": [
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            5133509,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3986496,
                        ],
                        "prev_oid": [
                            None,
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            None,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                        ],
                    }
                ),
                "duplicate_window_partition_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_partition_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_order_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [
                            430243,
                            454791,
                            579908,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3868359,
                            3986496,
                            4273923,
                            4808192,
                            5133509,
                        ],
                        "c": [2, 1, 1, 2, 2, 2, 2, 2, 1, 2, 1, 1, 1],
                        "prev_oid": [
                            None,
                            430243,
                            454791,
                            579908,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3868359,
                            3986496,
                            4273923,
                            4808192,
                        ],
                    }
                ),
                "duplicate_window_order_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_order_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_and_final_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "c1": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "c2": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "oid": [
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            5133509,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3986496,
                        ],
                        "running": [
                            74602.81,
                            128651.07,
                            251727.91,
                            347638.92,
                            413116.97,
                            587762.91,
                            33082.83,
                            254480.18,
                            421496.79,
                            437992.12,
                            612283.53,
                            715581.21,
                            1028273.43,
                        ],
                    }
                ),
                "duplicate_window_and_final_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_and_final_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_orderings_aliases,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            5133509,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3986496,
                        ],
                        "c1": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "c2": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                    }
                ),
                "duplicate_orderings_aliases",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_orderings_aliases",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_orderings_join_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            5133509,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3986496,
                        ],
                        "c1": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "c2": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                    }
                ),
                "duplicate_orderings_join_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_orderings_join_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_orderings_join_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            5133509,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3986496,
                        ],
                        "c1": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "c2": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                    }
                ),
                "duplicate_orderings_join_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_orderings_join_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_top_k_orderings,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [1750466, 4722021, 3043270, 4576548, 2232932],
                        "amount": [
                            555285.16,
                            544089.09,
                            530604.44,
                            525590.57,
                            522720.61,
                        ],
                    }
                ),
                "duplicate_top_k_orderings",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_top_k_orderings",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_orderings_mixed_direction,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [3986496, 1071617, 5133509, 1842406, 1374019],
                        "amount": [
                            312692.22,
                            221397.35,
                            174645.94,
                            174291.41,
                            167016.61,
                        ],
                        "r": [1, 2, 3, 4, 5],
                    }
                ),
                "duplicate_orderings_mixed_direction",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_orderings_mixed_direction",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_partition_join_keys,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "c1": [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2],
                        "oid": [
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            5133509,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                            3986496,
                        ],
                        "prev_oid": [
                            None,
                            454791,
                            579908,
                            3868359,
                            4273923,
                            4808192,
                            None,
                            430243,
                            1071617,
                            1374019,
                            1763205,
                            1842406,
                            2992930,
                        ],
                    }
                ),
                "duplicate_window_partition_join_keys",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_partition_join_keys",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_keys_in_filter,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1750466, 4722021, 3043270],
                        "total_price": [555285.16, 544089.09, 530604.44],
                    }
                ),
                "duplicate_window_keys_in_filter",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_keys_in_filter",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_keys_best,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [1, 2, 3],
                        "best_order": [5133509, 3986496, None],
                    }
                ),
                "duplicate_window_keys_best",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_keys_best",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_window_partition_multi_level,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [
                            2487,
                            15980,
                            23828,
                            43044,
                            61453,
                            63655,
                            69321,
                            76146,
                            129934,
                            144232,
                            148504,
                        ],
                        "nk": [24, 16, 16, 2, 15, 19, 15, 17, 5, 7, 14],
                        "rk": [1, 2, 1, 1, 1, 1, 2, 1, 1, 1, 1],
                    }
                ),
                "duplicate_window_partition_multi_level",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_window_partition_multi_level",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_top_k_then_order_by,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [4808192, 4273923, 3868359, 579908, 454791],
                        "c1": [1, 1, 1, 1, 1],
                        "c2": [1, 1, 1, 1, 1],
                    }
                ),
                "duplicate_top_k_then_order_by",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_top_k_then_order_by",
        ),
        pytest.param(
            PyDoughPandasTest(
                duplicate_top_k_merged_into_root,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oid": [454791, 579908, 3868359, 4273923, 4808192],
                        "c1": [1, 1, 1, 1, 1],
                        "c2": [1, 1, 1, 1, 1],
                    }
                ),
                "duplicate_top_k_merged_into_root",
                order_sensitive=True,
                skipped_dialects=SQLITE_ONLY_SKIPPED_DIALECTS,
            ),
            id="duplicate_top_k_merged_into_root",
        ),
    ],
)
def tpch_custom_pipeline_test_data(request) -> PyDoughPandasTest:
    """
    Test data for e2e tests on custom queries using the TPC-H database.
    Returns an instance of PyDoughPandasTest containing information about the
    test.
    """
    return request.param


def test_pipeline_until_relational_tpch_custom(
    tpch_custom_pipeline_test_data: PyDoughPandasTest,
    get_sample_graph: graph_fetcher,
    get_plan_test_filename: Callable[[str], str],
    update_tests: bool,
) -> None:
    """
    Tests that a PyDough unqualified node can be correctly translated to its
    qualified DAG version, with the correct string representation. Run on
    custom queries with the TPC-H graph.
    """
    file_path: str = get_plan_test_filename(tpch_custom_pipeline_test_data.test_name)
    tpch_custom_pipeline_test_data.run_relational_test(
        get_sample_graph, file_path, update_tests
    )


def test_pipeline_until_sql_tpch_custom(
    tpch_custom_pipeline_test_data: PyDoughPandasTest,
    all_dialects_empty_sample_context: tuple[DatabaseContext, GraphMetadata],
    get_sql_test_filename: Callable[[str, DatabaseDialect], str],
    update_tests: bool,
) -> None:
    """
    Same as test_pipeline_until_relational_tpch, but for the generated SQL text.
    """
    db_context, graph = all_dialects_empty_sample_context

    tpch_custom_pipeline_test_data = tpch_custom_test_data_dialect_replacements(
        db_context.dialect, tpch_custom_pipeline_test_data
    )

    file_path: str = get_sql_test_filename(
        tpch_custom_pipeline_test_data.test_name, db_context.dialect
    )
    tpch_custom_pipeline_test_data.run_sql_test(
        lambda _: graph, file_path, update_tests, db_context
    )


@pytest.mark.execute
def test_pipeline_e2e_tpch_custom(
    tpch_custom_pipeline_test_data: PyDoughPandasTest,
    all_dialects_tpch_db_context: tuple[DatabaseContext, GraphMetadata],
):
    """
    Test executing the the custom queries with TPC-H data from the original
    code generation.
    """
    db_context, graph = all_dialects_tpch_db_context

    # Skip BodoSQL, since checking all the custom tests with
    # it would take too long.
    if db_context.dialect == DatabaseDialect.BODOSQL:
        pytest.skip("Skipping tpch custom test for BodoSQL.")

    tpch_custom_pipeline_test_data = tpch_custom_test_data_dialect_replacements(
        db_context.dialect, tpch_custom_pipeline_test_data
    )

    tpch_custom_pipeline_test_data.run_e2e_test(
        lambda _: graph,
        db_context,
        coerce_types=True,
        atol=5e-3,
    )


@pytest.mark.execute
def test_pipeline_e2e_simple_week(
    get_sample_graph: graph_fetcher,
    all_dialects_tpch_db_context: tuple[DatabaseContext, GraphMetadata],
    week_handling_config: PyDoughConfigs,
):
    """
    Test executing simple_week_sampler_tpch using with different week
    configurations, comparing against expected results. Run with each of the
    different dialect supported.
    """
    database, metadata = all_dialects_tpch_db_context
    root: UnqualifiedNode = init_pydough_context(metadata)(simple_week_sampler_tpch)()
    result: pd.DataFrame = to_df(
        root,
        metadata=metadata,
        database=database,
        config=week_handling_config,
    )

    # Generate expected DataFrame based on week_handling_config
    start_of_week = week_handling_config.start_of_week
    start_week_as_zero = week_handling_config.start_week_as_zero

    x_dt = pd.Timestamp(2025, 3, 10, 11, 0, 0)
    y_dt = pd.Timestamp(2025, 3, 14, 11, 0, 0)
    y_dt2 = pd.Timestamp(2025, 3, 15, 11, 0, 0)
    y_dt3 = pd.Timestamp(2025, 3, 16, 11, 0, 0)
    y_dt4 = pd.Timestamp(2025, 3, 17, 11, 0, 0)
    y_dt5 = pd.Timestamp(2025, 3, 18, 11, 0, 0)
    y_dt6 = pd.Timestamp(2025, 3, 19, 11, 0, 0)
    y_dt7 = pd.Timestamp(2025, 3, 20, 11, 0, 0)
    y_dt8 = pd.Timestamp(2025, 3, 21, 11, 0, 0)

    # Calculate weeks difference
    x_sow = get_start_of_week(x_dt, start_of_week)
    y_sow = get_start_of_week(y_dt, start_of_week)
    weeks_diff = (y_sow - x_sow).days // 7

    # Create lists to store calculated values
    dates = [y_dt, y_dt2, y_dt3, y_dt4, y_dt5, y_dt6, y_dt7, y_dt8]
    sows = []
    daynames = []
    dayofweeks = []

    # Calculate values for each date in a loop
    for dt in dates:
        # Calculate start of week
        sow = get_start_of_week(dt, start_of_week).strftime("%Y-%m-%d")
        sows.append(sow)

        # Get day name
        dayname = dt.day_name()
        daynames.append(dayname)

        # Calculate day of week
        dayofweek = get_day_of_week(dt, start_of_week, start_week_as_zero)
        dayofweeks.append(dayofweek)

    # Create dictionary for DataFrame
    data_dict = {"weeks_diff": [weeks_diff]}

    # Add start of week columns
    for i in range(len(dates)):
        data_dict[f"sow{i + 1}"] = [sows[i]]

    # Add day name columns
    for i in range(len(dates)):
        data_dict[f"dayname{i + 1}"] = [daynames[i]]

    # Add day of week columns
    for i in range(len(dates)):
        data_dict[f"dayofweek{i + 1}"] = [dayofweeks[i]]

    # Create DataFrame with expected results
    expected_df = pd.DataFrame(data_dict)
    expected_df.columns = result.columns  # Ensure same column names

    # Harmonize types between result and expected DataFrame before comparison
    for col_name in result.columns:
        result[col_name], expected_df[col_name] = harmonize_types(
            result[col_name], expected_df[col_name]
        )
    pd.testing.assert_frame_equal(result, expected_df)


@pytest.mark.execute
@pytest.mark.parametrize(
    "pydough_impl, columns, error_message",
    [
        pytest.param(
            bad_slice_1,
            None,
            "SLICE function currently only supports the step being integer literal 1 or absent.",
            id="bad_slice_1",
        ),
        pytest.param(
            bad_slice_2,
            None,
            "SLICE function currently only supports the step being integer literal 1 or absent.",
            id="bad_slice_2",
        ),
        pytest.param(
            bad_slice_3,
            None,
            "SLICE function currently only supports the start index being integer literal or absent.",
            id="bad_slice_3",
        ),
        pytest.param(
            bad_slice_4,
            None,
            "SLICE function currently only supports the start index being integer literal or absent.",
            id="bad_slice_4",
        ),
        pytest.param(
            bad_slice_5,
            None,
            "SLICE function currently only supports the start index being integer literal or absent.",
            id="bad_slice_5",
        ),
        pytest.param(
            bad_slice_6,
            None,
            "SLICE function currently only supports the stop index being integer literal or absent.",
            id="bad_slice_6",
        ),
        pytest.param(
            bad_slice_7,
            None,
            "SLICE function currently only supports the stop index being integer literal or absent.",
            id="bad_slice_7",
        ),
        pytest.param(
            bad_slice_8,
            None,
            "SLICE function currently only supports the stop index being integer literal or absent.",
            id="bad_slice_8",
        ),
        pytest.param(
            bad_slice_9,
            None,
            "SLICE function currently only supports the step being integer literal 1 or absent.",
            id="bad_slice_9",
        ),
        pytest.param(
            bad_slice_10,
            None,
            "SLICE function currently only supports the step being integer literal 1 or absent.",
            id="bad_slice_10",
        ),
        pytest.param(
            bad_slice_11,
            None,
            "SLICE function currently only supports the step being integer literal 1 or absent.",
            id="bad_slice_11",
        ),
        pytest.param(
            bad_slice_12,
            None,
            "PyDough objects are currently not supported to be used as indices in Python slices.",
            id="bad_slice_12",
        ),
        pytest.param(
            bad_slice_13,
            None,
            "PyDough objects are currently not supported to be used as indices in Python slices.",
            id="bad_slice_13",
        ),
        pytest.param(
            bad_slice_14,
            None,
            "PyDough objects are currently not supported to be used as indices in Python slices.",
            id="bad_slice_14",
        ),
        pytest.param(
            simple_scan,
            [],
            "Expected `columns` argument to be a non-empty list",
            id="bad_columns_1",
        ),
        pytest.param(
            simple_scan,
            {},
            "Expected `columns` argument to be a non-empty dictionary",
            id="bad_columns_2",
        ),
        pytest.param(
            simple_scan,
            ["A", "B", "C"],
            re.escape(
                "Unrecognized term of TPCH.orders.CALCULATE(key=key): 'A'. Did you mean: key, clerk, lines?"
            ),
            id="bad_columns_3",
        ),
        pytest.param(
            simple_scan,
            {"X": "key", "W": "Y"},
            re.escape(
                "Unrecognized term of TPCH.orders.CALCULATE(key=key): 'Y'. Did you mean: key, clerk, lines?"
            ),
            id="bad_columns_4",
        ),
        pytest.param(
            simple_scan,
            ["key", "key"],
            "Duplicate column names found in root.",
            id="bad_columns_5",
        ),
        pytest.param(
            bad_name_1,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'c_name'. Did you mean: name, key, phone?"
            ),
            id="bad_name_1",
        ),
        pytest.param(
            bad_name_2,
            None,
            re.escape(
                "Unrecognized term of TPCH: 'CUSTS'. Did you mean: parts, lines, colors, months, customers?"
            ),
            id="bad_name_2",
        ),
        pytest.param(
            bad_name_3,
            None,
            re.escape(
                "Unrecognized term of TPCH.CALCULATE(foo=1, bar=2, fizz=3, BUZZ=4): 'fizzbuzz'. Did you mean: fizz, BUZZ, foo?"
            ),
            id="bad_name_3",
        ),
        pytest.param(
            bad_name_4,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers.orders: 'totalPrice'. Did you mean: total_price, clerk, key?"
            ),
            id="bad_name_4",
        ),
        pytest.param(
            bad_name_5,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers.orders: 'c_name'. Did you mean: key, lines, clerk, comment, customer?"
            ),
            id="bad_name_5",
        ),
        pytest.param(
            bad_name_6,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'suppliers'. Did you mean: orders, key, name, address, phone?"
            ),
            id="bad_name_6",
        ),
        pytest.param(
            bad_name_7,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'NAME'. Did you mean: name, key, phone?"
            ),
            id="bad_name_7",
        ),
        pytest.param(
            bad_name_8,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'n123ame'. Did you mean: name, key, phone?"
            ),
            id="bad_name_8",
        ),
        pytest.param(
            bad_name_9,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: '__phone__'. Did you mean: phone, key, name?"
            ),
            id="bad_name_9",
        ),
        pytest.param(
            bad_name_10,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'nam'. Did you mean: name, key, nation?"
            ),
            id="bad_name_10",
        ),
        pytest.param(
            bad_name_11,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'namex'. Did you mean: name, key, nation?"
            ),
            id="bad_name_11",
        ),
        pytest.param(
            bad_name_12,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: '___'. Did you mean: key, name, phone?"
            ),
            id="bad_name_12",
        ),
        pytest.param(
            bad_name_13,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'thisisareallylargename_that_exceeds_the_system_limit'. Did you mean: market_segment, name, orders, address, key?"
            ),
            id="bad_name_13",
        ),
        pytest.param(
            bad_name_14,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'keyname'. Did you mean: key, name, phone?"
            ),
            id="bad_name_14",
        ),
        pytest.param(
            bad_name_15,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'namekey'. Did you mean: name, key, nation?"
            ),
            id="bad_name_15",
        ),
        pytest.param(
            bad_name_16,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers: 'no_exist'. Did you mean: name, key, comment, nation, orders?"
            ),
            id="bad_name_16",
        ),
        pytest.param(
            bad_name_17,
            None,
            re.escape(
                "Unrecognized term of TPCH.Partition(orders.CALCULATE(year=YEAR(order_date)), name='years', by=year): 'yrs'. Did you mean: year, orders?"
            ),
            id="bad_name_17",
        ),
        pytest.param(
            bad_name_18,
            None,
            re.escape(
                "Unrecognized term of TPCH.Partition(orders.CALCULATE(year=YEAR(order_date)), name='years', by=year).CALCULATE(n_orders=COUNT(orders)).orders: 'nords'. Did you mean: n_orders, key, lines, year, clerk?"
            ),
            id="bad_name_18",
        ),
        pytest.param(
            bad_name_19,
            None,
            re.escape(
                "Unrecognized term of TPCH.Partition(orders.CALCULATE(year=YEAR(order_date)), name='years', by=year): 'order_date'. Did you mean: orders, year?"
            ),
            id="bad_name_19",
        ),
        pytest.param(
            bad_name_20,
            None,
            re.escape(
                "Unrecognized term of TPCH.Partition(orders.CALCULATE(year=YEAR(order_date)), name='years', by=year).CALCULATE(n_orders=COUNT(orders)).orders: 'orders'. Did you mean: n_orders, clerk, key, lines, year?"
            ),
            id="bad_name_20",
        ),
        pytest.param(
            bad_name_21,
            None,
            re.escape(
                "Unrecognized term of TPCH.regions.CALCULATE(rname=name, rkey=key, rcomment=comment).nations: 'RNAME'. Did you mean: rname, name, rkey?"
            ),
            id="bad_name_21",
        ),
        pytest.param(
            bad_name_22,
            None,
            re.escape(
                "Unrecognized term of TPCH.CALCULATE(anthro_pomorph_IZATION=1, counte_rintelligence=2, OVERIN_tellectualizers=3, ultra_revolution_aries=4, PROFESSION_alization=5, De_Institutionalizations=6, over_intellect_ualiz_ation=7): 'Over_Intellectual_Ization'. Did you mean: over_intellect_ualiz_ation, OVERIN_tellectualizers, PROFESSION_alization?"
            ),
            id="bad_name_22",
        ),
        pytest.param(
            bad_name_23,
            None,
            re.escape(
                "Unrecognized term of TPCH.CALCULATE(anthro_pomorph_IZATION=1, counte_rintelligence=2, OVERIN_tellectualizers=3, ultra_revolution_aries=4, PROFESSION_alization=5, De_Institutionalizations=6, over_intellect_ualiz_ation=7): 'paio_eo_aliz_ation'. Did you mean: PROFESSION_alization, nations, parts, regions?"
            ),
            id="bad_name_23",
        ),
        pytest.param(
            bad_name_24,
            None,
            re.escape(
                "Unrecognized term of TPCH.CALCULATE(anthro_pomorph_IZATION=1, counte_rintelligence=2, OVERIN_tellectualizers=3, ultra_revolution_aries=4, PROFESSION_alization=5, De_Institutionalizations=6, over_intellect_ualiz_ation=7): '_a_r_h_x_n_t_p_o_q__z_m_o_p_i__a_o_n_z_'. Did you mean: nations, parts, anthro_pomorph_IZATION, lines, regions?"
            ),
            id="bad_name_24",
        ),
        pytest.param(
            bad_name_25,
            None,
            re.escape(
                "Unrecognized term of TPCH.CALCULATE(anthro_pomorph_IZATION=1, counte_rintelligence=2, OVERIN_tellectualizers=3, ultra_revolution_aries=4, PROFESSION_alization=5, De_Institutionalizations=6, over_intellect_ualiz_ation=7): 'anthropomorphization_and_overintellectualization_and_ultrarevolutionaries'. Did you mean: over_intellect_ualiz_ation, anthro_pomorph_IZATION, OVERIN_tellectualizers, ultra_revolution_aries?"
            ),
            id="bad_name_25",
        ),
        pytest.param(
            bad_cross_1,
            None,
            "Cannot qualify int: 42",
            id="bad_cross_1",
        ),
        pytest.param(
            bad_cross_2,
            None,
            "Expected a collection, but received an expression",
            id="bad_cross_2",
        ),
        pytest.param(
            bad_cross_3,
            None,
            re.escape(
                "Unrecognized term of TPCH.customers.TPCH: 'foo'. Did you mean: colors, lines, months, parts, nations?"
            ),
            id="bad_cross_3",
        ),
        pytest.param(
            bad_cross_4,
            None,
            "Name 'customers' conflicts with a collection name in the graph",
            id="bad_cross_4",
        ),
        pytest.param(
            bad_cross_5,
            None,
            re.escape(
                "nclear whether 'name' refers to a term of the current context or ancestor of collection TPCH.regions.CALCULATE(name=name).TPCH.regions"
            ),
            id="bad_cross_5",
        ),
        pytest.param(
            bad_cross_6,
            None,
            re.escape(
                "Unrecognized term of TPCH.suppliers.TPCH.parts: 'suppliers'. Did you mean: size, colors, lines, key, name?"
            ),
            id="bad_cross_6",
        ),
        pytest.param(
            bad_cross_7,
            None,
            "",
            id="bad_cross_7",
        ),
        pytest.param(
            bad_cross_8,
            None,
            re.escape(
                "Unrecognized term of TPCH.regions.CALCULATE(r1=name).TPCH.nations: 'r_key'. Did you mean: key, r1, name?"
            ),
            id="bad_cross_8",
        ),
        pytest.param(
            bad_cross_9,
            None,
            "Expected an expression, but received a collection: TPCH.regions",
            id="bad_cross_9",
        ),
        pytest.param(
            bad_cross_10,
            None,
            "PyDough does yet support aggregations whose arguments mix between subcollection data of the current context and fields of the context itself",
            id="bad_cross_10",
        ),
        pytest.param(
            bad_cross_11,
            None,
            "Unrecognized term of TPCH.nations.TPCH.regions: 'customers'. Did you mean: comment, name, key, nations?",
            id="bad_cross_11",
        ),
        pytest.param(
            bad_cross_12,
            None,
            re.escape(
                "Invalid use of CROSS: `CROSS(nums)` cannot be used as a "
                "top-level collection. Valid uses are: "
                "`some_collection.CROSS(nums)` for a cross join, or "
                "`CROSS(nums)` inside an aggregate expression, e.g. "
                "`some_collection.CALCULATE(COUNT(CROSS(nums).WHERE(...)))`."
            ),
            id="bad_cross_12",
        ),
        pytest.param(
            bad_quantile_1,
            None,
            re.escape(
                "Invalid operator invocation 'QUANTILE(orders.total_price)': Expected 2 arguments, received 1"
            ),
            id="bad_quantile_1",
        ),
        pytest.param(
            bad_quantile_2,
            None,
            re.escape(
                "Expected aggregation call to contain references to exactly one child collection, but found 0 in QUANTILE('orders.total_price', 0.7)"
            ),
            id="bad_quantile_2",
        ),
        pytest.param(
            bad_quantile_3,
            None,
            re.escape(
                "Expected second argument to QUANTILE to be a numeric literal between 0 and 1, instead received 40"
            ),
            id="bad_quantile_3",
        ),
        pytest.param(
            bad_quantile_4,
            None,
            re.escape(
                "Expected second argument to QUANTILE to be a numeric literal between 0 and 1, instead received -10"
            ),
            id="bad_quantile_4",
        ),
        pytest.param(
            bad_quantile_5,
            None,
            re.escape(
                "Non-expression argument orders of type ChildReferenceCollection found in operator 'QUANTILE'"
            ),
            id="bad_quantile_5",
        ),
        pytest.param(
            bad_quantile_6,
            None,
            re.escape(
                "Expected aggregation call to contain references to exactly one child collection, but found 0 in QUANTILE(20, 0.9)"
            ),
            id="bad_quantile_6",
        ),
        pytest.param(
            dataframe_collection_bad_1,
            None,
            re.escape("All arrays must be of the same length"),
            id="dataframe_collection_bad_1",
        ),
        pytest.param(
            dataframe_collection_bad_2,
            None,
            re.escape(
                "Failed to infer a consistent type for column 'col1'. Arrow error: Could not convert 'two' with type str: tried to convert to int64"
            ),
            id="dataframe_collection_bad_2",
        ),
        pytest.param(
            dataframe_collection_bad_3,
            None,
            re.escape("DataFrame has no rows. Must have at least one row."),
            id="dataframe_collection_bad_3",
        ),
        pytest.param(
            dataframe_collection_bad_4,
            None,
            re.escape(
                "dataframe columns must be a non-empty list where each element must be a string"
            ),
            id="dataframe_collection_bad_4",
        ),
        pytest.param(
            dataframe_collection_bad_5,
            None,
            re.escape(
                "Cannot convert function LITERAL ARRAY to SQL using dialect SQLITE"
            ),
            id="dataframe_collection_bad_5",
        ),
        pytest.param(
            dataframe_collection_bad_6,
            None,
            re.escape(
                "Structs in column 'col1', are not supported for dataframe collections"
            ),
            id="dataframe_collection_bad_6",
        ),
        pytest.param(
            dataframe_collection_bad_7,
            None,
            re.escape(
                "The following column(s) from 'unique_column_names' are missing in the dataframe: col1"
            ),
            id="dataframe_collection_bad_7",
        ),
        pytest.param(
            dataframe_collection_bad_8,
            None,
            re.escape(
                "column_subset must be a non-empty list where each element must be a string"
            ),
            id="dataframe_collection_bad_8",
        ),
        pytest.param(
            dataframe_collection_bad_9,
            None,
            re.escape(
                "column_subset must be a non-empty list where each element must be a string"
            ),
            id="dataframe_collection_bad_9",
        ),
        pytest.param(
            dataframe_collection_bad_10,
            None,
            re.escape(
                "The following column(s) from 'column_subset' are missing in the dataframe: no_exists"
            ),
            id="dataframe_collection_bad_10",
        ),
        pytest.param(
            dataframe_collection_bad_11,
            None,
            re.escape(
                "The following column(s) from 'unique_column_names' are missing in `column_subset`: id"
            ),
            id="dataframe_collection_bad_11",
        ),
        pytest.param(
            dataframe_collection_bad_12,
            None,
            re.escape(
                "dataframe_collection() missing 1 required positional argument: 'unique_column_names'"
            ),
            id="dataframe_collection_bad_12",
        ),
        pytest.param(
            dataframe_collection_bad_13,
            None,
            re.escape("Duplicate column names found: ['id', 'id']"),
            id="dataframe_collection_bad_13",
        ),
        pytest.param(
            dataframe_collection_bad_14,
            None,
            re.escape(
                "Invalid column name(s) in dataframe: 1thcolumn, column-name, user@name. All column names must be valid SQL identifiers."
            ),
            id="dataframe_collection_bad_14",
        ),
        pytest.param(
            dataframe_collection_bad_15,
            None,
            re.escape(
                "unique_column_names must be a non-empty list where each element must be a string or it must be a non-empty list where each element must be a string"
            ),
            id="dataframe_collection_bad_15",
        ),
        pytest.param(
            dataframe_collection_bad_16,
            None,
            re.escape(
                "unique_column_names must be a non-empty list where each element must be a string or it must be a non-empty list where each element must be a string"
            ),
            id="dataframe_collection_bad_16",
        ),
        pytest.param(
            dataframe_collection_bad_17,
            None,
            re.escape(
                "dataframe columns must be a non-empty list where each element must be a string"
            ),
            id="dataframe_collection_bad_17",
        ),
        pytest.param(
            cross_similar_partitions,
            None,
            re.escape(
                "Unclear whether 'year' refers to a term of the current context or ancestor"
            ),
            id="cross_similar_partitions",
        ),
        pytest.param(
            partition_self_reference,
            None,
            re.escape(
                "Invalid self-reference: cannot access a PARTITION or its "
                "underlying data from within a CALCULATE/expression defined "
                "on that same PARTITION."
            ),
            id="partition_self_reference",
        ),
        pytest.param(
            partition_by_literal,
            None,
            re.escape(
                "Invalid partition key 1: PARTITION only supports partition "
                "keys that are direct references to a scalar property of "
                "the collection being partitioned, not a literal, or a "
                "term from a child collection."
            ),
            id="partition_by_literal",
        ),
        pytest.param(
            partition_by_child_reference,
            None,
            re.escape(
                "Invalid partition key customer.key: PARTITION only "
                "supports partition keys that are direct references to a "
                "scalar property of the collection being partitioned, not "
                "a literal, or a term from a child collection."
            ),
            id="partition_by_child_reference",
        ),
        pytest.param(
            join_strings_too_few_values,
            None,
            re.escape(
                "Invalid operator invocation \"JOIN_STRINGS(', ', "
                'customer.key)": Expected at least 3 arguments, received 2'
            ),
            id="join_strings_too_few_values",
        ),
        pytest.param(
            isin_non_literal_arg,
            None,
            re.escape(
                "Invalid argument for ISIN: second parameter must be a "
                "collection of literal values (e.g. (1, 2, 3)), not a "
                "PyDough expression ('o_custkey')."
            ),
            id="isin_non_literal_arg",
        ),
        pytest.param(
            isin_mixed_literal_list,
            None,
            re.escape(
                "Can only coerce a collection of literals to a literal, "
                "not customer.key."
            ),
            id="isin_mixed_literal_list",
        ),
        pytest.param(
            parent_calc_access_error,
            None,
            re.escape(
                "Cannot access inherited term 'cust_name' through child collection "
                "'customer' in customer.cust_name. Terms down-streamed from an "
                "ancestor CALCULATE can only be referenced directly, "
                "e.g. 'cust_name'."
            ),
            id="parent_calc_access_error",
        ),
    ],
)
def test_pipeline_e2e_errors(
    pydough_impl: Callable[..., UnqualifiedNode],
    columns: dict[str, str] | list[str] | None,
    error_message: str,
    get_sample_graph: graph_fetcher,
    sqlite_tpch_db_context: DatabaseContext,
):
    """
    Tests running bad PyDough code through the entire pipeline to verify that
    a certain error is raised.
    """
    graph: GraphMetadata = get_sample_graph("TPCH")
    run_e2e_error_test(
        pydough_impl,
        error_message,
        graph,
        columns=columns,
        database=sqlite_tpch_db_context,
    )


@pytest.fixture(
    params=[
        # NOTE: all tests  have replace [temp] tables to ensure
        # that we don't have to worry about cleanup after tests,
        # and to make sure tests work with multiple runs without
        # interference from previous runs.
        # Test 1: UnqualifiedWhere: Basic WHERE filter,
        # then CALCULATE on materialized view
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA')\n"
                "asian_tmp = pydough.to_table(asian_nations, name='asian_nations_t1', temp=True, replace=True)\n"
                "result = asian_tmp.CALCULATE(name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {"name": ["CHINA", "INDIA", "INDONESIA", "JAPAN", "VIETNAM"]}
                ),
                "to_table_test_1",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_1",
        ),
        # Test 2: UnqualifiedWhere: WHERE followed by WHERE on materialized view
        pytest.param(
            PyDoughPandasTest(
                "asian_countries = nations.WHERE(region.name == 'ASIA')\n"
                "asian_countries_tmp = pydough.to_table(asian_countries, name='asian_nations_t2', replace=True)\n"
                "result = asian_countries_tmp.WHERE(CONTAINS(name, 'I')).CALCULATE(name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {"name": ["CHINA", "INDIA", "INDONESIA", "VIETNAM"]}
                ),
                "to_table_test_2",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_2",
        ),
        # Test 3: UnqualifiedWhere: Accessing materialized view columns directly
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA')\n"
                "asian_tmp = pydough.to_table(asian_nations, name='asian_nations_t3', replace=True, temp=True)\n"
                "result = asian_tmp.CALCULATE(key, name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [8, 9, 12, 18, 21],
                        "name": ["INDIA", "INDONESIA", "JAPAN", "CHINA", "VIETNAM"],
                    }
                ),
                "to_table_test_3",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_3",
        ),
        # Test 4: UnqualifiedCalculate: WHERE + CALCULATE,
        # then access materialized view and select columns.
        # Get 5 Asian nations ordered by nation_key
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA').CALCULATE(nation_key=key, nation_name=name)\n"
                "asian_tmp = pydough.to_table(asian_nations, name='asian_nations_t4', replace=True)\n"
                "result = asian_tmp.CALCULATE(nation_key, nation_name).ORDER_BY(nation_key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_key": [8, 9, 12, 18, 21],
                        "nation_name": [
                            "INDIA",
                            "INDONESIA",
                            "JAPAN",
                            "CHINA",
                            "VIETNAM",
                        ],
                    }
                ),
                "to_table_test_4",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_4",
        ),
        # Test 5: UnqualifiedCalculate: WHERE + CALCULATE,
        # then HAS correlation with materialized view
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA').CALCULATE(nation_key=key)\n"
                "asian_tmp = pydough.to_table(asian_nations, name='asian_nations_t5', temp=True, replace=True)\n"
                "result = customers.CALCULATE(name, cust_nation_key=nation.key).WHERE(HAS(asian_tmp.WHERE(nation_key == cust_nation_key))).CALCULATE(name).TOP_K(5, by=name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "name": [
                            "Customer#000000007",
                            "Customer#000000009",
                            "Customer#000000019",
                            "Customer#000000021",
                            "Customer#000000025",
                        ]
                    }
                ),
                "to_table_test_5",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_5",
        ),
        # Test 6: UnqualifiedCalculate: CALCULATE,
        # then TOP_K on materialized view
        pytest.param(
            PyDoughPandasTest(
                "expensive_orders = orders.CALCULATE(okey=key, total=total_price)\n"
                "orders_tmp = pydough.to_table(expensive_orders, name='expensive_orders_t6', replace=True)\n"
                "result = orders_tmp.TOP_K(10, by=total.DESC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "okey": [
                            972901,
                            1750466,
                            2185667,
                            2199712,
                            2232932,
                            3043270,
                            3586919,
                            4515876,
                            4576548,
                            4722021,
                        ],
                        "total": [
                            508668.52,
                            555285.16,
                            511359.88,
                            515531.82,
                            522720.61,
                            530604.44,
                            522644.48,
                            510061.6,
                            525590.57,
                            544089.09,
                        ],
                    }
                ),
                "to_table_test_6",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_6",
        ),
        # Test 7: Multiple to_table: Two materialized views joined via CROSS
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA').CALCULATE(nation_key=key, nation_name=name)\n"
                "asian_tmp = pydough.to_table(asian_nations, name='asian_nations_t7', replace=True, temp=True)\n"
                "asian_custs = customers.CALCULATE(ckey=key, nkey=nation.key)\n"
                "custs_tmp = pydough.to_table(asian_custs, name='asian_custs_t7', temp=True, replace=True)\n"
                "result = asian_tmp.CALCULATE(nation_key, nation_name).CROSS(custs_tmp).WHERE(nation_key == nkey).CALCULATE(nation_name, ckey).TOP_K(5, by=(nation_name, ckey))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": ["CHINA", "CHINA", "CHINA", "CHINA", "CHINA"],
                        "ckey": [7, 19, 75, 82, 118],
                    }
                ),
                "to_table_test_7",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_7",
        ),
        # Test 8: Multiple to_table: Two materialized views joined,
        # different sort column
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA').CALCULATE(nation_key=key, nation_name=name)\n"
                "asian_tmp = pydough.to_table(asian_nations, name='asian_nations_t8', replace=True, temp=True)\n"
                "asian_custs = customers.CALCULATE(ckey=key, nkey=nation.key)\n"
                "custs_tmp = pydough.to_table(asian_custs, name='asian_custs_t8', replace=True)\n"
                "result = asian_tmp.CALCULATE(nation_key, nation_name).CROSS(custs_tmp).WHERE(nation_key == nkey).CALCULATE(nation_name, ckey).TOP_K(5, by=ckey)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nation_name": ["CHINA", "CHINA", "INDIA", "INDIA", "JAPAN"],
                        "ckey": [7, 19, 9, 21, 25],
                    }
                ),
                "to_table_test_8",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_8",
        ),
        # Test 9: UnqualifiedCalculate: CALCULATE with relationship traversal,
        # then RANKING window function
        pytest.param(
            PyDoughPandasTest(
                "order_summary = orders.CALCULATE(okey=key, total=total_price, ckey=customer.key)\n"
                "summary_tmp = pydough.to_table(order_summary, name='order_summary_t9', temp=True, replace=True)\n"
                "result = summary_tmp.CALCULATE(okey, total, rank=RANKING(by=total.DESC())).TOP_K(5, by=total.DESC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "okey": [1750466, 2232932, 3043270, 4576548, 4722021],
                        "total": [
                            555285.16,
                            522720.61,
                            530604.44,
                            525590.57,
                            544089.09,
                        ],
                        "rank": [1, 5, 3, 4, 2],
                    }
                ),
                "to_table_test_9",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_9",
        ),
        # Test 10: UnqualifiedWhere + UnqualifiedCalculate: Date filter,
        # then second WHERE on materialized view
        pytest.param(
            PyDoughPandasTest(
                "recent_orders = orders.WHERE(order_date > DATETIME('1995-01-01')).CALCULATE(okey=key, odate=order_date)\n"
                "recent_tmp = pydough.to_table(recent_orders, name='recent_orders_t10', replace=True)\n"
                "result = recent_tmp.WHERE(odate < DATETIME('1995-06-01')).CALCULATE(okey, odate).TOP_K(5, by=okey.ASC(na_pos='last'))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "okey": [65, 162, 197, 225, 327],
                        "odate": [
                            date(1995, 3, 18),
                            date(1995, 5, 8),
                            date(1995, 4, 7),
                            date(1995, 5, 25),
                            date(1995, 4, 17),
                        ],
                    }
                ),
                "to_table_test_10",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_10",
        ),
        # Test 11: UnqualifiedWhere + UnqualifiedCalculate: WHERE on parts,
        # then CALCULATE on materialized view
        pytest.param(
            PyDoughPandasTest(
                "parts_summary = parts.WHERE(size > 10).CALCULATE(pkey=key, pname=name, psize=size)\n"
                "parts_tmp = pydough.to_table(parts_summary, name='parts_summary_t11', replace=True, temp=True)\n"
                "result = parts_tmp.CALCULATE(pkey, pname, psize).TOP_K(5, by=(psize.DESC(), pkey.ASC()))",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "pkey": [232, 273, 414, 436, 679],
                        "pname": [
                            "ivory peru lavender orange dark",
                            "pink white sky burnished coral",
                            "pink brown purple puff snow",
                            "turquoise yellow dim purple antique",
                            "purple blanched linen metallic indian",
                        ],
                        "psize": [50, 50, 50, 50, 50],
                    }
                ),
                "to_table_test_11",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_11",
        ),
        # Test 12: UnqualifiedCalculate: CALCULATE,
        # then WHERE on materialized view
        pytest.param(
            PyDoughPandasTest(
                "order_summary = orders.CALCULATE(okey=key, total=total_price)\n"
                "summary_tmp = pydough.to_table(order_summary, name='order_summary_t12', temp=True, replace=True)\n"
                "result = summary_tmp.WHERE(total > 1000).CALCULATE(okey, total).TOP_K(5, by=total.DESC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "okey": [1750466, 2232932, 3043270, 4576548, 4722021],
                        "total": [
                            555285.16,
                            522720.61,
                            530604.44,
                            525590.57,
                            544089.09,
                        ],
                    }
                ),
                "to_table_test_12",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_12",
        ),
        # Test 13: UnqualifiedRoot: Direct table reference (no transformations)
        pytest.param(
            PyDoughPandasTest(
                "nations_copy = pydough.to_table(nations, name='nations_t13', replace=True)\n"
                "result = nations_copy.CALCULATE(key, name).TOP_K(5, by=key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [0, 1, 2, 3, 4],
                        "name": [
                            "ALGERIA",
                            "ARGENTINA",
                            "BRAZIL",
                            "CANADA",
                            "EGYPT",
                        ],
                    }
                ),
                "to_table_test_13",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_13",
        ),
        # Test 14: UnqualifiedOrderBy: ORDER_BY collection to to_table,
        # then TOP_K on materialized view
        pytest.param(
            PyDoughPandasTest(
                "sorted_nations = nations.ORDER_BY(name.DESC())\n"
                "sorted_tmp = pydough.to_table(sorted_nations, name='sorted_nations_t14', temp=True, replace=True)\n"
                "result = sorted_tmp.CALCULATE(key, name).TOP_K(5, by=name.DESC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [21, 24, 23, 20, 22],
                        "name": [
                            "VIETNAM",
                            "UNITED STATES",
                            "UNITED KINGDOM",
                            "SAUDI ARABIA",
                            "RUSSIA",
                        ],
                    }
                ),
                "to_table_test_14",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_14",
        ),
        # Test 15: UnqualifiedTopK: TOP_K before materialization
        pytest.param(
            PyDoughPandasTest(
                "top_nations = nations.TOP_K(3, by=key.ASC())\n"
                "top_tmp = pydough.to_table(top_nations, name='top_nations_t15', temp=True, replace=True)\n"
                "result = top_tmp.CALCULATE(key, name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [0, 1, 2],
                        "name": ["ALGERIA", "ARGENTINA", "BRAZIL"],
                    }
                ),
                "to_table_test_15",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_15",
        ),
        # Test 16: UnqualifiedPartition: PARTITION materialization
        pytest.param(
            PyDoughPandasTest(
                "nation_regions = nations.CALCULATE(nkey=key, rkey=region.key)"
                ".PARTITION(name='by_region', by=rkey)\n"
                "counts_tmp = pydough.to_table(nation_regions, name='region_counts_t16', replace=True)\n"
                "result = counts_tmp.CALCULATE(rkey).ORDER_BY(rkey.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "rkey": [0, 1, 2, 3, 4],
                    }
                ),
                "to_table_test_16",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_16",
        ),
        # Test 17: UnqualifiedSingular: SINGULAR single-row materialization
        pytest.param(
            PyDoughPandasTest(
                "first_nation = nations.TOP_K(1, by=key.ASC()).SINGULAR()\n"
                "first_tmp = pydough.to_table(first_nation, name='first_nation_t17', temp=True, replace=True)\n"
                "result = first_tmp.CALCULATE(key, name)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [0],
                        "name": ["ALGERIA"],
                    }
                ),
                "to_table_test_17",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_17",
        ),
        # Test 18: UnqualifiedBest: BEST per group materialization
        pytest.param(
            PyDoughPandasTest(
                "best_nation_per_region = regions.nations"
                ".BEST(by=key.ASC(), per='regions')\n"
                "best_tmp = pydough.to_table(best_nation_per_region, name='best_nation_t18', temp=True, replace=True)\n"
                "result = best_tmp.CALCULATE(key, name).ORDER_BY(key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [0, 1, 4, 6, 8],
                        "name": ["ALGERIA", "ARGENTINA", "EGYPT", "FRANCE", "INDIA"],
                    }
                ),
                "to_table_test_18",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_18",
        ),
        # Test 19: to_table result as input
        pytest.param(
            PyDoughPandasTest(
                "step1 = nations.WHERE(region.name == 'ASIA').CALCULATE(nkey=key, nname=name)\n"
                "step1_tmp = pydough.to_table(step1, name='step1_t19', temp=True, replace=True)\n"
                "step2 = step1_tmp.WHERE(nkey < 15)\n"
                "step2_tmp = pydough.to_table(step2, name='step2_t19', temp=True, replace=True)\n"
                "result = step2_tmp.CALCULATE(nkey, nname).ORDER_BY(nkey.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nkey": [8, 9, 12],
                        "nname": ["INDIA", "INDONESIA", "JAPAN"],
                    }
                ),
                "to_table_test_19",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_19",
        ),
        # Test 20: range_collection + to_table
        pytest.param(
            PyDoughPandasTest(
                "numbers = pydough.range_collection('nums', 'num', 1, 6, 1)\n"
                "nums_tmp = pydough.to_table(numbers, name='nums_t20', replace=True)\n"
                "result = nums_tmp.CALCULATE(num).WHERE(num > 2)",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "num": [3, 4, 5],
                    }
                ),
                "to_table_test_20",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_20",
        ),
        # Test 21: dataframe_collection + to_table
        pytest.param(
            PyDoughPandasTest(
                "users = pydough.dataframe_collection('users', users_df, ['user_id'])\n"
                "users_tmp = pydough.to_table(users, name='users_t21', temp=True, replace=True)\n"
                "result = users_tmp.CALCULATE(user_id, user_name).ORDER_BY(user_id.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "user_id": [1, 2, 3],
                        "user_name": ["Alice", "Bob", "Charlie"],
                    }
                ),
                "to_table_test_21",
                kwargs={
                    "users_df": pd.DataFrame(
                        {"user_id": [1, 2, 3], "user_name": ["Alice", "Bob", "Charlie"]}
                    )
                },
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_21",
        ),
        # Test 22: Combined - range_collection + dataframe_collection + to_table
        # Note: Need intermediate CALCULATE to project columns before second CROSS
        pytest.param(
            PyDoughPandasTest(
                "multipliers = pydough.range_collection('mults', 'mult', 1, 4, 1)\n"
                "mult_tmp = pydough.to_table(multipliers, name='mult_t22', replace=True)\n"
                "products = pydough.dataframe_collection('products', products_df, ['pid'])\n"
                "prod_tmp = pydough.to_table(products, name='prod_t22', replace=True)\n"
                "result = mult_tmp.CALCULATE(mult).CROSS(prod_tmp)"
                ".CALCULATE(mult, pid, pname=product_name)"
                ".ORDER_BY(mult.ASC(), pid.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "mult": [1, 1, 2, 2, 3, 3],
                        "pid": [10, 20, 10, 20, 10, 20],
                        "pname": [
                            "Apple",
                            "Banana",
                            "Apple",
                            "Banana",
                            "Apple",
                            "Banana",
                        ],
                    }
                ),
                "to_table_test_22",
                kwargs={
                    "products_df": pd.DataFrame(
                        {"pid": [10, 20], "product_name": ["Apple", "Banana"]}
                    )
                },
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_22",
        ),
        # Test 23: CROSS TPCH view with range_collection view
        # Verifies that a to_table of a TPCH query can be crossed with
        # a to_table of a range_collection.
        pytest.param(
            PyDoughPandasTest(
                "asian_nations = nations.WHERE(region.name == 'ASIA')"
                ".CALCULATE(nkey=key, nname=name)\n"
                "nations_tmp = pydough.to_table(asian_nations, name='asia_nations_t23', replace=True)\n"
                "multipliers = pydough.range_collection('mults', 'mult', 1, 3, 1)\n"
                "mult_tmp = pydough.to_table(multipliers, name='mults_t23', replace=True)\n"
                "result = (\n"
                "    nations_tmp\n"
                "    .CALCULATE(nkey, nname)\n"
                "    .CROSS(mult_tmp)\n"
                "    .CALCULATE(nkey, nname, mult)\n"
                "    .ORDER_BY(nkey.ASC(), mult.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "nkey": [8, 8, 9, 9, 12, 12, 18, 18, 21, 21],
                        "nname": [
                            "INDIA",
                            "INDIA",
                            "INDONESIA",
                            "INDONESIA",
                            "JAPAN",
                            "JAPAN",
                            "CHINA",
                            "CHINA",
                            "VIETNAM",
                            "VIETNAM",
                        ],
                        "mult": [1, 2, 1, 2, 1, 2, 1, 2, 1, 2],
                    }
                ),
                "to_table_test_23",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_23",
        ),
        # Test 24: CROSS TPCH view with dataframe_collection view
        # Verifies that a to_table of a TPCH query can be crossed with
        # a to_table of a dataframe_collection.
        pytest.param(
            PyDoughPandasTest(
                "euro_region = regions.WHERE(name == 'EUROPE').CALCULATE(rkey=key, rname=name)\n"
                "regions_tmp = pydough.to_table(euro_region, name='euro_regions_t24', replace=True)\n"
                "tiers = pydough.dataframe_collection('tiers', tiers_df, ['tier_id'])\n"
                "tiers_tmp = pydough.to_table(tiers, name='tiers_t24', replace=True)\n"
                "result = (\n"
                "    regions_tmp\n"
                "    .CALCULATE(rkey, rname)\n"
                "    .CROSS(tiers_tmp)\n"
                "    .CALCULATE(rkey, rname, tier_id, tier_label)\n"
                "    .ORDER_BY(tier_id.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "rkey": [3, 3, 3],
                        "rname": ["EUROPE", "EUROPE", "EUROPE"],
                        "tier_id": [1, 2, 3],
                        "tier_label": ["Gold", "Silver", "Bronze"],
                    }
                ),
                "to_table_test_24",
                kwargs={
                    "tiers_df": pd.DataFrame(
                        {
                            "tier_id": [1, 2, 3],
                            "tier_label": ["Gold", "Silver", "Bronze"],
                        }
                    )
                },
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_24",
        ),
        # Test 25: BEST where per= ancestor is the to_table collection.
        # Verifies that uniqueness columns from ViewGeneratedCollection are
        # used correctly in the BEST window function's PARTITION BY clause.
        # regions_tmp unique_columns = [['rkey']] (computed from regions metadata key),
        # so PARTITION BY (rkey) is used to find the best nation per region.
        pytest.param(
            PyDoughPandasTest(
                "regions_tmp = pydough.to_table(\n"
                "    regions.CALCULATE(rkey=key, rname=name),\n"
                "    name='regions_t25', replace=True\n"
                ")\n"
                "result = (\n"
                "    regions_tmp\n"
                "    .CALCULATE(rkey, rname)\n"
                "    .CROSS(nations)\n"
                "    .WHERE(region_key == rkey)\n"
                "    .BEST(by=key.ASC(), per='regions_t25')\n"
                "    .CALCULATE(rkey, rname, nkey=key, nname=name)\n"
                "    .ORDER_BY(rkey.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "rkey": [0, 1, 2, 3, 4],
                        "rname": [
                            "AFRICA",
                            "AMERICA",
                            "ASIA",
                            "EUROPE",
                            "MIDDLE EAST",
                        ],
                        "nkey": [0, 1, 8, 6, 4],
                        "nname": [
                            "ALGERIA",
                            "ARGENTINA",
                            "INDIA",
                            "FRANCE",
                            "EGYPT",
                        ],
                    }
                ),
                "to_table_test_25",
                skipped_dialects={"BODOSQL"},
            ),
            id="to_table_test_25",
        ),
        # Test 26: Materializes a PARTITION with
        # a composite unique key (year, month) via to_table,
        # then regroups by a proper subset of that key (year alone).
        # The composite key must be preserved as a single multi-column
        # uniqueness constraint, not flattened into independent single-column
        # keys.
        pytest.param(
            PyDoughPandasTest(
                "monthly = orders.WHERE(ISIN(order_date, (lo_date, hi_date)))"
                ".CALCULATE(oyear=YEAR(order_date), omonth=MONTH(order_date))"
                ".PARTITION(name='monthly_t26', by=(oyear, omonth))"
                ".CALCULATE(oyear, omonth, n=COUNT(orders), tot=SUM(orders.total_price))\n"
                "monthly_tmp = pydough.to_table(monthly, name='monthly_orders_t26', replace=True)\n"
                "result = (\n"
                "    monthly_tmp\n"
                "    .PARTITION(name='yearly_t26', by=oyear)\n"
                "    .CALCULATE(oyear, n=SUM(monthly_tmp.n), tot=SUM(monthly_tmp.tot))\n"
                "    .ORDER_BY(oyear.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oyear": [1998],
                        "n": [1239],
                        "tot": [186673915.16],
                    }
                ),
                "to_table_test_26",
                skipped_dialects={"BODOSQL"},
                kwargs={
                    "lo_date": date(1998, 7, 31),
                    "hi_date": date(1998, 8, 1),
                },
            ),
            id="to_table_test_26",
        ),
        # Test 27: Same as test 26, but confirms a materialized single-column
        # unique key is still handled correctly (sanity check alongside the
        # composite-key fix in test 26).
        pytest.param(
            PyDoughPandasTest(
                "yearly = orders.WHERE(ISIN(order_date, (lo_date, hi_date)))"
                ".CALCULATE(oyear=YEAR(order_date))"
                ".PARTITION(name='yearly_t27', by=oyear)"
                ".CALCULATE(oyear, n=COUNT(orders), tot=SUM(orders.total_price))\n"
                "yearly_tmp = pydough.to_table(yearly, name='yearly_orders_t27', replace=True)\n"
                "result = (\n"
                "    yearly_tmp\n"
                "    .PARTITION(name='regroup_t27', by=oyear)\n"
                "    .CALCULATE(oyear, n=SUM(yearly_tmp.n), tot=SUM(yearly_tmp.tot))\n"
                "    .ORDER_BY(oyear.ASC())\n"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "oyear": [1998],
                        "n": [1239],
                        "tot": [186673915.16],
                    }
                ),
                "to_table_test_27",
                skipped_dialects={"BODOSQL"},
                kwargs={
                    "lo_date": date(1998, 7, 31),
                    "hi_date": date(1998, 8, 1),
                },
            ),
            id="to_table_test_27",
        ),
    ],
)
def tpch_custom_pipeline_to_table_test_data(request) -> PyDoughPandasTest:
    """
    Test data for e2e tests on custom queries using the TPC-H database.
    Returns an instance of PyDoughPandasTest containing information about the
    test.
    """
    return request.param


# Snowflake table name prefix for cross-database writes (read from
# SNOWFLAKE_SAMPLE_DATA, write to E2E_TESTS_DB.PUBLIC)
SNOWFLAKE_TABLE_PREFIX = "E2E_TESTS_DB.PUBLIC."

# For Trino, write to the in-memory connector
TRINO_TABLE_PREFIX = "memory.default."

# For Databricks, the connection's default catalog/schema is the read-only
# tpch_s3_pq.TPCH_SF1 (external S3 location), so write to a separate
# managed catalog/schema instead. Each Python version gets its own schema
# so the parallel CI matrix jobs don't race on the same table names
# NOTE: You'll need to create a new schema for each new Python version,
# e.g. CREATE SCHEMA IF NOT EXISTS e2e_tests_db.to_table_py310;
DATABRICKS_TEST_SCHEMA = f"to_table_py{sys.version_info.major}{sys.version_info.minor}"
DATABRICKS_TABLE_PREFIX = f"e2e_tests_db.{DATABRICKS_TEST_SCHEMA}."


def _strip_temp_for_oracle(test_data: PyDoughPandasTest) -> PyDoughPandasTest:
    """Return a copy of test_data with temp=True removed from the PyDough string.

    Oracle does not support TEMPORARY TABLEs/VIEWs, so tests that use temp=True
    are rewritten to use persistent tables (replace=True is preserved for cleanup).
    """

    if not isinstance(test_data.pydough_function, str):
        return test_data
    return dataclasses.replace(
        test_data,
        pydough_function=re.sub(
            r"temp=True,\s*|,\s*temp=True", "", test_data.pydough_function
        ),
    )


def get_table_prefix_for_dialect(dialect: DatabaseDialect) -> str:
    """Return the appropriate table name prefix for the given database dialect."""
    match dialect:
        # For Snowflake, use cross-database write
        # (read from SNOWFLAKE_SAMPLE_DATA, write to E2E_TESTS_DB.PUBLIC)
        case DatabaseDialect.SNOWFLAKE:
            return SNOWFLAKE_TABLE_PREFIX
        case DatabaseDialect.TRINO:
            return TRINO_TABLE_PREFIX
        case DatabaseDialect.DATABRICKS:
            return DATABRICKS_TABLE_PREFIX
        case _:
            return ""


@pytest.mark.execute
def test_pipeline_tpch_e2e_to_table_all_dialects(
    tpch_custom_pipeline_to_table_test_data: PyDoughPandasTest,
    all_dialects_tpch_db_context: tuple[DatabaseContext, GraphMetadata],
):
    """
    Test executing to_table e2e tests for all supported database dialects.
    Uses the all_dialects_tpch_db_context fixture to run on sqlite, mysql,
    postgres, and snowflake.
    """
    db_context, graph = all_dialects_tpch_db_context

    if db_context.dialect == DatabaseDialect.BODOSQL:
        pytest.skip("TODO: (gh#500) to_table() is not yet implemented for BodoSQL")

    table_prefix: str = get_table_prefix_for_dialect(db_context.dialect)

    test_data = tpch_custom_pipeline_to_table_test_data
    if db_context.dialect in (DatabaseDialect.ORACLE, DatabaseDialect.TRINO):
        test_data = _strip_temp_for_oracle(test_data)

    test_data.run_e2e_test(
        lambda _: graph,  # graph_fetcher that returns the graph directly
        db_context,
        coerce_types=True,
        table_name_prefix=table_prefix,
    )


@pytest.mark.execute
def test_pipeline_tpch_sql_to_table_all_dialects(
    tpch_custom_pipeline_to_table_test_data: PyDoughPandasTest,
    all_dialects_tpch_db_context: tuple[DatabaseContext, GraphMetadata],
    get_sql_test_filename: Callable[[str, DatabaseDialect], str],
    update_tests: bool,
):
    """
    Test/update expected SQL output for to_table tests across all dialects.
    Uses the all_dialects_tpch_db_context fixture to run on sqlite, mysql,
    postgres, and snowflake.
    """
    db_context, graph = all_dialects_tpch_db_context

    table_prefix: str = get_table_prefix_for_dialect(db_context.dialect)

    test_data = tpch_custom_pipeline_to_table_test_data
    if db_context.dialect in (DatabaseDialect.ORACLE, DatabaseDialect.TRINO):
        test_data = _strip_temp_for_oracle(test_data)

    sql_file_path: str = get_sql_test_filename(
        test_data.test_name,
        db_context.dialect,
    )
    test_data.run_sql_test(
        lambda _: graph,  # graph_fetcher that returns the graph directly
        sql_file_path,
        update_tests,
        db_context,
        table_name_prefix=table_prefix,
    )


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughPandasTest(
                window_filter_order_1,
                "TPCH",
                lambda: pd.DataFrame(),
                "window_filter_order_1",
                skipped_dialects={"BODOSQL"},
            ),
            id="window_filter_order_1",
        ),
    ]
)
def tpch_custom_to_table_test_data(request) -> PyDoughPandasTest:
    """
    Test data for e2e tests on custom queries using the TPC-H database.
    Returns an instance of PyDoughPandasTest containing information about the
    test.
    """
    return request.param


@pytest.mark.execute
@pytest.mark.parametrize(
    "as_view, replace, temp",
    [
        (False, False, False),
        (False, False, True),
        (True, False, True),
        (True, False, False),
        (False, True, False),
        (False, True, True),
        (True, True, False),
        (True, True, True),
    ],
)
def test_pipeline_to_table_ddl(
    tpch_custom_to_table_test_data: PyDoughPandasTest,
    all_dialects_tpch_db_context: tuple[DatabaseContext, GraphMetadata],
    as_view: bool,
    replace: bool,
    temp: bool,
    caplog: pytest.LogCaptureFixture,
):
    """
    Test that a simple to_table call can be materialized and executed on the
    database.
    Args:
    - tpch_custom_to_table_test_data: Test data for the to_table test, containing
        the PyDough code to_run.
    - get_sample_graph: Fixture to get the sample graph.
    - sqlite_tpch_db_context: Fixture to get the database context
        for the TPC-H database on SQLite.
    - as_view: Whether to create the table as a view or a table.
    - replace: Whether to replace the table/view if it already exists.
    - temp: Whether to create a temporary materialized view/table.
    - caplog: Fixture to capture logs for assertions. Used to verify that
        the expected [DROP and ] CREATE statement(s) is logged when
        running to_table.
    """

    db_context, graph = all_dialects_tpch_db_context

    table_prefix: str = get_table_prefix_for_dialect(db_context.dialect)

    # TEMP VIEWS (not tables) are not supported for Snowflake, MySQL, Postgres, and Oracle.
    # So run and catch PyDoughException that indicates temp view is not supported, and skip the rest of the test in that case.
    if (
        temp
        and as_view
        and db_context.dialect
        in {
            DatabaseDialect.SNOWFLAKE,
            DatabaseDialect.MYSQL,
            DatabaseDialect.POSTGRES,
            DatabaseDialect.ORACLE,
            DatabaseDialect.TRINO,
        }
    ):
        with pytest.raises(
            PyDoughException, match="TEMPORARY VIEW is not supported for"
        ):
            tpch_custom_to_table_test_data.run_e2e_test_to_table(
                lambda _: graph,
                db_context,
                as_view=as_view,
                replace=replace,
                temp=temp,
                table_name_prefix=table_prefix,
            )
        return
    # TEMP TABLES are not supported for Oracle/Trino.
    if (
        temp
        and not as_view
        and db_context.dialect in {DatabaseDialect.ORACLE, DatabaseDialect.TRINO}
    ):
        with pytest.raises(
            PyDoughException, match="TEMPORARY TABLE is not supported for"
        ):
            tpch_custom_to_table_test_data.run_e2e_test_to_table(
                lambda _: graph,
                db_context,
                as_view=as_view,
                replace=replace,
                temp=temp,
                table_name_prefix=table_prefix,
            )
        return
    caplog.set_level(logging.INFO)
    tpch_custom_to_table_test_data.run_e2e_test_to_table(
        lambda _: graph,
        db_context,
        as_view=as_view,
        replace=replace,
        temp=temp,
        table_name_prefix=table_prefix,
    )
    expected_create_statement = "CREATE"

    table_or_view = " VIEW" if as_view else " TABLE"

    # Databricks does not support temporary tables, only temporary views,
    # so to_table() falls back to creating a TEMPORARY VIEW when temp=True
    # and as_view=False.
    if db_context.dialect == DatabaseDialect.DATABRICKS and temp and not as_view:
        table_or_view = " VIEW"

    # SQLite, PostgreSQL, MySQL, Trino, Oracle, and Databricks do not support
    # REPLACE TABLE.
    # Also, SQLite/Trino do not support REPLACE VIEW too but other dialects too.
    # So table/view will be dropped first if replace and the other conditions
    # are met. In this case, look for DROP then CREATE statements in the logs.
    if replace:
        if (
            table_or_view == " TABLE"
            and db_context.dialect
            in {
                DatabaseDialect.SQLITE,
                DatabaseDialect.POSTGRES,
                DatabaseDialect.MYSQL,
                DatabaseDialect.ORACLE,
                DatabaseDialect.TRINO,
                DatabaseDialect.DATABRICKS,
            }
        ) or (
            table_or_view == " VIEW"
            and db_context.dialect
            in {
                DatabaseDialect.SQLITE,
                DatabaseDialect.TRINO,
            }
        ):
            expected_create_statement = rf"DROP.*{table_or_view} IF EXISTS.*{re.escape(expected_create_statement)}"
        else:
            expected_create_statement += " OR REPLACE"

    # SQLite does not support creating persistent views
    # that reference attached databases.
    # SQLite the only one that supports temporary views.
    # So the view will be created as TEMPORARY.
    if db_context.dialect == DatabaseDialect.SQLITE and as_view and not temp or temp:
        expected_create_statement += " TEMPORARY"

    expected_create_statement += table_or_view

    assert re.search(expected_create_statement, caplog.text, re.DOTALL), (
        f"Expected to see '{expected_create_statement}' in the logs when running to_table"
    )
