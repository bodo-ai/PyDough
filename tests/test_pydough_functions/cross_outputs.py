"""Expected TPC-H DataFrames for CROSS pipeline tests."""

import pandas as pd

__all__ = [
    "cross_tpch_empty_lhs_output",
    "cross_tpch_explicit_per_after_join_output",
    "cross_tpch_filter_after_rhs_window_output",
    "cross_tpch_filtered_product_partition_output",
    "cross_tpch_filtered_running_output",
    "cross_tpch_mixed_windows_output",
    "cross_tpch_multi_output",
    "cross_tpch_neighbor_output",
    "cross_tpch_nested_global_windows_output",
    "cross_tpch_nested_partition_windows_output",
    "cross_tpch_nested_per_inner_lhs_output",
    "cross_tpch_overwritten_rhs_column_output",
    "cross_tpch_overwritten_rhs_property_output",
    "cross_tpch_post_cross_window_output",
    "cross_tpch_post_cross_window_per_lhs_ancestor_output",
    "cross_tpch_range_lhs_output",
    "cross_tpch_range_rhs_window_output",
    "cross_tpch_rhs_child_count_output",
    "cross_tpch_rhs_child_global_window_output",
    "cross_tpch_rhs_child_sum_output",
    "cross_tpch_rhs_child_top_k_output",
    "cross_tpch_rhs_filter_after_global_window_output",
    "cross_tpch_rhs_partition_aggregate_output",
    "cross_tpch_rhs_top_k_after_window_output",
    "cross_tpch_rhs_top_k_before_window_output",
    "cross_tpch_rhs_window_no_per_output",
    "cross_tpch_rhs_window_per_customer_output",
    "cross_tpch_rhs_window_per_nation_output",
    "cross_tpch_running_output",
    "cross_tpch_table_scan_child_aggregation_output",
    "cross_tpch_total_window_per_lhs_after_filter_output",
    "cross_tpch_unfiltered_neighbors_output",
    "cross_tpch_window_in_rhs_child_subtree_output",
    "cross_tpch_window_inside_aggregate_output",
    "cross_tpch_without_windows_output",
]


# Expected values for the repository's full TPC-H fixture, not the small repro.
# Each row is (customer, order, amount, running total, previous order, next order).
ORDERS = [
    (1, 454791, 74602.81, 74602.81, None, 579908),
    (1, 579908, 54048.26, 128651.07, 454791, 3868359),
    (1, 3868359, 123076.84, 251727.91, 579908, 4273923),
    (1, 4273923, 95911.01, 347638.92, 3868359, 4808192),
    (1, 4808192, 65478.05, 413116.97, 4273923, 5133509),
    (1, 5133509, 174645.94, 587762.91, 4808192, None),
    (2, 430243, 33082.83, 33082.83, None, 1071617),
    (2, 1071617, 221397.35, 254480.18, 430243, 1374019),
    (2, 1374019, 167016.61, 421496.79, 1071617, 1763205),
    (2, 1763205, 16495.33, 437992.12, 1374019, 1842406),
    (2, 1842406, 174291.41, 612283.53, 1763205, 2992930),
    (2, 2992930, 103297.68, 715581.21, 1842406, 3986496),
    (2, 3986496, 312692.22, 1028273.43, 2992930, None),
]
ORDER_IDS = sorted(oid for _, oid, *_ in ORDERS)
CUSTOMER_KEYS = (1, 2)
REGION_KEYS = (0, 1)
NATION_KEYS = (0, 1)
CUSTOMER_TOTALS = {1: 587762.91, 2: 1028273.43}
RHS_TOTAL = 1616036.34
CROSS_TOTAL = 3232072.68
OUTER_TOTAL = 6464145.36

RUNNING_COLUMNS = ["c", "oid", "running"]
RUNNING_ROWS = [(c, oid, running) for c, oid, _, running, _, _ in ORDERS]
FILTERED_RUNNING_ROWS = [
    (1, 3868359, 123076.84),
    (1, 5133509, 297722.78),
    (2, 1071617, 221397.35),
    (2, 1374019, 388413.96),
    (2, 1842406, 562705.37),
    (2, 2992930, 666003.05),
    (2, 3986496, 978695.27),
]
NEIGHBOR_COLUMNS = ["c", "oid", "prev_oid", "next_oid"]
NEIGHBOR_ROWS = [(c, oid, prev, nxt) for c, oid, _, _, prev, nxt in ORDERS]
MULTI_COLUMNS = ["c", "oid", "running", "prev_oid"]
MULTI_ROWS = [(c, oid, running, prev) for c, oid, _, running, prev, _ in ORDERS]

# The per-nation test deliberately includes multiple customers in a nation.
# Store the expected nation total once, followed by that nation's order IDs.
NATION_ORDERS = [
    (
        1064401.16,
        [
            491620,
            1521157,
            1932643,
            1967460,
            3051136,
            3938022,
            4114983,
            5414466,
            5534435,
            5566567,
        ],
    ),
    (
        3036045.54,
        [
            9154,
            224167,
            287619,
            869574,
            905633,
            1603585,
            1718016,
            1953381,
            1991461,
            2248546,
            2630562,
            2651266,
            2958117,
            3378979,
            3540450,
            3554659,
            4129186,
            4243392,
            4764293,
            5366593,
            5693440,
            5880160,
        ],
    ),
    (
        2648536.79,
        [
            164711,
            385825,
            1192231,
            1226497,
            1590469,
            1755398,
            1944711,
            1953441,
            1978756,
            2459619,
            2765152,
            2986913,
            3251169,
            3421092,
            3683623,
            3951331,
            4320612,
            4960614,
            5453440,
            5612065,
        ],
    ),
    (
        3039585.48,
        [
            36422,
            816323,
            859108,
            883557,
            895172,
            916775,
            1490087,
            1774689,
            2126688,
            2917345,
            3069221,
            3354726,
            3487745,
            3580034,
            3916288,
            3942656,
            4141668,
            4243142,
            4407621,
            4616224,
        ],
    ),
    (1028273.43, [430243, 1071617, 1374019, 1763205, 1842406, 2992930, 3986496]),
    (587762.91, [454791, 579908, 3868359, 4273923, 4808192, 5133509]),
    (
        1634983.7,
        [
            1073670,
            1201223,
            1859778,
            1925447,
            2415204,
            3692388,
            4208674,
            4225824,
            4550145,
            4659813,
            5091364,
            5805349,
            5987111,
        ],
    ),
    (
        2957861.16,
        [
            135943,
            1485505,
            1894087,
            1959075,
            2014848,
            2096544,
            2943521,
            3038880,
            3211909,
            3318789,
            3431909,
            3995111,
            4163013,
            4328998,
            4860421,
            5090183,
        ],
    ),
    (
        2404167.0,
        [
            212870,
            306439,
            835173,
            1406820,
            2073893,
            2290245,
            2420194,
            3154370,
            3783492,
            4204384,
            4569348,
            5692738,
            5885190,
        ],
    ),
]


def cross_tpch_running_output() -> pd.DataFrame:
    """
    Expected output for the `running` test using the TPC-H dataset.
    """
    return pd.DataFrame(RUNNING_ROWS, columns=RUNNING_COLUMNS)


def cross_tpch_neighbor_output() -> pd.DataFrame:
    """
    Expected output for the `neighbor` test using the TPC-H dataset.
    """
    return pd.DataFrame(NEIGHBOR_ROWS, columns=NEIGHBOR_COLUMNS)


def cross_tpch_unfiltered_neighbors_output() -> pd.DataFrame:
    """
    Expected output for the `unfiltered_neighbors` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(k, *row) for k in CUSTOMER_KEYS for row in NEIGHBOR_ROWS],
        columns=["k", *NEIGHBOR_COLUMNS],
    )


def cross_tpch_post_cross_window_output() -> pd.DataFrame:
    """
    Expected output for the `post_cross_window` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(k, c, oid, CROSS_TOTAL) for k in CUSTOMER_KEYS for c, oid, *_ in ORDERS],
        columns=["k", "c", "oid", "cross_total"],
    )


def cross_tpch_filtered_running_output() -> pd.DataFrame:
    """
    Expected output for the `filtered_running` test using the TPC-H dataset.
    """
    return pd.DataFrame(FILTERED_RUNNING_ROWS, columns=RUNNING_COLUMNS)


def cross_tpch_mixed_windows_output() -> pd.DataFrame:
    """
    Expected output for the `mixed_windows` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(k, *row, CROSS_TOTAL) for k in CUSTOMER_KEYS for row in RUNNING_ROWS],
        columns=["k", *RUNNING_COLUMNS, "cross_total"],
    )


def cross_tpch_multi_output() -> pd.DataFrame:
    """
    Expected output for the `multi` test using the TPC-H dataset.
    """
    return pd.DataFrame(MULTI_ROWS, columns=MULTI_COLUMNS)


def cross_tpch_nested_partition_windows_output() -> pd.DataFrame:
    """
    Expected output for the `nested_partition_windows` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (r, k, *row, CROSS_TOTAL, OUTER_TOTAL)
            for r in REGION_KEYS
            for k in CUSTOMER_KEYS
            for row in RUNNING_ROWS
        ],
        columns=["r", "k", *RUNNING_COLUMNS, "inner_total", "outer_total"],
    )


def cross_tpch_without_windows_output() -> pd.DataFrame:
    """
    Expected output for the `without_windows` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(k, c, oid, amount) for k in CUSTOMER_KEYS for c, oid, amount, *_ in ORDERS],
        columns=["k", "c", "oid", "amount"],
    )


def cross_tpch_filtered_product_partition_output() -> pd.DataFrame:
    """
    Expected output for the `filtered_product_partition` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(1, *row) for row in FILTERED_RUNNING_ROWS]
        + [(2, 2, 1071617, 221397.35), (2, 2, 3986496, 534089.57)],
        columns=["k", *RUNNING_COLUMNS],
    )


def cross_tpch_rhs_window_no_per_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_window_no_per` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (k, oid, rank, RHS_TOTAL)
            for k in CUSTOMER_KEYS
            for rank, oid in enumerate(ORDER_IDS, start=1)
        ],
        columns=["k", "oid", "r", "tot"],
    )


def cross_tpch_rhs_window_per_nation_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_window_per_nation` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (k, oid, total)
            for k in CUSTOMER_KEYS
            for total, order_ids in NATION_ORDERS
            for oid in order_ids
        ],
        columns=["k", "oid", "s"],
    )


def cross_tpch_rhs_window_per_customer_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_window_per_customer` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(nk, oid, CUSTOMER_TOTALS[c]) for nk in NATION_KEYS for c, oid, *_ in ORDERS],
        columns=["nk", "oid", "s"],
    )


def cross_tpch_rhs_partition_aggregate_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_partition_aggregate` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(c, {1: 6, 2: 7}[c], oid, running) for c, oid, running in RUNNING_ROWS],
        columns=["c", "n", "oid", "running"],
    )


def cross_tpch_total_window_per_lhs_after_filter_output() -> pd.DataFrame:
    """
    Expected output for the `window_per_lhs_after_filter` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(c, oid, CUSTOMER_TOTALS[c]) for c, oid, *_ in ORDERS],
        columns=["k", "oid", "total"],
    )


def cross_tpch_rhs_filter_after_global_window_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_filter_after_global_window` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(c, oid, RHS_TOTAL) for c, oid, *_ in ORDERS],
        columns=["k", "oid", "total"],
    )


def cross_tpch_rhs_top_k_before_window_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_top_k_before_window` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(k, oid, 107685.64) for k in CUSTOMER_KEYS for oid in ORDER_IDS[:2]],
        columns=["k", "oid", "tot"],
    )


def cross_tpch_filter_after_rhs_window_output() -> pd.DataFrame:
    """
    Expected output for the `_cross_tpch_filter_after_rhs_window` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (c, oid, running)
            for c, oid, amount, running, *_ in ORDERS
            if amount > 100000
        ],
        columns=RUNNING_COLUMNS,
    )


def cross_tpch_rhs_top_k_after_window_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_top_k_after_window` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(k, oid, RHS_TOTAL) for k in CUSTOMER_KEYS for oid in ORDER_IDS[:2]],
        columns=["k", "oid", "tot"],
    )


def cross_tpch_nested_global_windows_output() -> pd.DataFrame:
    """
    Expected output for the `nested_global_windows` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (rk, k, oid, RHS_TOTAL, CROSS_TOTAL, OUTER_TOTAL)
            for rk in REGION_KEYS
            for k in CUSTOMER_KEYS
            for oid in ORDER_IDS
        ],
        columns=["rk", "k", "oid", "t", "inner_total", "outer_total"],
    )


def cross_tpch_nested_per_inner_lhs_output() -> pd.DataFrame:
    """
    Expected output for the `nested_per_inner_lhs` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (rk, k, oid, RHS_TOTAL)
            for rk in REGION_KEYS
            for k in CUSTOMER_KEYS
            for oid in ORDER_IDS
        ],
        columns=["rk", "k", "oid", "t"],
    )


def cross_tpch_window_inside_aggregate_output() -> pd.DataFrame:
    """
    Expected output for the `window_inside_aggregate` test
    using the TPC-H dataset.
    """
    return pd.DataFrame([(1, 42016944.84), (2, 42016944.84)], columns=["k", "total"])


def cross_tpch_window_in_rhs_child_subtree_output() -> pd.DataFrame:
    """
    Expected output for the `window_in_rhs_child_subtree` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (nk, ck, total)
            for nk in NATION_KEYS
            for ck, total in [(1, 3526577.46), (2, 7197914.01)]
        ],
        columns=["nk", "ck", "total"],
    )


def cross_tpch_explicit_per_after_join_output() -> pd.DataFrame:
    """
    Expected output for the `explicit_per_after_join` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (k, c, oid, 2 * CUSTOMER_TOTALS[c])
            for k in CUSTOMER_KEYS
            for c, oid, *_ in ORDERS
        ],
        columns=["k", "c", "oid", "total"],
    )


def cross_tpch_post_cross_window_per_lhs_ancestor_output() -> pd.DataFrame:
    """
    Expected output for the `post_cross_window_per_lhs_ancestor` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (1, nk, oid, 2 * len(ORDER_IDS), CROSS_TOTAL)
            for nk in (1, 2)
            for oid in ORDER_IDS
        ],
        columns=["rk", "nk", "oid", "n", "total"],
    )


def cross_tpch_range_lhs_output() -> pd.DataFrame:
    """
    Expected output for the `range_lhs` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (i, oid, rank, RHS_TOTAL)
            for i in (0, 1)
            for rank, oid in enumerate(ORDER_IDS, start=1)
        ],
        columns=["i", "oid", "r", "tot"],
    )


def cross_tpch_table_scan_child_aggregation_output() -> pd.DataFrame:
    """
    Expected output for the `table_scan_child_aggregation` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        {
            "moment_id": [1, 1, 2, 2, 3, 3],
            "customer_id": [1, 2, 1, 2, 1, 2],
            "total_ever": [
                587762.91,
                1028273.43,
                587762.91,
                1028273.43,
                587762.91,
                1028273.43,
            ],
        }
    )


def cross_tpch_rhs_child_count_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_child_count` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(nk, ck, n) for nk in NATION_KEYS for ck, n in [(1, 6), (2, 7)]],
        columns=["nk", "ck", "n"],
    )


def cross_tpch_rhs_child_sum_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_child_sum` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(nk, ck, CUSTOMER_TOTALS[ck]) for nk in NATION_KEYS for ck in CUSTOMER_KEYS],
        columns=["nk", "ck", "total"],
    )


def cross_tpch_rhs_child_global_window_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_child_global_window` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [(nk, ck, RHS_TOTAL * n) for nk in NATION_KEYS for ck, n in [(1, 6), (2, 7)]],
        columns=["nk", "ck", "total"],
    )


def cross_tpch_rhs_child_top_k_output() -> pd.DataFrame:
    """
    Expected output for the `rhs_child_top_k` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (k, nk, total)
            for k in CUSTOMER_KEYS
            for nk, total in [(0, 0.0), (1, 7498.12)]
        ],
        columns=["k", "nk", "top_total"],
    )


def cross_tpch_range_rhs_window_output() -> pd.DataFrame:
    """
    Expected output for the `range_rhs_window` test using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (k, i, i, running)
            for k in CUSTOMER_KEYS
            for i, running in [(1, 1), (2, 3), (3, 6)]
        ],
        columns=["k", "i", "rank", "running"],
    )


def cross_tpch_overwritten_rhs_property_output() -> pd.DataFrame:
    """
    Expected output for the `overwritten_rhs_property` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (k, oid, amount + 100)
            for k in CUSTOMER_KEYS
            for _, oid, amount, *_ in ORDERS
        ],
        columns=["k", "oid", "amount"],
    )


def cross_tpch_overwritten_rhs_column_output() -> pd.DataFrame:
    """
    Expected output for the `overwritten_rhs_column` test
    using the TPC-H dataset.
    """
    return pd.DataFrame(
        [
            (rk, nk, name)
            for rk in REGION_KEYS
            for nk, name in [(0, "algeria"), (1, "argentina"), (2, "brazil")]
        ],
        columns=["rk", "nk", "name"],
    )


def cross_tpch_empty_lhs_output() -> pd.DataFrame:
    """
    Expected output for the `empty_lhs` and `empty_rhs` tests
    using the TPC-H dataset.
    """
    return pd.DataFrame(columns=["k", "oid"])
