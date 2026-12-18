"""
Expected values for the CROSS tests in test_pipeline_cross.py.

All values come from the SQLite TPC-H database used by the e2e tests
(`tpch.db`, see demos/setup_tpch.sh). They were derived with plain SQL against
that database, independently of PyDough, using the queries shown next to each
constant.
"""

# Orders of customers 1 and 2, the RHS of most tests. Each row is
# (customer, order, amount, running total, previous order, next order):
#
#   SELECT o_custkey, o_orderkey, o_totalprice,
#     SUM(o_totalprice) OVER (PARTITION BY o_custkey ORDER BY o_orderkey
#       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
#     LAG(o_orderkey) OVER (PARTITION BY o_custkey ORDER BY o_orderkey),
#     LEAD(o_orderkey) OVER (PARTITION BY o_custkey ORDER BY o_orderkey)
#   FROM orders WHERE o_custkey <= 2 ORDER BY o_custkey, o_orderkey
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

# SELECT o_custkey, SUM(o_totalprice) FROM orders
# WHERE o_custkey <= 2 GROUP BY o_custkey
CUSTOMER_TOTALS = {1: 587762.91, 2: 1028273.43}
# SELECT SUM(o_totalprice) FROM orders WHERE o_custkey <= 2
RHS_TOTAL = 1616036.34
# A global window over a CROSS whose LHS has two rows sees every RHS order
# twice. Crossing that result with two more rows (the regions) doubles it again.
CROSS_TOTAL = 2 * RHS_TOTAL
OUTER_TOTAL = 2 * CROSS_TOTAL
# SELECT SUM(o_totalprice) FROM (SELECT o_totalprice FROM orders
#   WHERE o_custkey <= 2 ORDER BY o_orderkey LIMIT 2)
TOP2_TOTAL = 107685.64
# Customers 1-5 are the global TOP_K(5); only customer 3 is in nation 1:
# SELECT c_nationkey, SUM(c_acctbal) FROM customer
# WHERE c_custkey <= 5 GROUP BY c_nationkey
NATION_1_TOP5_BALANCE = 7498.12

RUNNING_COLUMNS = ["c", "oid", "running"]
RUNNING_ROWS = [(c, oid, running) for c, oid, _, running, _, _ in ORDERS]
# Same running total, but only over orders above 100000:
#
#   SELECT o_custkey, o_orderkey,
#     SUM(o_totalprice) OVER (PARTITION BY o_custkey ORDER BY o_orderkey
#       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
#   FROM orders WHERE o_custkey <= 2 AND o_totalprice > 100000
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

# Orders of customers 1-14 grouped by nation. Several nations hold more than
# one of these customers, so a window per nation must not be per customer.
# Each entry is (nation total, order IDs of that nation):
#
#   SELECT c_nationkey, SUM(o_totalprice), GROUP_CONCAT(o_orderkey)
#   FROM orders JOIN customer ON c_custkey = o_custkey
#   WHERE o_custkey <= 14 GROUP BY c_nationkey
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
