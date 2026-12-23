"""
Unit tests for cardinality-inference properties of `HybridTree`, such as
`is_singular` and `is_reverse_singular`.
"""

import sqlite3
import textwrap
from collections.abc import Callable

import pytest

import pydough
import pydough.pydough_operators as pydop
from pydough import init_pydough_context
from pydough.configs import PyDoughSession
from pydough.conversion.hybrid_expressions import (
    HybridBackRefExpr,
    HybridCollation,
    HybridRefExpr,
    HybridWindowExpr,
)
from pydough.conversion.hybrid_translator import HybridTranslator
from pydough.conversion.hybrid_tree import HybridTree
from pydough.database_connectors import (
    DatabaseConnection,
    DatabaseContext,
    DatabaseDialect,
)
from pydough.metadata import GraphMetadata
from pydough.qdag import PyDoughCollectionQDAG, PyDoughQDAG
from pydough.types import NumericType
from pydough.unqualified import UnqualifiedNode, qualify_node
from tests.test_pydough_functions.simple_pydough_functions import (
    partition_by_shadowed_name,
    tablescan_plural,
    tablescan_singular,
)
from tests.test_pydough_functions.user_collections import (
    crossed_singleton,
    standalone_singleton,
)


def build_hybrid_tree(
    session: PyDoughSession, impl: Callable[[], UnqualifiedNode]
) -> HybridTree:
    """
    Builds the `HybridTree` for the collection returned by a test impl
    function, without needing a live database connection.
    """
    assert session.metadata is not None
    unqualified: UnqualifiedNode = init_pydough_context(session.metadata)(impl)()
    qualified: PyDoughQDAG = qualify_node(unqualified, session)
    assert isinstance(qualified, PyDoughCollectionQDAG)
    return HybridTranslator(session).make_hybrid_tree(
        qualified, parent=None, is_aggregate=False
    )


@pytest.mark.parametrize(
    "impl, expected",
    [
        pytest.param(standalone_singleton, True, id="standalone_singleton"),
        pytest.param(crossed_singleton, False, id="crossed_singleton"),
        pytest.param(tablescan_singular, True, id="tablescan_singular"),
        pytest.param(tablescan_plural, False, id="tablescan_plural"),
    ],
)
def test_is_reverse_singular(
    impl: Callable[[], UnqualifiedNode],
    expected: bool,
    empty_sqlite_tpch_session: PyDoughSession,
) -> None:
    """
    Tests that `HybridTree.is_reverse_singular()` correctly distinguishes
    a collection sitting directly under the root from the same collection
    nested below a `CROSS`, regardless of whether it only has one row.
    """
    tree: HybridTree = build_hybrid_tree(empty_sqlite_tpch_session, impl)
    assert tree.is_reverse_singular() is expected


@pytest.mark.parametrize(
    "impl, expected",
    [
        pytest.param(standalone_singleton, True, id="standalone_singleton"),
        pytest.param(crossed_singleton, False, id="crossed_singleton"),
    ],
)
def test_is_singular(
    impl: Callable[[], UnqualifiedNode],
    expected: bool,
    empty_sqlite_tpch_session: PyDoughSession,
) -> None:
    """
    Tests that `HybridTree.is_singular()` correctly distinguishes a
    collection sitting directly under the root from the same collection
    nested below a `CROSS`.
    """
    tree: HybridTree = build_hybrid_tree(empty_sqlite_tpch_session, impl)
    assert tree.is_singular() is expected


@pytest.mark.parametrize(
    "window_func, kwargs_a, kwargs_b",
    [
        pytest.param(pydop.PREV, {"n": 1}, {"n": 2}, id="prev_offset"),
        pytest.param(pydop.PREV, {"default": 0}, {"default": 100}, id="prev_default"),
        pytest.param(
            pydop.PREV, {"default": 0}, {"default": 0.0}, id="prev_default_int_vs_float"
        ),
        pytest.param(
            pydop.PREV,
            {"default": 0},
            {"default": False},
            id="prev_default_int_vs_bool",
        ),
        pytest.param(
            pydop.PREV, {"default": 0}, {"default": "0"}, id="prev_default_int_vs_str"
        ),
        pytest.param(
            pydop.PERCENTILE,
            {"n_buckets": 2},
            {"n_buckets": 3},
            id="percentile_buckets",
        ),
        pytest.param(
            pydop.RELSUM,
            {"frame": (-1, 0)},
            {"frame": (0, 0)},
            id="relsum_frame",
        ),
        pytest.param(
            pydop.RELSUM,
            {"cumulative": True},
            {"frame": (0, 0)},
            id="relsum_cumulative_vs_frame",
        ),
    ],
)
def test_hybrid_window_expr_kwargs_inequality(
    window_func: pydop.ExpressionWindowOperator,
    kwargs_a: dict[str, object],
    kwargs_b: dict[str, object],
) -> None:
    """
    Tests that `HybridWindowExpr` distinguishes window calls with different
    keyword arguments or value types.
    """
    ref = HybridRefExpr("key", NumericType())
    order = [HybridCollation(ref, True, False)]
    expr_a = HybridWindowExpr(window_func, [ref], [], order, NumericType(), kwargs_a)
    expr_b = HybridWindowExpr(window_func, [ref], [], order, NumericType(), kwargs_b)
    assert expr_a != expr_b


def test_hybrid_window_expr_kwargs_order_invariance() -> None:
    """
    Tests that `HybridWindowExpr` treats identical keyword arguments in
    different insertion orders as equal with matching hashes.
    """
    ref = HybridRefExpr("key", NumericType())
    order = [HybridCollation(ref, True, False)]
    expr_a = HybridWindowExpr(
        pydop.PREV, [ref], [], order, NumericType(), {"n": 2, "default": 5}
    )
    expr_b = HybridWindowExpr(
        pydop.PREV, [ref], [], order, NumericType(), {"default": 5, "n": 2}
    )
    assert expr_a == expr_b
    assert hash(expr_a) == hash(expr_b)


@pytest.mark.parametrize(
    "query, expected",
    [
        pytest.param(
            """
            prev_1 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), n=1))
            prev_2 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), n=2))
            result = TPCH.CALCULATE(total_prev1=SUM(prev_1.v), total_prev2=SUM(prev_2.v))
            """,
            {"total_prev1": 60, "total_prev2": 30},
            id="prev_offset",
        ),
        pytest.param(
            """
            prev_1 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), default=0))
            prev_2 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), default=100))
            result = TPCH.CALCULATE(total_default0=SUM(prev_1.v), total_default100=SUM(prev_2.v))
            """,
            {"total_default0": 60, "total_default100": 160},
            id="prev_default",
        ),
        pytest.param(
            """
            b2 = orders.WHERE(customer_key <= 2).CALCULATE(v=PERCENTILE(by=key.ASC(), n_buckets=2))
            b3 = orders.WHERE(customer_key <= 2).CALCULATE(v=PERCENTILE(by=key.ASC(), n_buckets=3))
            result = TPCH.CALCULATE(max_b2=MAX(b2.v), max_b3=MAX(b3.v))
            """,
            {"max_b2": 2, "max_b3": 3},
            id="percentile_buckets",
        ),
        pytest.param(
            """
            prev_row = orders.WHERE(customer_key <= 2).CALCULATE(v=RELSUM(total_price, by=key.ASC(), frame=(-1, 0)))
            curr_row = orders.WHERE(customer_key <= 2).CALCULATE(v=RELSUM(total_price, by=key.ASC(), frame=(0, 0)))
            result = TPCH.CALCULATE(total_prev=SUM(prev_row.v), total_curr=SUM(curr_row.v))
            """,
            {"total_prev": 1600.0, "total_curr": 1000.0},
            id="relsum_frame",
        ),
        pytest.param(
            """
            cum_row = orders.WHERE(customer_key <= 2).CALCULATE(v=RELSUM(total_price, by=key.ASC(), cumulative=True))
            curr_row = orders.WHERE(customer_key <= 2).CALCULATE(v=RELSUM(total_price, by=key.ASC(), frame=(0, 0)))
            result = TPCH.CALCULATE(total_cum=SUM(cum_row.v), total_curr=SUM(curr_row.v))
            """,
            {"total_cum": 2000.0, "total_curr": 1000.0},
            id="relsum_cumulative_vs_frame",
        ),
    ],
)
def test_window_child_reuse_respects_kwargs(
    query: str,
    expected: dict[str, int | float],
    empty_sqlite_tpch_session: PyDoughSession,
) -> None:
    """
    Tests that child collections with window calls differing only in keyword
    arguments are not reused for each other.
    """
    assert empty_sqlite_tpch_session.metadata is not None
    graph: GraphMetadata = empty_sqlite_tpch_session.metadata
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute('ATTACH DATABASE ":memory:" AS tpch')
        conn.execute(
            "CREATE TABLE tpch.orders (o_orderkey INTEGER, o_custkey INTEGER, o_totalprice REAL)"
        )
        conn.executemany(
            "INSERT INTO tpch.orders VALUES (?, ?, ?)",
            [
                (10, 1, 100.0),
                (20, 1, 200.0),
                (30, 2, 300.0),
                (40, 2, 400.0),
                (50, 3, 500.0),
            ],
        )
        conn.commit()
        db = DatabaseContext(
            DatabaseConnection(conn, DatabaseDialect.SQLITE), DatabaseDialect.SQLITE
        )
        node = pydough.from_string(
            textwrap.dedent(query), answer_variable="result", metadata=graph
        )
        df = pydough.to_df(node, metadata=graph, database=db)
        assert df.to_dict(orient="records") == [expected]
    finally:
        conn.close()


def test_window_child_reuse_identical_kwargs_different_order(
    empty_sqlite_tpch_session: PyDoughSession,
) -> None:
    """
    Tests that child collections with identical window kwargs in different
    orders still reuse the same child CTE.
    """
    assert empty_sqlite_tpch_session.metadata is not None
    graph: GraphMetadata = empty_sqlite_tpch_session.metadata
    query = textwrap.dedent(
        """
        p1 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), n=2, default=5))
        p2 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), default=5, n=2))
        result = TPCH.CALCULATE(s1=SUM(p1.v), s2=SUM(p2.v))
        """
    )
    db = DatabaseContext(None, DatabaseDialect.SQLITE)
    node = pydough.from_string(query, answer_variable="result", metadata=graph)
    sql = pydough.to_sql(node, metadata=graph, database=db)
    assert sql.count("LAG(") == 1


def test_shadowed_key_stays_on_its_own_side_of_the_join(
    empty_sqlite_tpch_session: PyDoughSession,
) -> None:
    tree = build_hybrid_tree(empty_sqlite_tpch_session, partition_by_shadowed_name)
    data, traversal = (child.subtree for child in tree.children)
    assert traversal.join_keys is not None
    [(left, right)] = traversal.join_keys
    assert isinstance(left, HybridRefExpr) and left.name == "name"
    assert isinstance(right, HybridBackRefExpr) and right.back_idx == 1
    assert data.agg_keys is not None and isinstance(data.agg_keys[0], HybridRefExpr)
    assert right.name == data.agg_keys[0].name
    # The traversal already has the key in its join. It must not grow a
    # CALCULATE that copies the internal alias onto the region.
    assert right.name not in traversal.pipeline[-1].terms
