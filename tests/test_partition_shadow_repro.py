"""Regression coverage for references to shadowed partition keys."""

import sqlite3

import pytest

from pydough import init_pydough_context, to_sql
from pydough.database_connectors import (
    DatabaseContext,
    DatabaseDialect,
    empty_connection,
)
from tests.test_pydough_functions.partition_shadow_functions import (
    defog_renamed_count,
    defog_shadowed_count,
    direct_max,
    nested_partition_aggregation,
    renamed_max,
    shadowed_distinct,
    shadowed_filtered,
    shadowed_max,
    shadowed_multiple_keys,
    shadowed_multiple_traversals,
    shadowed_unprojected,
    type_changing_shadow,
)


@pytest.fixture
def sample_db():
    conn = sqlite3.connect(":memory:")
    conn.execute("ATTACH DATABASE ':memory:' AS tpch")
    conn.execute(
        "CREATE TABLE tpch.NATION (n_nationkey INT, n_name TEXT, n_regionkey INT)"
    )
    conn.execute("CREATE TABLE tpch.REGION (r_regionkey INT, r_name TEXT)")
    conn.execute("CREATE TABLE tpch.CUSTOMER (c_custkey INT, c_nationkey INT)")
    conn.executemany(
        "INSERT INTO tpch.NATION VALUES (?, ?, ?)",
        [(1, "ALGERIA", 0), (2, "ARGENTINA", 1)],
    )
    conn.executemany(
        "INSERT INTO tpch.REGION VALUES (?, ?)", [(0, "AFRICA"), (1, "AMERICA")]
    )
    conn.executemany(
        "INSERT INTO tpch.CUSTOMER VALUES (?, ?)", [(1, 1), (2, 1), (3, 2)]
    )
    yield conn
    conn.close()


def query_rows(fn, graph, db):
    root = init_pydough_context(graph)(fn)()
    sql = to_sql(
        root,
        metadata=graph,
        database=DatabaseContext(empty_connection, DatabaseDialect.SQLITE),
    )
    return db.execute(sql).fetchall()


def test_shadowed_key_matches_renamed_and_direct_controls(tpch_graph, sample_db):
    expected = [("algeria", 0), ("argentina", 1)]
    assert query_rows(shadowed_max, tpch_graph, sample_db) == expected
    assert query_rows(renamed_max, tpch_graph, sample_db) == expected
    assert query_rows(direct_max, tpch_graph, sample_db) == expected


def test_shadowed_key_with_distinct_traversal(tpch_graph, sample_db):
    assert query_rows(shadowed_distinct, tpch_graph, sample_db) == [
        ("algeria", 2),
        ("argentina", 1),
    ]


def test_multiple_shadowed_partition_keys(tpch_graph, sample_db):
    assert query_rows(shadowed_multiple_keys, tpch_graph, sample_db) == [
        ("algeria", 10, 0),
        ("argentina", 11, 1),
    ]


def test_unprojected_shadowed_key(tpch_graph, sample_db):
    assert query_rows(shadowed_unprojected, tpch_graph, sample_db) == [(0,), (1,)]


def test_multiple_traversals(tpch_graph, sample_db):
    assert query_rows(shadowed_multiple_traversals, tpch_graph, sample_db) == [
        ("algeria", 0, 2),
        ("argentina", 1, 1),
    ]


def test_filter_on_traversal_aggregate(tpch_graph, sample_db):
    assert query_rows(shadowed_filtered, tpch_graph, sample_db) == [("algeria", 2)]


def test_type_changing_shadow(tpch_graph, sample_db):
    assert query_rows(type_changing_shadow, tpch_graph, sample_db) == [
        ("0", 0),
        ("1", 1),
    ]


def test_defog_shadowed_key_matches_renamed_control(defog_graphs):
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(
            "CREATE TABLE doctors (doc_id INT, first_name TEXT, last_name TEXT)"
        )
        conn.execute("CREATE TABLE treatments (treatment_id INT, doc_id INT)")
        conn.executemany(
            "INSERT INTO doctors VALUES (?, ?, ?)",
            [(1, "Ada", "Smith"), (2, "Bob", "Jones")],
        )
        conn.executemany(
            "INSERT INTO treatments VALUES (?, ?)", [(1, 1), (2, 1), (3, 2)]
        )
        graph = defog_graphs("DermTreatment")
        expected = [("Ada-Smith", 2, 1), ("Bob-Jones", 1, 1)]
        assert query_rows(defog_renamed_count, graph, conn) == expected
        assert query_rows(defog_shadowed_count, graph, conn) == expected
    finally:
        conn.close()


def test_nested_partition_child_aggregation(tpch_graph, sample_db):
    sample_db.execute("CREATE TABLE tpch.ORDERS (o_orderkey INT, o_orderdate TEXT)")
    sample_db.executemany(
        "INSERT INTO tpch.ORDERS VALUES (?, ?)",
        [(1, "2024-01-01"), (2, "2024-01-01"), (3, "2024-02-01"), (4, "2025-01-01")],
    )
    rows = query_rows(nested_partition_aggregation, tpch_graph, sample_db)
    assert [row[0] for row in rows] == ["2025-01-01", "2024-01-01", "2024-02-01"]
    assert [row[1] for row in rows] == pytest.approx([100, 200 / 3, 100 / 3])
