"""
Unit tests for `split_partial_aggregates`, focusing on when an aggregate on top
of a join can be split into partial aggregates beneath the join, depending on
which join inputs its grouping keys reference.
"""

from copy import deepcopy

import pytest

from pydough.configs import PyDoughSession
from pydough.conversion.agg_split import split_partial_aggregates
from pydough.pydough_operators import COUNT, EQU, JOIN_STRINGS, SUM, UPPER
from pydough.relational import (
    Aggregate,
    CallExpression,
    Join,
    JoinCardinality,
    JoinType,
    RelationalRoot,
    Scan,
)
from pydough.types import BooleanType, NumericType, StringType
from tests.testing_utilities import (
    make_relational_column_reference,
    make_relational_literal,
)


def build_tpch_scan(table_name: str) -> Scan:
    """
    Builds a scan of a subset of the columns of one of the TPC-H tables used
    by the tests in this file.

    Args:
        `table_name`: The name of the table to scan: CUSTOMER, NATION or
        REGION.

    Returns:
        The Scan node.
    """
    column_types: dict[str, StringType | NumericType]
    match table_name:
        case "CUSTOMER":
            column_types = {
                "c_nationkey": NumericType(),
                "c_mktsegment": StringType(),
                "c_acctbal": NumericType(),
            }
        case "NATION":
            column_types = {
                "n_nationkey": NumericType(),
                "n_name": StringType(),
                "n_regionkey": NumericType(),
            }
        case "REGION":
            column_types = {
                "r_regionkey": NumericType(),
                "r_name": StringType(),
            }
        case _:
            raise ValueError(f"Unsupported table: {table_name}")
    return Scan(
        table_name=f"tpch.{table_name}",
        columns={
            name: make_relational_column_reference(name, typ)
            for name, typ in column_types.items()
        },
    )


@pytest.fixture(
    params=[
        pytest.param(
            (
                RelationalRoot(
                    ordered_columns=[
                        ("label", make_relational_column_reference("label")),
                        ("n", make_relational_column_reference("n")),
                    ],
                    input=Aggregate(
                        input=Join(
                            inputs=[
                                build_tpch_scan("CUSTOMER"),
                                build_tpch_scan("NATION"),
                            ],
                            condition=CallExpression(
                                EQU,
                                BooleanType(),
                                [
                                    make_relational_column_reference(
                                        "c_nationkey", NumericType(), "t0"
                                    ),
                                    make_relational_column_reference(
                                        "n_nationkey", NumericType(), "t1"
                                    ),
                                ],
                            ),
                            join_type=JoinType.INNER,
                            columns={
                                "label": CallExpression(
                                    JOIN_STRINGS,
                                    StringType(),
                                    [
                                        make_relational_literal("-", StringType()),
                                        make_relational_column_reference(
                                            "c_mktsegment", StringType(), "t0"
                                        ),
                                        make_relational_column_reference(
                                            "n_name", StringType(), "t1"
                                        ),
                                    ],
                                ),
                            },
                            cardinality=JoinCardinality.SINGULAR_ACCESS,
                            reverse_cardinality=JoinCardinality.PLURAL_ACCESS,
                        ),
                        keys={
                            "label": make_relational_column_reference(
                                "label", StringType()
                            ),
                        },
                        aggregations={
                            "n": CallExpression(COUNT, NumericType(), []),
                        },
                    ),
                ),
                """
ROOT(columns=[('label', label), ('n', n)], orderings=[])
 AGGREGATE(keys={'label': label}, aggregations={'n': COUNT()})
  JOIN(condition=t0.c_nationkey == t1.n_nationkey, type=INNER, cardinality=SINGULAR_ACCESS, reverse_cardinality=PLURAL_ACCESS, columns={'label': JOIN_STRINGS('-':string, t0.c_mktsegment, t1.n_name)})
   SCAN(table=tpch.CUSTOMER, columns={'c_acctbal': c_acctbal, 'c_mktsegment': c_mktsegment, 'c_nationkey': c_nationkey})
   SCAN(table=tpch.NATION, columns={'n_name': n_name, 'n_nationkey': n_nationkey, 'n_regionkey': n_regionkey})
""",
            ),
            id="two_sided_join_column_key",
        ),
        pytest.param(
            (
                RelationalRoot(
                    ordered_columns=[
                        ("label", make_relational_column_reference("label")),
                        ("n", make_relational_column_reference("n")),
                    ],
                    input=Aggregate(
                        input=Join(
                            inputs=[
                                build_tpch_scan("CUSTOMER"),
                                Join(
                                    inputs=[
                                        build_tpch_scan("NATION"),
                                        build_tpch_scan("REGION"),
                                    ],
                                    condition=CallExpression(
                                        EQU,
                                        BooleanType(),
                                        [
                                            make_relational_column_reference(
                                                "n_regionkey", NumericType(), "t0"
                                            ),
                                            make_relational_column_reference(
                                                "r_regionkey", NumericType(), "t1"
                                            ),
                                        ],
                                    ),
                                    join_type=JoinType.INNER,
                                    columns={
                                        "n_nationkey": make_relational_column_reference(
                                            "n_nationkey", NumericType(), "t0"
                                        ),
                                        "n_name": make_relational_column_reference(
                                            "n_name", StringType(), "t0"
                                        ),
                                        "r_name": make_relational_column_reference(
                                            "r_name", StringType(), "t1"
                                        ),
                                    },
                                    cardinality=JoinCardinality.SINGULAR_ACCESS,
                                    reverse_cardinality=JoinCardinality.PLURAL_ACCESS,
                                ),
                            ],
                            condition=CallExpression(
                                EQU,
                                BooleanType(),
                                [
                                    make_relational_column_reference(
                                        "c_nationkey", NumericType(), "t0"
                                    ),
                                    make_relational_column_reference(
                                        "n_nationkey", NumericType(), "t1"
                                    ),
                                ],
                            ),
                            join_type=JoinType.INNER,
                            columns={
                                "n_name": make_relational_column_reference(
                                    "n_name", StringType(), "t1"
                                ),
                                "r_name": make_relational_column_reference(
                                    "r_name", StringType(), "t1"
                                ),
                            },
                            cardinality=JoinCardinality.SINGULAR_ACCESS,
                            reverse_cardinality=JoinCardinality.PLURAL_ACCESS,
                        ),
                        keys={
                            "label": CallExpression(
                                JOIN_STRINGS,
                                StringType(),
                                [
                                    make_relational_literal("-", StringType()),
                                    make_relational_column_reference(
                                        "n_name", StringType()
                                    ),
                                    make_relational_column_reference(
                                        "r_name", StringType()
                                    ),
                                ],
                            )
                        },
                        aggregations={
                            "n": CallExpression(COUNT, NumericType(), []),
                        },
                    ),
                ),
                """
ROOT(columns=[('label', label), ('n', n)], orderings=[])
 AGGREGATE(keys={'label': label}, aggregations={'agg_0': SUM(agg_0), 'agg_1': SUM(agg_1), 'n': SUM((agg_0 * agg_1))})
  JOIN(condition=t0.c_nationkey == t1.n_nationkey, type=INNER, cardinality=SINGULAR_ACCESS, reverse_cardinality=PLURAL_ACCESS, columns={'agg_0': t0.agg_0, 'agg_1': t1.agg_1, 'label': t1.label, 'n_name': t1.n_name, 'r_name': t1.r_name})
   AGGREGATE(keys={'c_nationkey': c_nationkey}, aggregations={'agg_0': COUNT()})
    SCAN(table=tpch.CUSTOMER, columns={'c_acctbal': c_acctbal, 'c_mktsegment': c_mktsegment, 'c_nationkey': c_nationkey})
   AGGREGATE(keys={'label': JOIN_STRINGS('-':string, n_name, r_name), 'n_nationkey': n_nationkey}, aggregations={'agg_1': COUNT()})
    JOIN(condition=t0.n_regionkey == t1.r_regionkey, type=INNER, cardinality=SINGULAR_ACCESS, reverse_cardinality=PLURAL_ACCESS, columns={'n_name': t0.n_name, 'n_nationkey': t0.n_nationkey, 'r_name': t1.r_name})
     SCAN(table=tpch.NATION, columns={'n_name': n_name, 'n_nationkey': n_nationkey, 'n_regionkey': n_regionkey})
     SCAN(table=tpch.REGION, columns={'r_name': r_name, 'r_regionkey': r_regionkey})
""",
            ),
            id="nested_join_two_sided_inner_key",
        ),
        pytest.param(
            (
                RelationalRoot(
                    ordered_columns=[
                        (
                            "c_mktsegment",
                            make_relational_column_reference("c_mktsegment"),
                        ),
                        ("n_name", make_relational_column_reference("n_name")),
                        ("n", make_relational_column_reference("n")),
                    ],
                    input=Aggregate(
                        input=Join(
                            inputs=[
                                build_tpch_scan("CUSTOMER"),
                                build_tpch_scan("NATION"),
                            ],
                            condition=CallExpression(
                                EQU,
                                BooleanType(),
                                [
                                    make_relational_column_reference(
                                        "c_nationkey", NumericType(), "t0"
                                    ),
                                    make_relational_column_reference(
                                        "n_nationkey", NumericType(), "t1"
                                    ),
                                ],
                            ),
                            join_type=JoinType.INNER,
                            columns={
                                "c_mktsegment": make_relational_column_reference(
                                    "c_mktsegment", StringType(), "t0"
                                ),
                                "n_name": make_relational_column_reference(
                                    "n_name", StringType(), "t1"
                                ),
                            },
                            cardinality=JoinCardinality.SINGULAR_ACCESS,
                            reverse_cardinality=JoinCardinality.PLURAL_ACCESS,
                        ),
                        keys={
                            "c_mktsegment": make_relational_column_reference(
                                "c_mktsegment", StringType()
                            ),
                            "n_name": make_relational_column_reference(
                                "n_name", StringType()
                            ),
                        },
                        aggregations={
                            "n": CallExpression(COUNT, NumericType(), []),
                        },
                    ),
                ),
                """
ROOT(columns=[('c_mktsegment', c_mktsegment), ('n_name', n_name), ('n', n)], orderings=[])
 AGGREGATE(keys={'c_mktsegment': c_mktsegment, 'n_name': n_name}, aggregations={'agg_0': SUM(agg_0), 'agg_1': SUM(agg_1), 'n': SUM((agg_0 * agg_1))})
  JOIN(condition=t0.c_nationkey == t1.n_nationkey, type=INNER, cardinality=SINGULAR_ACCESS, reverse_cardinality=PLURAL_ACCESS, columns={'agg_0': t0.agg_0, 'agg_1': t1.agg_1, 'c_mktsegment': t0.c_mktsegment, 'n_name': t1.n_name})
   AGGREGATE(keys={'c_mktsegment': c_mktsegment, 'c_nationkey': c_nationkey}, aggregations={'agg_0': COUNT()})
    SCAN(table=tpch.CUSTOMER, columns={'c_acctbal': c_acctbal, 'c_mktsegment': c_mktsegment, 'c_nationkey': c_nationkey})
   AGGREGATE(keys={'n_name': n_name, 'n_nationkey': n_nationkey}, aggregations={'agg_1': COUNT()})
    SCAN(table=tpch.NATION, columns={'n_name': n_name, 'n_nationkey': n_nationkey, 'n_regionkey': n_regionkey})
""",
            ),
            id="separate_single_sided_keys",
        ),
        pytest.param(
            (
                RelationalRoot(
                    ordered_columns=[
                        ("segment", make_relational_column_reference("segment")),
                        ("total", make_relational_column_reference("total")),
                    ],
                    input=Aggregate(
                        input=Join(
                            inputs=[
                                build_tpch_scan("CUSTOMER"),
                                build_tpch_scan("NATION"),
                            ],
                            condition=CallExpression(
                                EQU,
                                BooleanType(),
                                [
                                    make_relational_column_reference(
                                        "c_nationkey", NumericType(), "t0"
                                    ),
                                    make_relational_column_reference(
                                        "n_nationkey", NumericType(), "t1"
                                    ),
                                ],
                            ),
                            join_type=JoinType.INNER,
                            columns={
                                "c_mktsegment": make_relational_column_reference(
                                    "c_mktsegment", StringType(), "t0"
                                ),
                                "c_acctbal": make_relational_column_reference(
                                    "c_acctbal", NumericType(), "t0"
                                ),
                            },
                            cardinality=JoinCardinality.SINGULAR_ACCESS,
                            reverse_cardinality=JoinCardinality.PLURAL_ACCESS,
                        ),
                        keys={
                            "segment": CallExpression(
                                UPPER,
                                StringType(),
                                [
                                    make_relational_column_reference(
                                        "c_mktsegment", StringType()
                                    )
                                ],
                            ),
                        },
                        aggregations={
                            "total": CallExpression(
                                SUM,
                                NumericType(),
                                [
                                    make_relational_column_reference(
                                        "c_acctbal", NumericType()
                                    )
                                ],
                            ),
                        },
                    ),
                ),
                """
ROOT(columns=[('segment', segment), ('total', total)], orderings=[])
 AGGREGATE(keys={'segment': segment}, aggregations={'total': SUM(total)})
  JOIN(condition=t0.c_nationkey == t1.n_nationkey, type=INNER, cardinality=SINGULAR_ACCESS, reverse_cardinality=PLURAL_ACCESS, columns={'c_acctbal': t0.c_acctbal, 'c_mktsegment': t0.c_mktsegment, 'segment': t0.segment, 'total': t0.total})
   AGGREGATE(keys={'c_nationkey': c_nationkey, 'segment': UPPER(c_mktsegment)}, aggregations={'total': SUM(c_acctbal)})
    SCAN(table=tpch.CUSTOMER, columns={'c_acctbal': c_acctbal, 'c_mktsegment': c_mktsegment, 'c_nationkey': c_nationkey})
   SCAN(table=tpch.NATION, columns={'n_name': n_name, 'n_nationkey': n_nationkey, 'n_regionkey': n_regionkey})
""",
            ),
            id="calculated_single_sided_key",
        ),
    ],
)
def split_partial_aggregates_test_data(
    request: pytest.FixtureRequest,
) -> tuple[RelationalRoot, str]:
    """
    Test data for `test_split_partial_aggregates`. Each entry is a tuple of:
    - A relational tree with an aggregate directly on top of a join.
    - The expected tree string of that tree after `split_partial_aggregates`.
    """
    # The optimizer mutates its input, so repeated runs need a fresh tree.
    root, expected_tree_string = request.param
    return deepcopy(root), expected_tree_string


def test_split_partial_aggregates(
    split_partial_aggregates_test_data: tuple[RelationalRoot, str],
) -> None:
    """
    Verifies that `split_partial_aggregates` only pushes partial aggregates
    beneath a join when every grouping key references at most one join input.
    Verify that grouping by a join output column containing a two-sided
    expression blocks pushdown, that a two-sided inner-join key blocks
    pushdown across that join, and that single-sided grouping keys still
    allow valid pushdown.
    """
    root, expected_tree_string = split_partial_aggregates_test_data
    result = split_partial_aggregates(root, PyDoughSession())
    assert result.to_tree_string() == expected_tree_string.strip()
