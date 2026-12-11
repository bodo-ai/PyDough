"""
Tests the defined behavior of the expressions
used in relational nodes. These are meant to represent
base expressions like column accesses, literals, and
functions.
"""

from typing import Any

import pytest

from pydough.configs import PyDoughSession
from pydough.conversion.relational_simplification import (
    PredicateSet,
    SimplificationShuttle,
)
from pydough.pydough_operators.expression_operators import (
    ADD,
    LOWER,
    MUL,
    PREV,
    RANKING,
    RELSUM,
    SUM,
)
from pydough.relational import (
    CallExpression,
    ColumnReference,
    ExpressionSortInfo,
    LiteralExpression,
    RelationalExpression,
    WindowCallExpression,
)
from pydough.types import NumericType, StringType, UnknownType


@pytest.mark.parametrize(
    "column_ref, output",
    [
        pytest.param(
            ColumnReference("a", NumericType()),
            "Column(name=a, type=NumericType())",
            id="int_column",
        ),
        pytest.param(
            ColumnReference("b", StringType()),
            "Column(name=b, type=StringType())",
            id="string_column",
        ),
        pytest.param(
            ColumnReference("b", StringType(), "left"),
            "Column(input=left, name=b, type=StringType())",
            id="input_name",
        ),
    ],
)
def test_column_reference_to_string(column_ref: ColumnReference, output: str) -> None:
    """
    Tests the to_string() method of the ColumnReference class.
    """
    assert column_ref.to_string() == output


@pytest.mark.parametrize(
    "ref1, ref2, output",
    [
        pytest.param(
            ColumnReference("a", NumericType()),
            ColumnReference("a", NumericType()),
            True,
            id="same_column",
        ),
        pytest.param(
            ColumnReference("a", NumericType()),
            ColumnReference("b", NumericType()),
            False,
            id="different_name",
        ),
        pytest.param(
            ColumnReference("a", NumericType()),
            ColumnReference("a", StringType()),
            False,
            id="different_type",
        ),
        pytest.param(
            ColumnReference("a", NumericType()),
            LiteralExpression(1, NumericType()),
            False,
            id="different_expr",
        ),
        pytest.param(
            ColumnReference("a", NumericType(), "left"),
            ColumnReference("a", NumericType(), "right"),
            False,
            id="different_input_name",
        ),
        pytest.param(
            ColumnReference("a", NumericType(), "left"),
            ColumnReference("a", NumericType()),
            False,
            id="one_input_name",
        ),
    ],
)
def test_column_reference_equals(
    ref1: ColumnReference, ref2: RelationalExpression, output: bool
) -> None:
    """
    Tests the equality behavior of a ColumnReference with
    another RelationalExpression.
    """
    assert ref1.equals(ref2) == output


@pytest.mark.parametrize(
    "literal, output",
    [
        pytest.param(
            LiteralExpression(1, NumericType()),
            "Literal(value=1, type=NumericType())",
            id="int_literal",
        ),
        pytest.param(
            LiteralExpression("b", StringType()),
            "Literal(value='b', type=StringType())",
            id="string_literal",
        ),
    ],
)
def test_literal_expression_to_string(literal: LiteralExpression, output: str) -> None:
    """
    Tests the to_string() method of the LiteralExpression class.
    """
    assert literal.to_string() == output


@pytest.mark.parametrize(
    "ref1, ref2, output",
    [
        pytest.param(
            LiteralExpression(1, NumericType()),
            LiteralExpression(1, NumericType()),
            True,
            id="same_literal",
        ),
        pytest.param(
            LiteralExpression(1, NumericType()),
            LiteralExpression(2, NumericType()),
            False,
            id="different_value",
        ),
        pytest.param(
            LiteralExpression(1, NumericType()),
            LiteralExpression(1, UnknownType()),
            False,
            id="different_type",
        ),
        pytest.param(
            LiteralExpression(1, NumericType()),
            ColumnReference("a", NumericType()),
            False,
            id="different_expr",
        ),
    ],
)
def test_literals_equal(
    ref1: LiteralExpression, ref2: RelationalExpression, output: bool
) -> None:
    """
    Tests the equality behavior of a LiteralExpression with
    another RelationalExpression.
    """
    assert ref1.equals(ref2) == output


@pytest.mark.parametrize(
    "ordering, output",
    [
        pytest.param(
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            "ExpressionSortInfo(expression=Column(name=a, type=NumericType()), ascending=True, nulls_first=True)",
            id="asc_nulls_first",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("b", NumericType()), True, False),
            "ExpressionSortInfo(expression=Column(name=b, type=NumericType()), ascending=True, nulls_first=False)",
            id="asc_nulls_last",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("c", NumericType()), False, True),
            "ExpressionSortInfo(expression=Column(name=c, type=NumericType()), ascending=False, nulls_first=True)",
            id="desc_nulls_first",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("d", NumericType()), False, False),
            "ExpressionSortInfo(expression=Column(name=d, type=NumericType()), ascending=False, nulls_first=False)",
            id="desc_nulls_last",
        ),
    ],
)
def test_expression_sort_info_to_string(
    ordering: ExpressionSortInfo, output: str
) -> None:
    """
    Tests the to_string() method of the ExpressionSortInfo class.
    """
    assert ordering.to_string() == output


@pytest.mark.parametrize(
    "ordering1, ordering2, output",
    [
        pytest.param(
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            True,
            id="same_ordering",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            ExpressionSortInfo(ColumnReference("b", NumericType()), True, True),
            False,
            id="different_column",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            ExpressionSortInfo(ColumnReference("a", NumericType()), False, True),
            False,
            id="different_asc",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, False),
            False,
            id="different_nulls_first",
        ),
        pytest.param(
            ExpressionSortInfo(ColumnReference("a", NumericType()), True, True),
            LiteralExpression(1, NumericType()),
            False,
            id="different_nodes",
        ),
    ],
)
def test_expression_sort_info_equals(
    ordering1: ExpressionSortInfo, ordering2: Any, output: bool
) -> None:
    """
    Tests the equality behavior of a ExpressionSortInfo with
    another object.
    """
    assert (ordering1 == ordering2) == output


@pytest.mark.parametrize(
    "expr, output",
    [
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            "Call(op=LOWER, inputs=[Column(name=a, type=StringType())], return_type=StringType())",
            id="lower",
        ),
        pytest.param(
            CallExpression(SUM, NumericType(), [ColumnReference("a", NumericType())]),
            "Call(op=SUM, inputs=[Column(name=a, type=NumericType())], return_type=NumericType())",
            id="sum",
        ),
    ],
)
def test_call_expressions_to_string(expr: CallExpression, output: str) -> None:
    """
    Tests the to_string() method of the CallExpression class.
    """
    assert expr.to_string() == output


@pytest.mark.parametrize(
    "expr1, expr2, output",
    [
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            True,
            id="same_call",
        ),
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            CallExpression(LOWER, StringType(), [ColumnReference("b", StringType())]),
            False,
            id="different_column",
        ),
        pytest.param(
            CallExpression(SUM, NumericType(), [ColumnReference("a", NumericType())]),
            CallExpression(LOWER, NumericType(), [ColumnReference("a", NumericType())]),
            False,
            id="different_arg_type",
        ),
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            CallExpression(SUM, NumericType(), [ColumnReference("a", StringType())]),
            False,
            id="different_op",
        ),
        pytest.param(
            CallExpression(SUM, NumericType(), [ColumnReference("a", NumericType())]),
            CallExpression(SUM, UnknownType(), [ColumnReference("a", NumericType())]),
            False,
            id="different_return_type",
        ),
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            LiteralExpression(1, NumericType()),
            False,
            id="different_expr",
        ),
    ],
)
def test_call_expressions_equal(
    expr1: CallExpression, expr2: RelationalExpression, output: bool
) -> None:
    """
    Tests the equality behavior of a CallExpression with another
    RelationalExpression.
    """
    assert expr1.equals(expr2) == output


@pytest.mark.parametrize(
    "expr, output",
    [
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("a", StringType())]),
            False,
            id="lower",
        ),
        pytest.param(
            CallExpression(SUM, NumericType(), [ColumnReference("a", NumericType())]),
            True,
            id="sum",
        ),
    ],
)
def test_call_expression_is_aggregation(expr: CallExpression, output: bool) -> None:
    """
    Tests the is_aggregation property of the CallExpression class.
    """
    assert expr.is_aggregation == output


@pytest.mark.parametrize(
    "left, right, expected",
    [
        pytest.param(
            ColumnReference("a", NumericType(), "t0"),
            ColumnReference("a", NumericType(), "t1"),
            False,
            id="same_name_different_input",
        ),
        pytest.param(
            ColumnReference("a", NumericType()),
            ColumnReference("a", StringType()),
            False,
            id="same_name_different_type",
        ),
        pytest.param(
            CallExpression(LOWER, StringType(), [ColumnReference("s", StringType())]),
            CallExpression(LOWER, StringType(), [ColumnReference("s", StringType())]),
            True,
            id="same_computed_expression",
        ),
        pytest.param(
            CallExpression(
                ADD,
                NumericType(),
                [
                    ColumnReference("x", NumericType()),
                    LiteralExpression(1, NumericType()),
                ],
            ),
            CallExpression(
                ADD,
                NumericType(),
                [
                    ColumnReference("x", NumericType()),
                    LiteralExpression(1, NumericType()),
                ],
            ),
            True,
            id="same_expression_with_literal",
        ),
    ],
)
def test_relational_expression_is_same_key(
    left: RelationalExpression, right: RelationalExpression, expected: bool
) -> None:
    """
    Tests that deduplication distinguishes input bindings and types, and
    recognizes equivalent computed keys.
    """
    assert left.is_same_key(right) == expected


@pytest.mark.parametrize(
    "partition_names, order_name, ascending, nulls_first, kwargs, expected",
    [
        pytest.param(
            ["a"], "b", True, True, {"n": 1, "default": 0}, True, id="same_window"
        ),
        pytest.param(
            ["a", "a"],
            "b",
            True,
            True,
            {"n": 1, "default": 0},
            True,
            id="equal_after_deduplication",
        ),
        pytest.param(
            ["c"],
            "b",
            True,
            True,
            {"n": 1, "default": 0},
            False,
            id="different_partition",
        ),
        pytest.param(
            ["a"],
            "c",
            True,
            True,
            {"n": 1, "default": 0},
            False,
            id="different_order_key",
        ),
        pytest.param(
            ["a"],
            "b",
            False,
            True,
            {"n": 1, "default": 0},
            False,
            id="different_order_direction",
        ),
        pytest.param(
            ["a"],
            "b",
            True,
            False,
            {"n": 1, "default": 0},
            False,
            id="different_nulls_placement",
        ),
        pytest.param(
            ["a"],
            "b",
            True,
            True,
            {"n": 2, "default": 0},
            False,
            id="different_offset",
        ),
        pytest.param(
            ["a"],
            "b",
            True,
            True,
            {"default": 0, "n": 1},
            True,
            id="same_kwargs_different_insertion_order",
        ),
        pytest.param(
            ["a"],
            "b",
            True,
            True,
            {"n": 1, "default": 0.0},
            False,
            id="kwarg_values_equal_but_different_type",
        ),
    ],
)
def test_window_call_expressions_equal(
    partition_names: list[str],
    order_name: str,
    ascending: bool,
    nulls_first: bool,
    kwargs: dict[str, object],
    expected: bool,
) -> None:
    """
    Tests equality and hashing of window expressions. `window1` is always
    `PREV(value, partition=[a], order_by=b.ASC(True), n=1, default=0)`.
    `window2` is a PREV built from the parameters: partition keys, sort key,
    sort direction, null placement and keyword arguments. The test checks
    that `equals`, `==` and `is_same_key` all return `expected`, and that
    equal windows have the same hash.
    """
    window1 = WindowCallExpression(
        PREV,
        NumericType(),
        [ColumnReference("value", NumericType())],
        [ColumnReference("a", NumericType())],
        [ExpressionSortInfo(ColumnReference("b", NumericType()), True, True)],
        {"n": 1, "default": 0},
    )
    window2 = WindowCallExpression(
        PREV,
        NumericType(),
        [ColumnReference("value", NumericType())],
        [ColumnReference(name, NumericType()) for name in partition_names],
        [
            ExpressionSortInfo(
                ColumnReference(order_name, NumericType()), ascending, nulls_first
            )
        ],
        kwargs,
    )

    assert window1.equals(window2) == expected, (
        f"Expected equals() to return {expected}"
    )
    assert (window1 == window2) == expected, f"Expected == to return {expected}"
    assert window1.is_same_key(window2) == expected, (
        f"Expected is_same_key() to return {expected}"
    )
    # The optimizer stores expressions as dictionary keys, so equal windows
    # must find each other's entries and unequal ones must not. Looking up
    # `window2` in a dictionary keyed by `window1` checks that `==` and the
    # hash agree.
    lookup: dict[RelationalExpression, str] = {window1: "found"}
    if expected:
        assert hash(window1) == hash(window2), "Equal windows must have equal hashes"
        assert lookup.get(window2) == "found", (
            "Equal windows must find the same dictionary entry"
        )
    else:
        assert window2 not in lookup, (
            "Unequal windows must not find each other's dictionary entry"
        )


@pytest.mark.parametrize(
    "kwargs, expected",
    [
        pytest.param(
            {"cumulative": False, "frame": (-1, 0)},
            True,
            id="same_frame_different_insertion_order",
        ),
        pytest.param(
            {"frame": (-1.0, 0), "cumulative": False},
            False,
            id="different_nested_literal_type",
        ),
    ],
)
def test_window_frame_equality(kwargs: dict[str, object], expected: bool) -> None:
    """
    Tests that nested frame values retain their types in the equality
    contract and that keyword insertion order does not affect hashing.
    """
    window1 = WindowCallExpression(
        RELSUM,
        NumericType(),
        [ColumnReference("value", NumericType())],
        [ColumnReference("a", NumericType())],
        [ExpressionSortInfo(ColumnReference("b", NumericType()), True, True)],
        {"frame": (-1, 0), "cumulative": False},
    )
    window2 = WindowCallExpression(
        RELSUM,
        NumericType(),
        [ColumnReference("value", NumericType())],
        [ColumnReference("a", NumericType())],
        [ExpressionSortInfo(ColumnReference("b", NumericType()), True, True)],
        kwargs,
    )

    assert (window1 == window2) == expected
    if expected:
        assert hash(window1) == hash(window2)
        assert {window1: "found"}[window2] == "found"


def test_deduplicate_orderings_preserves_numeric_arithmetic() -> None:
    """
    Tests that calculated ordering expressions with different
    numeric literal types are not incorrectly deduplicated.
    """
    typ = NumericType()
    x = ColumnReference("x", typ)

    real_expr = CallExpression(
        ADD,
        typ,
        [x, LiteralExpression(1.0, typ)],
    )

    integer_expr = CallExpression(
        ADD,
        typ,
        [x, LiteralExpression(1, typ)],
    )

    orderings = [
        ExpressionSortInfo(real_expr, True, True),
        ExpressionSortInfo(integer_expr, False, True),
    ]

    result = ExpressionSortInfo.deduplicate(orderings)

    assert len(result) == 2


def test_window_partition_preserves_numeric_arithmetic() -> None:
    """
    Tests that calculated partition expressions with different numeric
    literal types are not incorrectly deduplicated.
    """
    typ = NumericType()
    x = ColumnReference("x", typ)

    real_expr = CallExpression(
        ADD,
        typ,
        [x, LiteralExpression(1.0, typ)],
    )

    integer_expr = CallExpression(
        ADD,
        typ,
        [x, LiteralExpression(1, typ)],
    )

    window = WindowCallExpression(
        RANKING,
        typ,
        [],
        [real_expr, integer_expr],
        [ExpressionSortInfo(x, True, True)],
        {},
    )

    assert len(window.partition_inputs) == 2


def test_window_duplicate_keys_after_simplification() -> None:
    """
    Tests that simplification removes partition and sort keys that become the
    same expression (`a * 1` becomes `a`) without losing the predicates of
    the window function's arguments.
    """
    a: ColumnReference = ColumnReference("a", NumericType())
    amount: ColumnReference = ColumnReference("amount", NumericType())
    a_times_one: CallExpression = CallExpression(
        MUL, NumericType(), [a, LiteralExpression(1, NumericType())]
    )
    window: WindowCallExpression = WindowCallExpression(
        RELSUM,
        NumericType(),
        [amount],
        [a, a_times_one],
        [
            ExpressionSortInfo(a, True, True),
            ExpressionSortInfo(a_times_one, True, True),
        ],
        {},
    )
    shuttle: SimplificationShuttle = SimplificationShuttle(PyDoughSession())
    shuttle.input_predicates = {amount: PredicateSet(not_null=True, positive=True)}
    result: RelationalExpression = window.accept_shuttle(shuttle)
    assert isinstance(result, WindowCallExpression)
    assert result.partition_inputs == [a]
    assert result.order_inputs == [ExpressionSortInfo(a, True, True)]
    assert result.inputs == [amount]
    # The window must leave exactly one predicate set on the stack: its own,
    # built from the predicates of `amount`.
    assert len(shuttle.stack) == 1
    assert shuttle.stack[0].not_null
    assert shuttle.stack[0].positive
