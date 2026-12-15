"""
Unit tests for redundant aggregation removal when a grouping key is renamed.

#674: an aggregation may only be deleted when the columns its keys actually
reference are unique in the input. The output name of a key is not evidence of
uniqueness: ``Aggregate(keys={"customer_id": ColumnReference("country")})``
groups by ``country`` even though its output column is called ``customer_id``.
"""

from pydough.conversion.agg_removal import remove_redundant_aggs
from pydough.pydough_operators import ADD, SUM
from pydough.relational import (
    Aggregate,
    CallExpression,
    Project,
    RelationalRoot,
    Scan,
)
from pydough.types import NumericType
from tests.testing_utilities import make_relational_column_reference


def make_customer_scan() -> Scan:
    """A scan of a table whose only unique column is ``customer_id``."""
    return Scan(
        "customer",
        {
            "customer_id": make_relational_column_reference("customer_id"),
            "country": make_relational_column_reference("country"),
        },
        unique_sets={frozenset({"customer_id"})},
    )


def make_root(keys: dict, total_input: str) -> RelationalRoot:
    """Build ``SUM(total_input)`` grouped by the given keys."""
    agg = Aggregate(
        make_customer_scan(),
        keys,
        {
            "total": CallExpression(
                SUM,
                NumericType(),
                [make_relational_column_reference(total_input)],
            )
        },
    )
    return RelationalRoot(agg, [("total", make_relational_column_reference("total"))])


def test_key_renamed_to_a_unique_column_keeps_the_aggregation() -> None:
    """
    The key output name ``customer_id`` matches a unique input column, but the
    key groups by ``country``, which is not unique, so the aggregation must stay.
    """
    root = make_root(
        {"customer_id": make_relational_column_reference("country")}, "customer_id"
    )

    remove_redundant_aggs(root)

    assert isinstance(root.input, Aggregate), (
        "the aggregation grouped by a non-unique column was deleted because its "
        "key output name happens to match a unique input column"
    )
    assert root.input.keys == {
        "customer_id": make_relational_column_reference("country")
    }


def test_key_on_a_unique_column_is_still_removed() -> None:
    """A key that really is the unique column still deletes the aggregation."""
    root = make_root(
        {"customer_id": make_relational_column_reference("customer_id")},
        "country",
    )

    remove_redundant_aggs(root)

    assert isinstance(root.input, Project), (
        "the aggregation over a unique key should be replaced with a projection"
    )


def test_computed_key_over_a_unique_column_keeps_the_aggregation() -> None:
    """
    A key expression that computes a value from a unique column does not group
    by that column: distinct rows can still share the computed key, so the
    aggregation must stay.
    """
    customer_id = make_relational_column_reference("customer_id")
    computed_key = CallExpression(
        ADD,
        NumericType(),
        [customer_id, make_relational_column_reference("customer_id")],
    )
    root = make_root({"computed_id": computed_key}, "country")

    remove_redundant_aggs(root)

    assert isinstance(root.input, Aggregate), (
        "a computed key expression is not proof that its inputs are unique"
    )
