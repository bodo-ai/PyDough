"""
This file contains helper functions used on multiple parts of the
PyDough conversion step.
"""

from pydough.relational import (
    ExpressionSortInfo,
    Limit,
    RelationalNode,
    RelationalRoot,
)

__all__ = ["build_new_ref_name", "deduplicate_orderings"]


def build_new_ref_name(name: str, idx: int) -> str:
    '''
    Build a new reference name by appending an index suffix.

    For quoted identifiers, the suffix is added to the identifier content
    before the closing quote. Escaped quote characters inside the identifier
    are preserved.

    Args:
        `name`: Identifier that is being modified
        `idx`: Index being added to the identifier

    Returns:
        The new ref name with the index added

    Examples:
        name       -> name_1
        "column name" -> "column name_1"
        "column ""name""" -> "column ""name""_1"
        `column` -> `column_1`

    '''
    if len(name) >= 2:
        quote = name[0]

        if quote == name[-1] and quote in {'"', "`"}:
            return f"{name[:-1]}_{idx}{quote}"

    return f"{name}_{idx}"


def deduplicate_orderings(node: RelationalNode) -> None:
    """
    Removes repeated sort keys, in place, from the orderings of every root and
    limit node in the tree rooted at `node`.

    Args:
        `node`: The root of the relational tree to transform.
    """
    if isinstance(node, (RelationalRoot, Limit)):
        node._orderings = ExpressionSortInfo.deduplicate(node.orderings)
    for child in node.inputs:
        deduplicate_orderings(child)
