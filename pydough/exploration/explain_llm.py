"""
Implementation of ``pydough.explain_llm``, which returns a structured JSON-
serialisable dict describing a PyDough collection expression.

The output is designed for LLM consumption: deterministic shape, stable
``kind`` tags, and explicit scoping notes so a model can self-correct without
parsing prose.

Output schema (success)::

    {
        "error": false,
        "query_summary": "<deterministic plain-English sentence>",
        "steps": [
            {
                "order": 1,
                "type": "<step type>",
                "description": "<short stable phrase>",
                # type-specific fields …
                "debug": {
                    "available_terms": {
                        "expressions": ["name", ...],
                        "collections": ["orders", ...]
                    }
                },
                "notes": ["…"]
            },
            …
        ],
        "schema": {
            "source_collection": "<name or null>",
            "available_expressions": ["…"],
            "output_columns": ["…"],
            "column_types": {"name": "string", …},
            "ordering": [{"text": "name", "direction": "ASC", "nulls": "LAST"}],
            "limit": null
        }
    }

Output schema (error)::

    {
        "error": true,
        "message": "<qualification error text>",
        "steps": [],
        "schema": null
    }

When ``format="md"`` is passed the same information is returned as a markdown
string, structured into ``## Query Summary``, ``## Steps``, and ``## Schema``
sections — easier for an LLM judge to read than raw JSON.
"""

__all__ = ["explain_llm"]

import re as _re

import pydough
import pydough.pydough_operators as pydop
from pydough.configs import PyDoughSession
from pydough.errors import (
    PyDoughMetadataException,
    PyDoughQDAGException,
    PyDoughSessionException,
    PyDoughSQLException,
    PyDoughTypeException,
    PyDoughUnqualifiedException,
)
from pydough.metadata.properties import SubcollectionRelationshipMetadata
from pydough.qdag import (
    Calculate,
    ChildReferenceExpression,
    ExpressionFunctionCall,
    GlobalContext,
    OrderBy,
    PartitionBy,
    PartitionChild,
    PyDoughCollectionQDAG,
    PyDoughExpressionQDAG,
    Reference,
    Singular,
    SubCollection,
    TableCollection,
    TopK,
    Where,
)
from pydough.qdag.collections.child_operator_child_access import (
    ChildOperatorChildAccess,
)
from pydough.qdag.collections.cross import Cross
from pydough.qdag.collections.user_collection_qdag import (
    PyDoughUserGeneratedCollectionQDag,
)
from pydough.unqualified import UnqualifiedNode
from pydough.user_collections.dataframe_collection import DataframeGeneratedCollection
from pydough.user_collections.range_collection import RangeGeneratedCollection

from ._common import (
    _cond_texts,
    _resolve_collection_arg,
    describe_expression,
    extract_conditions,
    extract_terms,
    find_source_collection,
    generate_query_summary,
    generate_step_notes,
    qualify_safely,
)

_HINT_MAP: dict[str, str | None] = {
    "unrecognized_term": (
        "Use one of the suggested names above. "
        "Do not reuse the name that caused this error."
    ),
    "expression_not_collection": (
        "The result is an expression, not a collection. "
        "Wrap it in a collection operation (CALCULATE, WHERE) "
        "or use pydough.explain_term() instead."
    ),
    "syntax_error": "Fix the Python syntax error in the PyDough code before retrying.",
    "answer_variable": (
        "Set answer_variable= in from_string to match the variable "
        "name used to store the result in the code."
    ),
    "session": (
        "Ensure the session has a metadata graph loaded before calling explain_llm."
    ),
    "unsupported_operation": (
        "This PyDough operation is not yet supported. "
        "Rewrite the query using supported operations."
    ),
    "cross_without_lhs": (
        "CROSS requires a left-hand collection: "
        "use left_collection.CROSS(right), not CROSS(right) standalone."
    ),
    "collection_as_expression": (
        "A collection cannot be used as a CALCULATE term — only scalar "
        "expressions are allowed. Navigate to a scalar field (e.g. "
        "subcollection.SINGULAR().field) or split into separate queries."
    ),
    "plural_in_calculate": (
        "CALCULATE terms must be singular (scalar) values. "
        "The flagged expression returns multiple values per row. "
        "Use SINGULAR() if the relationship is truly 1-to-1, "
        "or restructure using PARTITION, COUNT, or separate queries."
    ),
    "bad_window_per": (
        "The 'per=' argument to a window function (e.g. RANKING) is invalid. "
        "'per=' must name an ancestor collection in the current context. "
        "Check spelling and that the named collection is an ancestor, not a peer or child."
    ),
    "downstream_conflict": (
        "A term name is ambiguous — it exists in both the current collection "
        "and an ancestor. Rename one of the conflicting terms or qualify the "
        "reference to remove the ambiguity."
    ),
    "invalid_operator_args": (
        "Wrong argument types for this operator. "
        "Check the expected input types and ensure the arguments match."
    ),
    "metadata_error": (
        "A metadata error occurred. Check that the graph JSON is valid and "
        "all referenced collections and relationships exist."
    ),
    "not_callable": (
        "The PyDough object is not callable as a function. "
        "It may be a field or collection name — access it as an attribute, "
        "not a function call."
    ),
    "sql_error": "The query produced invalid SQL. Check the query structure.",
    "type_error": "Check that the argument types match what the function expects.",
    "generic": None,
}
"""
Maps each `error_type` tag to a plain-English hint string that can be passed 
to the LLM to help it understand the error and provide actionable guidance 
to fix it.Keys match the `error_type` values returned by `_classify_error`.
A `None` value means no specific hint is available for that category; 
the LLM receives only the raw message.
"""


def _classify_error(
    e: BaseException,
) -> tuple[str, dict, str | None]:
    """
    Returns ``(error_type, details, hint)`` for a PyDough exception.

    ``error_type`` is a stable machine-readable tag.  ``details`` carries
    structured fields extracted from the message (e.g. the wrong term name
    and the list of suggestions).  ``hint`` is the actionable guidance string
    for the LLM — ``None`` when no specific hint is available.

    Args:
        `e`: the exception to classify.

    Returns:
        A 3-tuple ``(error_type, details, hint)`` where ``error_type`` is a
        stable string tag, ``details`` is a dict of structured fields, and
        ``hint`` is an actionable guidance string or ``None``.
    """
    msg: str = str(e)

    # NOTE: The checks below match against substrings of exception messages.
    # This is intentionally pragmatic — the PyDough error classes do not yet
    # expose structured attributes for each error condition, so substring
    # matching is the only stable signal available without changing those
    # classes.  If the error messages change in future, update the patterns
    # here and add a test that exercises each branch of _classify_error.

    # ── Not callable — must precede the "Did you mean" check because the
    #    undefined_function_call error appends "Did you mean to access an
    #    attribute or method?" which would otherwise be misclassified.
    if isinstance(e, PyDoughUnqualifiedException) and "not callable" in msg.lower():
        return "not_callable", {}, _HINT_MAP["not_callable"]

    # ── Unrecognized term with suggestions ──────────────────────────────────
    if "Did you mean" in msg:
        details: dict = {}
        # Extract the wrong term: "Unrecognized term of ...: 'TERM'."
        term_match: _re.Match[str] | None = _re.search(r":\s*'([^']+)'", msg)
        if term_match:
            details["term"] = term_match.group(1)
        # Extract suggestions: "Did you mean: a, b, c?"
        sugg_match: _re.Match[str] | None = _re.search(
            r"Did you mean:\s*([^?]+)\?", msg
        )
        if sugg_match:
            details["suggestions"] = [s.strip() for s in sugg_match.group(1).split(",")]
        return "unrecognized_term", details, _HINT_MAP["unrecognized_term"]

    # ── Expression received where collection expected ───────────────────────
    if "Expected a collection, but received an expression" in msg:
        return "expression_not_collection", {}, _HINT_MAP["expression_not_collection"]

    # ── Collection used where expression expected (e.g. as a CALCULATE term) ─
    if "Expected an expression, but received a collection" in msg:
        return "collection_as_expression", {}, _HINT_MAP["collection_as_expression"]

    # ── Plural (multi-valued) expression in CALCULATE ────────────────────────
    if "to be singular" in msg and "plural" in msg:
        return "plural_in_calculate", {}, _HINT_MAP["plural_in_calculate"]

    # ── Python syntax error ─────────────────────────────────────────────────
    if isinstance(e, SyntaxError) or "Syntax error" in msg:
        details = {}
        if isinstance(e, SyntaxError):
            details = {"line": e.lineno, "offset": e.offset}
        return "syntax_error", details, _HINT_MAP["syntax_error"]

    # ── answer_variable not found ───────────────────────────────────────────
    if isinstance(e, PyDoughUnqualifiedException):
        if "answer" in msg.lower() or "variable" in msg.lower():
            return "answer_variable", {}, _HINT_MAP["answer_variable"]
        if "per" in msg.lower() and "parsing" in msg.lower():
            return "bad_window_per", {}, _HINT_MAP["bad_window_per"]
        return "generic", {}, None

    # ── Session / metadata not configured ───────────────────────────────────
    if isinstance(e, PyDoughSessionException):
        return "session", {}, _HINT_MAP["session"]

    # ── Type mismatch ────────────────────────────────────────────────────────
    if isinstance(e, PyDoughTypeException):
        return "type_error", {}, _HINT_MAP["type_error"]

    # ── Unsupported operation (hybrid/relational layer) ──────────────────────
    if isinstance(e, NotImplementedError):
        return "unsupported_operation", {}, _HINT_MAP["unsupported_operation"]

    # ── SQL generation / execution errors ────────────────────────────────────
    if isinstance(e, PyDoughSQLException):
        if "CROSS" in msg:
            return "cross_without_lhs", {}, _HINT_MAP["cross_without_lhs"]
        return "sql_error", {}, _HINT_MAP["sql_error"]

    # ── QDAGException — specific patterns before generic fallthrough ────────
    if isinstance(e, PyDoughQDAGException):
        if "Unclear whether" in msg and "refers to a term" in msg:
            return "downstream_conflict", {}, _HINT_MAP["downstream_conflict"]
        if (
            "Invalid operator invocation" in msg
            or "Unable to infer the return type" in msg
        ):
            return "invalid_operator_args", {}, _HINT_MAP["invalid_operator_args"]
        return "qdag_error", {}, None

    # ── Metadata errors ──────────────────────────────────────────────────────
    if isinstance(e, PyDoughMetadataException):
        return "metadata_error", {}, _HINT_MAP["metadata_error"]

    return "generic", {}, None


def _error_payload(
    e: BaseException | str,
) -> dict:
    """
    Builds a structured error payload from an exception or a raw message string.

    The payload always has a stable shape so the markdown renderer and any
    programmatic consumer can handle every error the same way.

    Args:
        `e`: the exception to convert, or a plain string message when the
          error is detected before an exception is raised (e.g. expression
          received where a collection was expected).

    Returns:
        A dict with keys ``"error"``, ``"error_type"``, ``"message"``,
        ``"details"``, ``"hint"``, ``"steps"``, and ``"schema"``.
    """
    if isinstance(e, str):
        message = e
        details: dict[str, object]
        error_type, details, hint = "generic", {}, None
    else:
        message = str(e)
        error_type, details, hint = _classify_error(e)

    return {
        "error": True,
        "error_type": error_type,
        "message": message,
        "details": details,
        "hint": hint,
        "steps": [],
        "schema": None,
    }


# ---------------------------------------------------------------------------
# Step builders — one per QDAG node type
# ---------------------------------------------------------------------------


def _build_global_context_step(node: GlobalContext, order: int) -> dict:
    """
    The root step every expression starts with.

    GlobalContext represents the top-level graph — one implicit row, access to
    all top-level collections.  There are no calc_terms here; available
    expressions come from inherited terms (if this is a CROSS intermediate
    GlobalContext they'll be populated, but for the true root it's empty).

    Args:
        `node`: the ``GlobalContext`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="GlobalContext"``.
    """
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "GlobalContext",
        "description": "Entry point: the graph-level context.",
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_table_collection_step(node: TableCollection, order: int) -> dict:
    """
    Accesses a named collection (table) from the graph.

    Args:
        `node`: the ``TableCollection`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="TableCollection"``.
    """
    expr_names, coll_names = extract_terms(node)
    debug: dict = {
        "available_terms": {"expressions": expr_names, "collections": coll_names}
    }

    collection_name: str = node.collection.name
    return {
        "order": order,
        "type": "TableCollection",
        "description": f"Accesses the '{collection_name}' collection.",
        "collection": collection_name,
        "debug": debug,
    }


def _build_cross_step(node: Cross, order: int) -> dict:
    """
    Describe the full collection expressions on both sides of the join.

    Args:
        `node`: the ``Cross`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="Cross"``.
    """

    def input_text(collection: PyDoughCollectionQDAG) -> str:
        if isinstance(collection, GlobalContext):
            return (
                input_text(collection.ancestor_context)
                if collection.ancestor_context is not None
                else ""
            )
        if isinstance(collection, PyDoughUserGeneratedCollectionQDag):
            return collection.name
        if isinstance(collection, PartitionChild):
            return (
                f"{input_text(collection.ancestor_context)}"
                f".{collection.partition_child_name}"
            )
        if isinstance(collection, ChildOperatorChildAccess):
            return input_text(collection.child_access)
        if isinstance(collection, Cross):
            return (
                f"{input_text(collection.ancestor_context)}"
                f".CROSS({input_text(collection.child)})"
            )
        if isinstance(collection, PartitionBy):
            keys: list[str] = [key.expr.term_name for key in collection.keys]
            by: str = keys[0] if len(keys) == 1 else f"({', '.join(keys)})"
            return (
                f"{input_text(collection.child)}"
                f".PARTITION(name={collection.name!r}, by={by})"
            )

        predecessor: PyDoughCollectionQDAG | None = collection.preceding_context
        if predecessor is None:
            predecessor = collection.ancestor_context
        prefix: str = input_text(predecessor) if predecessor is not None else ""
        return (
            f"{prefix}.{collection.standalone_string}"
            if prefix
            else collection.standalone_string
        )

    left: str = input_text(node.ancestor_context)
    right: str = input_text(node.child)
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "Cross",
        "description": "CROSS joins the current context with the right-hand collection.",
        "left": left,
        "right": right,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_sub_collection_step(node: SubCollection, order: int) -> dict:
    """
    Traverses a subcollection relationship (implicit JOIN in SQL).

    The property name (e.g. ``"orders"``) and the collections it connects are
    recorded.  The caller can use these to understand relationship navigation.

    Args:
        `node`: the ``SubCollection`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="SubCollection"``, including ``property``,
        ``from_collection``, and ``to_collection``.
    """
    prop: SubcollectionRelationshipMetadata = node.subcollection_property
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "SubCollection",
        "description": (
            f"Traverses the '{prop.name}' relationship from "
            f"'{prop.collection.name}' to '{prop.child_collection.name}'."
        ),
        "property": prop.name,
        "from_collection": prop.collection.name,
        "to_collection": prop.child_collection.name,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_where_step(node: Where, order: int) -> dict:
    """
    Filters rows to those satisfying one or more conditions.

    Multi-condition ANDs are split via ``extract_conditions`` so each
    predicate appears as a separate element in ``conditions``.  Each condition
    is described as a structured dict via ``describe_expression`` rather than a
    plain string, so the judge can inspect operator, left, and right operands
    without parsing.  ``condition_summary`` is kept as a plain string for quick
    human reading.

    Args:
        `node`: the ``Where`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="Where"``, including ``conditions`` (list of
        structured dicts) and ``condition_summary`` (plain string).
    """
    raw_conditions: list[PyDoughExpressionQDAG] = extract_conditions(node.condition)
    conditions: list[dict] = [describe_expression(c) for c in raw_conditions]
    summary: str = (
        raw_conditions[0].to_string()
        if len(raw_conditions) == 1
        else " & ".join(c.to_string() for c in raw_conditions)
    )
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "Where",
        "description": "Filters rows to those matching the given conditions.",
        "conditions": conditions,
        "condition_summary": summary,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_calculate_step(node: Calculate, order: int) -> dict:
    """
    Adds computed expressions to the collection.

    ``term_details`` maps each new term name to its ``describe_expression``
    dict.  Terms are sorted by their declared position so the order is stable
    and matches the user's CALCULATE(...) call.

    Args:
        `node`: the ``Calculate`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="Calculate"``, including ``terms`` (ordered
        list of names) and ``term_details`` (name → expression dict).
    """
    sorted_terms: list[str] = sorted(
        node.calc_terms,
        key=lambda name: node.get_expression_position(name),
    )
    term_details: dict[str, dict] = {
        name: describe_expression(node.get_expr(name), parent=node)
        for name in sorted_terms
    }
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "Calculate",
        "description": "Adds computed expressions to the collection.",
        "terms": sorted_terms,
        "term_details": term_details,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _collation_entry(col) -> dict:
    """
    Converts a single collation key into a structured dict.

    Args:
        `col`: a collation key object with ``expr``, ``asc``, and ``na_last``
          attributes (as produced by the ``OrderBy``/``TopK`` QDAG nodes).

    Returns:
        A dict with ``"text"``, ``"direction"`` (``"ASC"``/``"DESC"``), and
        ``"nulls"`` (``"FIRST"``/``"LAST"``).
    """
    return {
        "text": col.expr.to_string(),
        "direction": "ASC" if col.asc else "DESC",
        "nulls": "LAST" if col.na_last else "FIRST",
    }


def _build_order_by_step(node: OrderBy, order: int) -> dict:
    """
    Sorts the collection by one or more collation keys.

    Each key records direction (``"ASC"``/``"DESC"``) and null placement
    (``"FIRST"``/``"LAST"``).  TopK is a subclass of OrderBy so the same
    builder handles both; ``limit`` is included only for TopK.

    Args:
        `node`: the ``OrderBy`` (or ``TopK``) QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="TopK"`` or ``type="OrderBy"``, including
        ``collation`` and (for ``TopK``) ``limit``.
    """
    collation: list[dict] = [_collation_entry(col) for col in node.collation]
    expr_names, coll_names = extract_terms(node)
    step: dict = {
        "order": order,
        "type": "TopK" if isinstance(node, TopK) else "OrderBy",
        "description": (
            f"Sorts the collection and keeps the top {node.records_to_keep} records."
            if isinstance(node, TopK)
            else "Sorts the collection."
        ),
        "collation": collation,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }
    if isinstance(node, TopK):
        step["limit"] = node.records_to_keep
    return step


def _build_partition_by_step(node: PartitionBy, order: int) -> dict:
    """
    Partitions the collection on one or more key expressions.

    ``keys`` are the partitioning field names; ``child_name`` is the name of
    the subcollection holding the per-partition rows (accessible inside
    aggregations).

    Args:
        `node`: the ``PartitionBy`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="PartitionBy"``, including ``keys``,
        ``child_name``, and ``child_available_terms``.
    """
    keys: list[str] = [
        k.expr.term_name
        if isinstance(k.expr, (Reference, ChildReferenceExpression))
        else k.expr.to_string()
        for k in node.keys
    ]
    child_expr_names, child_coll_names = extract_terms(node.child)
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "PartitionBy",
        "description": f"Partitions the collection by {keys}.",
        "keys": keys,
        "name": node.name,
        "child_name": node.child.name,
        "child_available_terms": {
            "expressions": child_expr_names,
            "collections": child_coll_names,
        },
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_partition_child_step(node: PartitionChild, order: int) -> dict:
    """
    Accesses the unpartitioned child data inside a PARTITION context.

    Args:
        `node`: the ``PartitionChild`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="PartitionChild"`` and ``child_name``.
    """
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "PartitionChild",
        "description": (
            f"Accesses the unpartitioned child data "
            f"(child name: '{node.partition_child_name}')."
        ),
        "child_name": node.partition_child_name,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_singular_step(node: Singular, order: int) -> dict:
    """
    Asserts that the preceding collection is 1-to-1 with its parent context.

    Args:
        `node`: the ``Singular`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="Singular"`` and ``preceding`` (the
        ``to_string()`` of the node being asserted singular).
    """
    expr_names, coll_names = extract_terms(node)
    return {
        "order": order,
        "type": "Singular",
        "description": (
            "Asserts this collection is singular (1-to-1) with respect to "
            "the parent context."
        ),
        "preceding": node.preceding_context.to_string(),
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


def _build_user_generated_step(
    node: PyDoughUserGeneratedCollectionQDag, order: int
) -> dict:
    """
    Accesses a user-generated collection (range, DataFrame, or view).

    Emits kind-specific fields so callers can distinguish the data source:

    - ``RangeGeneratedCollection``: ``kind="range"``, ``column``, ``start``,
      ``end``, ``step``.
    - ``DataframeGeneratedCollection``: ``kind="dataframe"``, ``row_count``,
      ``columns``.
    - Other (e.g. ``ViewGeneratedCollection``): no extra fields.

    Args:
        `node`: the ``PyDoughUserGeneratedCollectionQDag`` QDAG node.
        `order`: 1-based position of this step in the execution chain.

    Returns:
        A step dict with ``type="UserGeneratedCollection"`` and ``name``.
    """
    expr_names, coll_names = extract_terms(node)
    collection = node.collection
    extra: dict = {}

    if isinstance(collection, RangeGeneratedCollection):
        description = (
            f"Accesses user-generated range collection '{node.name}' "
            f"(range({collection.start}, {collection.end}), "
            f"column '{collection.column_name}')."
        )
        extra = {
            "kind": "range",
            "column": collection.column_name,
            "start": collection.start,
            "end": collection.end,
            "step": collection.step,
        }
    elif isinstance(collection, DataframeGeneratedCollection):
        col_names = [c for c, _ in collection.column_names_and_types]
        description = (
            f"Accesses user-generated DataFrame collection '{node.name}' "
            f"({len(collection)} row(s), columns: {', '.join(col_names)})."
        )
        extra = {
            "kind": "dataframe",
            "row_count": len(collection),
            "columns": col_names,
        }
    else:
        description = f"Accesses user-generated collection '{node.name}'."

    return {
        "order": order,
        "type": "UserGeneratedCollection",
        "description": description,
        "name": node.name,
        **extra,
        "debug": {
            "available_terms": {
                "expressions": expr_names,
                "collections": coll_names,
            }
        },
    }


# ---------------------------------------------------------------------------
# Step-walking loop
# ---------------------------------------------------------------------------


def _collect_steps(root: PyDoughCollectionQDAG) -> list[dict]:
    """
    Walks the qualified QDAG chain backward via ``preceding_context``, builds
    a step dict for each node, then reverses the list so step 1 is the
    earliest operation (GlobalContext or TableCollection).

    **Ordering for complex queries** — the QDAG has two kinds of links:

    * ``preceding_context``: the immediately-preceding operation on the same
      collection level (e.g. ``Calculate → Where → TableCollection``).
    * ``ancestor_context``: the parent-level node when a ``SubCollection`` or
      ``PartitionBy`` crosses into an outer collection chain.

    Walk 1 follows ``preceding_context`` from ``root`` to collect the main
    chain.  Walk 2 then descends into each ``ancestor_context`` and also
    follows its ``preceding_context`` chain, so nodes like ``WHERE`` clauses
    on the parent collection appear before the ``SubCollection`` hop in the
    final step list.

    For ``PartitionBy``, ``ancestor_context`` jumps to ``GlobalContext``
    directly, so Walk 2 uses ``child.ancestor_context`` to reach the real
    pre-partition chain instead.

    Multi-layer partitioning (``PARTITION`` inside ``PARTITION``) is handled
    recursively because each ``PartitionBy`` node's ``ancestor_context`` chain
    is walked in turn.  The depth of nesting is bounded by the query structure.

    ``context_introducing_terms`` tracks expression names introduced by the
    most recent CROSS or PartitionBy step.  These are reset each time such a
    step is encountered and passed to ``generate_step_notes`` for the
    aggregation scope check.

    Args:
        `root`: the qualified root QDAG collection node (deepest in the chain).

    Returns:
        An ordered list of step dicts in execution order.
    """
    # Collect nodes from deepest → shallowest
    nodes: list[PyDoughCollectionQDAG] = []
    current: PyDoughCollectionQDAG | None = root
    while current is not None:
        nodes.append(current)
        current = getattr(current, "preceding_context", None)

    # Walk ancestor_context from the top of the preceding_context chain to
    # collect nodes that are not reachable via preceding_context alone.
    # The classic case: SubCollection.preceding_context = None (ChildAccess),
    # but its ancestor_context points to the Where/TableCollection that filters
    # the parent collection before the subcollection hop.  We walk the full
    # preceding_context chain of each ancestor so we don't miss nodes like a
    # TableCollection that sits beneath a Where in the parent chain.
    #
    # Special case — PartitionBy: its ancestor_context jumps directly to
    # GlobalContext, bypassing the collection being partitioned.  The real
    # pre-partition chain (e.g. customers.WHERE(...).orders) is accessible via
    # child.ancestor_context instead.
    top: PyDoughCollectionQDAG = nodes[-1]
    seen_ids: set[int] = {id(n) for n in nodes}
    if isinstance(top, PartitionBy) and hasattr(top, "child"):
        child = top.child
        child_anc = getattr(child, "ancestor_context", None)
        if child_anc is not None and not isinstance(child_anc, GlobalContext):
            # Subcollection case: child.ancestor_context points to the
            # filtered parent chain (e.g. customers.WHERE(...).orders).
            # Add child itself first — it is the immediately-partitioned
            # subcollection and would otherwise be skipped entirely.
            if id(child) not in seen_ids:
                nodes.append(child)
                seen_ids.add(id(child))
            ancestor: PyDoughCollectionQDAG | None = child_anc
        elif not isinstance(child, GlobalContext):
            # Direct top-level case: child IS the filtered collection node
            # (e.g. Where(nations, key > 5)) whose preceding_context chain
            # leads to the TableCollection.  Use child as the walk start.
            ancestor = child
        else:
            ancestor = getattr(top, "ancestor_context", None)
    else:
        ancestor = getattr(top, "ancestor_context", None)
    while ancestor is not None:
        # A GlobalContext produced by CROSS qualification carries its own
        # ancestor_context (the left-hand chain) — it is plumbing, not a
        # real step, so skip straight past it to the left-hand chain rather
        # than emitting a spurious duplicate "entry point" step for it.
        if (
            isinstance(ancestor, GlobalContext)
            and ancestor.ancestor_context is not None
        ):
            seen_ids.add(id(ancestor))
            ancestor = ancestor.ancestor_context
            continue
        if id(ancestor) not in seen_ids:
            # Walk the preceding_context chain of this ancestor node so we
            # capture e.g. the TableCollection beneath a Where.
            # ChildOperatorChildAccess is a transparent wrapper — unwrap it
            # via .child_access so we reach the real collection node.
            anc_chain: list[PyDoughCollectionQDAG] = []
            cur_a: PyDoughCollectionQDAG | None = ancestor
            while cur_a is not None and id(cur_a) not in seen_ids:
                if isinstance(cur_a, ChildOperatorChildAccess):
                    cur_a = cur_a.child_access
                    continue
                anc_chain.append(cur_a)
                seen_ids.add(id(cur_a))
                if isinstance(cur_a, GlobalContext):
                    break
                cur_a = getattr(cur_a, "preceding_context", None)
            nodes.extend(anc_chain)
        # Only the true root GlobalContext (ancestor_context is None) ends
        # the walk; a CROSS-marker GlobalContext is handled above.
        if isinstance(ancestor, GlobalContext):
            break
        ancestor = getattr(ancestor, "ancestor_context", None)

    nodes.reverse()  # now shallowest → deepest (execution order)

    steps: list[dict] = []
    context_introducing_terms: list[str] = []

    for order, node in enumerate(nodes, start=1):
        # Build the type-specific step dict
        match node:
            case GlobalContext():
                step = _build_global_context_step(node, order)
            case TableCollection():
                step = _build_table_collection_step(node, order)
            case SubCollection():
                step = _build_sub_collection_step(node, order)
            case Where():
                step = _build_where_step(node, order)
            case Calculate():
                step = _build_calculate_step(node, order)
            case Cross():
                step = _build_cross_step(node, order)
            case PartitionBy():
                step = _build_partition_by_step(node, order)
            case PartitionChild():
                step = _build_partition_child_step(node, order)
            case Singular():
                step = _build_singular_step(node, order)
            case PyDoughUserGeneratedCollectionQDag():
                step = _build_user_generated_step(node, order)
            case OrderBy():
                # TopK is a subclass of OrderBy — handled by same builder
                step = _build_order_by_step(node, order)
            case _:
                # Defensive fallback for any unrecognised node types
                expr_names, coll_names = extract_terms(node)
                step = {
                    "order": order,
                    "type": node.__class__.__name__,
                    "description": "Unrecognised step type.",
                    "debug": {
                        "available_terms": {
                            "expressions": expr_names,
                            "collections": coll_names,
                        }
                    },
                }

        step["notes"] = generate_step_notes(node, step, context_introducing_terms)

        # Reset context_introducing_terms except on steps that are
        # transparent to cross-product scoping.  Where is transparent —
        # a filter between a CROSS and CALCULATE doesn't change which
        # collections the cross-product introduced, so the scoping warning
        # should still fire for the subsequent Calculate.
        if step["type"] not in ("Cross", "PartitionBy", "Where"):
            context_introducing_terms = []

        steps.append(step)

    return steps


# ---------------------------------------------------------------------------
# Schema builder
# ---------------------------------------------------------------------------


def _build_schema(root: PyDoughCollectionQDAG) -> dict:
    """
    Builds the ``schema`` portion of the ``explain_llm`` output from the
    qualified root node.

    ``column_types`` uses ``pydough_type.json_string`` when the expression
    exposes a type; falls back to ``"unknown"`` when the type cannot be
    determined statically (e.g. for references that require context to
    resolve).

    ``ordering`` and ``limit`` are derived by walking the QDAG chain for the
    nearest ``OrderBy`` / ``TopK`` node.  ``available_collections`` is omitted
    — which relationships are reachable at the final step is not relevant to
    correctness judgment.

    Args:
        `root`: the qualified root QDAG collection node.

    Returns:
        The schema dict.
    """
    expr_names, _ = extract_terms(root)
    # Walk up to the nearest Calculate for output columns — TopK/OrderBy sit
    # above a Calculate and shouldn't hide its terms.
    calc_for_cols: PyDoughCollectionQDAG | None = root
    while calc_for_cols is not None and not isinstance(calc_for_cols, Calculate):
        calc_for_cols = getattr(calc_for_cols, "preceding_context", None)
    output_columns: list[str] = (
        sorted(
            calc_for_cols.calc_terms,
            key=lambda name: calc_for_cols.get_expression_position(name),
        )
        if calc_for_cols is not None
        else []
    )
    column_types: dict[str, str] = {}
    if calc_for_cols is not None:
        for name in output_columns:
            try:
                expr = calc_for_cols.get_expr(name)
                column_types[name] = expr.pydough_type.json_string
            except Exception:
                column_types[name] = "unknown"

    # Walk the QDAG chain once to find ordering / limit.
    ordering: list[dict] = []
    limit: int | None = None
    current: PyDoughCollectionQDAG | None = root
    while current is not None:
        if isinstance(current, TopK):
            ordering = [_collation_entry(col) for col in current.collation]
            limit = current.records_to_keep
            break
        if isinstance(current, OrderBy):
            ordering = [_collation_entry(col) for col in current.collation]
            break
        current = getattr(current, "preceding_context", None)

    # find_source_collection returns None for global-level CALCULATEs; fall
    # back to inspecting aggregation args across the QDAG chain so the schema
    # still names the collection(s) being accessed.
    source: str | None = find_source_collection(root)
    if source is None:
        cur: PyDoughCollectionQDAG | None = root
        while cur is not None and source is None:
            if isinstance(cur, Calculate):
                for tname in cur.calc_terms:
                    try:
                        expr = cur.get_expr(tname)
                    except Exception:
                        continue
                    if not isinstance(expr, ExpressionFunctionCall):
                        continue
                    if expr.operator not in (pydop.COUNT, pydop.NDISTINCT):
                        continue
                    if not expr.args or not isinstance(
                        expr.args[0], PyDoughCollectionQDAG
                    ):
                        continue
                    resolved = _resolve_collection_arg(expr.args[0], cur)
                    candidate = find_source_collection(resolved)
                    if candidate and candidate != "unknown":
                        source = candidate
                        break
            cur = getattr(cur, "preceding_context", None)

    return {
        "source_collection": source,
        "available_expressions": expr_names,
        "output_columns": output_columns,
        "column_types": column_types,
        "ordering": ordering,
        "limit": limit,
    }


# ---------------------------------------------------------------------------
# Markdown renderer
# ---------------------------------------------------------------------------


def _expr_display(detail: dict) -> str:
    """Returns a short display string for a ``describe_expression`` dict.

    ``Reference`` dicts have no ``text`` field (removed in Phase 2), so we
    fall back to ``term_name``.  All other kinds carry a ``text`` field.

    Args:
        `detail`: a ``describe_expression`` dict (must have at least ``"kind"``).

    Returns:
        A short human-readable string for the expression.
    """
    if detail.get("kind") == "Reference":
        return detail.get("term_name", "?")
    return detail.get("text", detail.get("kind", "?"))


def _render_step_body(step: dict) -> list[str]:
    """
    Returns the type-specific body lines for a single step dict.

    Args:
        `step`: a step dict produced by one of the ``_build_*_step`` functions.

    Returns:
        A list of markdown bullet-list lines (may be empty for steps with no
        type-specific fields to display).
    """
    lines: list[str] = []
    stype: str = step["type"]

    if stype == "TableCollection":
        lines.append(f"- Collection: `{step['collection']}`")

    elif stype == "Cross":
        lines.append(f"- Left: `{step['left']}`")
        lines.append(f"- Right: `{step['right']}`")

    elif stype == "SubCollection":
        lines.append(
            f"- `{step['from_collection']}` → `{step['to_collection']}`"
            f" via `{step['property']}`"
        )

    elif stype == "Where":
        conditions = step.get("conditions", [])
        if len(conditions) == 1:
            cond = conditions[0]
            ctext = _expr_display(cond) if isinstance(cond, dict) else str(cond)
            lines.append(f"- Condition: `{ctext}`")
        elif conditions:
            lines.append("- Conditions:")
            for cond in conditions:
                ctext = _expr_display(cond) if isinstance(cond, dict) else str(cond)
                lines.append(f"  - `{ctext}`")

    elif stype == "Calculate":
        terms = step.get("terms", [])
        term_details = step.get("term_details", {})
        if terms:
            lines.append("- Terms:")
            for name in terms:
                detail = term_details.get(name, {})
                kind = detail.get("kind", "Unknown")
                if kind == "Reference":
                    ref = detail.get("term_name", name)
                    suffix = f"reference to `{ref}`" if ref != name else "reference"
                    lines.append(f"  - `{name}` → {suffix}")
                elif kind == "Aggregation":
                    fn = detail.get("function", "AGG")
                    args = detail.get("args", [])
                    arg_name = args[0]["name"] if args else "?"
                    implicit = args[0].get("implicit_scope_note") if args else None
                    filters = args[0].get("filters", []) if args else []
                    scope = (
                        " _(implicitly scoped via relationship)_" if implicit else ""
                    )
                    filter_str = " where " + " AND ".join(filters) if filters else ""
                    lines.append(
                        f"  - `{name}` → {fn}(`{arg_name}`){filter_str}{scope}"
                    )
                else:
                    lines.append(f"  - `{name}` → {detail.get('text', kind)}")

    elif stype in ("OrderBy", "TopK"):
        if stype == "TopK":
            lines.append(f"- Limit: {step['limit']}")
        collation = step.get("collation", [])
        if collation:
            col_str = ", ".join(
                f"`{c['text']}` {c['direction']} NULLS {c['nulls']}" for c in collation
            )
            lines.append(f"- Order by: {col_str}")

    elif stype == "PartitionBy":
        keys = step.get("keys", [])
        lines.append("- Keys: " + ", ".join(f"`{k}`" for k in keys))
        lines.append(f"- Partition name: `{step['name']}`")
        lines.append(f"- Child name: `{step['child_name']}`")

    elif stype == "PartitionChild":
        lines.append(f"- Child name: `{step['child_name']}`")

    elif stype == "Singular":
        lines.append(f"- Preceding: `{step.get('preceding', '')}`")

    elif stype == "UserGeneratedCollection":
        lines.append(f"- Name: `{step['name']}`")
        kind = step.get("kind")
        if kind == "range":
            col = step.get("column", "?")
            start = step.get("start", "?")
            end = step.get("end", "?")
            step_val = step.get("step", 1)
            step_str = f", step={step_val}" if step_val != 1 else ""
            lines.append(
                f"- Range: `range({start}, {end}{step_str})` in column `{col}`"
            )
        elif kind == "dataframe":
            row_count = step.get("row_count", "?")
            cols = step.get("columns", [])
            lines.append(f"- Rows: {row_count}")
            if cols:
                lines.append("- Columns: " + ", ".join(f"`{c}`" for c in cols))

    return lines


def _render_md(result: dict) -> str:
    """
    Renders an ``explain_llm`` result dict as a markdown string.

    Produces three top-level sections: **Query Summary**, **Steps**, and
    **Schema**.  Each step is a ``###`` sub-heading with its type-specific
    fields rendered as a bullet list and any notes as block-quotes.

    Error payloads become a single ``## Error`` section.

    Args:
        `result`: a dict produced by the JSON path of ``explain_llm``.

    Returns:
        A markdown string.
    """
    lines: list[str] = []

    if result["error"]:
        lines.append("## Error")
        lines.append("")
        lines.append(result["message"])
        # Structured hint — rendered from the classified field, not string-matched
        hint = result.get("hint")
        if hint:
            lines.append("")
            lines.append(f"> **Constraint for next attempt:** {hint}")

        return "\n".join(lines)

    # ------------------------------------------------------------------ #
    # Key Facts — quick-reference block at the top so the LLM sees the  #
    # most checkable facts before reading any steps.                      #
    # ------------------------------------------------------------------ #
    schema: dict = result["schema"]
    steps: list[dict] = result["steps"]

    src = schema.get("source_collection")
    limit = schema.get("limit")

    # Split filters into two categories:
    # - Data filters: WHERE conditions before the first Calculate
    #   — these filter the raw data and correspond directly to evidence predicates
    # - Post-compute filters: WHERE conditions after a Calculate
    #   — these filter on computed values (e.g. RANKING, aggregation thresholds)
    #   Merging them hides the real data filter from the judge.
    _data_filters: list[str] = []
    _post_filters: list[str] = []
    _past_calc = False
    for _s in steps:
        if _s["type"] == "Calculate":
            _past_calc = True
        elif _s["type"] == "Where":
            _target = _post_filters if _past_calc else _data_filters
            _target.extend(_cond_texts(_s))

    # Derive output collection from the last SubCollection step — when it
    # differs from the source it signals the query navigated to a different
    # domain, which the judge should verify matches the question.
    _sub_steps = [s for s in steps if s["type"] == "SubCollection"]
    _output_coll = _sub_steps[-1]["to_collection"] if _sub_steps else src

    lines.append("## Key Facts")
    lines.append("")
    lines.append(f"- **Source collection:** {f'`{src}`' if src else '_(none)_'}")
    if _output_coll and _output_coll != src:
        lines.append(f"- **Output collection:** `{_output_coll}`")
    lines.append(f"- **Limit:** {limit if limit is not None else 'none'}")
    if _data_filters:
        lines.append("- **Data filters:** " + " AND ".join(_data_filters))
    else:
        lines.append("- **Data filters:** none")
    if _post_filters:
        lines.append("- **Post-compute filters:** " + " AND ".join(_post_filters))
    lines.append("")

    # ------------------------------------------------------------------ #
    # Query Summary                                                        #
    # ------------------------------------------------------------------ #
    lines.append("## Query Summary")
    lines.append("")
    lines.append(result["query_summary"])
    lines.append("")

    # ------------------------------------------------------------------ #
    # Steps                                                                #
    # ------------------------------------------------------------------ #
    lines.append("## Steps")
    lines.append("")
    for step in result["steps"]:
        lines.append(f"### Step {step['order']} — {step['type']}")
        lines.append("")
        lines.append(step["description"])
        lines.append("")

        body = _render_step_body(step)
        lines.extend(body)

        notes: list[str] = step.get("notes", [])
        if notes:
            if body:
                lines.append("")
            for note in notes:
                lines.append(f"> {note}")

        lines.append("")

    # ------------------------------------------------------------------ #
    # Schema                                                               #
    # ------------------------------------------------------------------ #
    lines.append("## Schema")
    lines.append("")

    lines.append(f"- **Source collection:** {f'`{src}`' if src else '_(none)_'}")

    output_cols: list[str] = schema.get("output_columns", [])
    col_types: dict = schema.get("column_types", {})
    if output_cols:
        col_parts = ", ".join(
            f"`{c}` ({col_types.get(c, 'unknown')})" for c in output_cols
        )
        lines.append(f"- **Output columns:** {col_parts}")
    else:
        lines.append("- **Output columns:** _(none)_")

    ordering = schema.get("ordering", [])
    if ordering:
        ord_str = ", ".join(
            f"`{o['text']}` {o['direction']} NULLS {o['nulls']}" for o in ordering
        )
        lines.append(f"- **Ordering:** {ord_str}")
    else:
        lines.append("- **Ordering:** _(none)_")

    limit = schema.get("limit")
    lines.append(f"- **Limit:** {limit if limit is not None else '_(none)_'}")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


def explain_llm(
    data: UnqualifiedNode,
    session: PyDoughSession | None = None,
    *,
    format: str = "json",
) -> dict | str:
    """
    Returns a structured description of a PyDough collection expression,
    designed for LLM consumption.

    When ``format="json"`` (default) the return value is a JSON-serialisable
    dict.  On success the dict contains ``"error": false``, a
    ``"query_summary"`` sentence, an ordered ``"steps"`` list, and a
    ``"schema"`` summary.  On failure (qualification error, or expression
    rather than collection) the dict contains ``"error": true`` and a
    ``"message"`` with the error text; ``"steps"`` and ``"schema"`` are
    empty / null so the shape is always consistent.

    CROSS steps include the full input collection expressions in ``left`` and
    ``right``.

    When ``format="md"`` the return value is a markdown string with the
    same information structured into ``## Query Summary``, ``## Steps``, and
    ``## Schema`` sections.  This format is easier for an LLM judge to read
    in a prompt.  Error payloads become a single ``## Error`` section.

    Args:
        `data`: an unqualified PyDough node (e.g. the result of evaluating a
          PyDough expression string).
        `session`: the PyDough session supplying graph metadata and active
          configuration.  Defaults to ``pydough.active_session``.
        `format`: ``"json"`` (default) for a JSON-serialisable dict, or
          ``"md"`` for a markdown string.

    Returns:
        A dict when ``format="json"``, or a ``str`` when ``format="md"``.

    Raises:
        ``ValueError`` if an unrecognised ``format`` value is passed.
    """
    if format not in ("json", "md"):
        raise ValueError(f"Unsupported format {format!r}. Use 'json' or 'md'.")

    if session is None:
        session = pydough.active_session

    # --- qualification -------------------------------------------------------
    qualified, error = qualify_safely(data, session)
    result: dict = {"error": True, "message": "", "steps": [], "schema": None}
    if error is not None:
        result = _error_payload(error)
        return _render_md(result) if format == "md" else result

    if isinstance(qualified, PyDoughExpressionQDAG):
        msg = (
            f"Expected a collection, but received an expression: "
            f"{qualified.to_string()}. Did you mean to use explain_term?"
        )
        result = _error_payload(msg)
        # Override the generic classification with the specific type
        result["error_type"] = "expression_not_collection"
        result["hint"] = _HINT_MAP["expression_not_collection"]
        return _render_md(result) if format == "md" else result

    assert isinstance(qualified, PyDoughCollectionQDAG)

    # --- build output --------------------------------------------------------
    steps = _collect_steps(qualified)
    schema = _build_schema(qualified)
    result = {
        "error": False,
        "query_summary": generate_query_summary(steps),
        "steps": steps,
        "schema": schema,
    }
    return _render_md(result) if format == "md" else result
