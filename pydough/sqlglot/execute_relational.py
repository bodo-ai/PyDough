"""
Class that converts the relational tree to the "executed" forms
of PyDough, which is either returns the SQL text or executes
the query on the database.
"""

from typing import Any

import pandas as pd
import sqlglot.expressions as sqlglot_expressions
from sqlglot import expressions as exp
from sqlglot import parse_one, transforms
from sqlglot.dialects import Databricks as DatabricksDialect
from sqlglot.dialects import Dialect as SQLGlotDialect
from sqlglot.dialects import DuckDB as DuckDBDialect
from sqlglot.dialects import MySQL as MySQLDialect
from sqlglot.dialects import Oracle as OracleDialect
from sqlglot.dialects import Postgres as PostgresDialect
from sqlglot.dialects import Snowflake as SnowflakeDialect
from sqlglot.dialects import SQLite as SQLiteDialect
from sqlglot.dialects import Trino as TrinoDialect
from sqlglot.dialects.dialect import rename_func
from sqlglot.dialects.mysql import MySQL
from sqlglot.dialects.oracle import Oracle
from sqlglot.dialects.trino import Trino
from sqlglot.errors import SqlglotError
from sqlglot.expressions import (
    Alias,
    And,
    Column,
    Identifier,
    Join,
    Lateral,
    Select,
    Table,
    Unnest,
    Where,
    With,
)
from sqlglot.expressions import Collate as SQLGlotCollate
from sqlglot.expressions import Expression as SQLGlotExpression
from sqlglot.generator import Generator
from sqlglot.optimizer import find_all_in_scope
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.eliminate_ctes import eliminate_ctes
from sqlglot.optimizer.eliminate_joins import eliminate_joins
from sqlglot.optimizer.normalize import normalize
from sqlglot.optimizer.optimize_joins import optimize_joins
from sqlglot.optimizer.scope import traverse_scope

import pydough
from pydough.configs import PyDoughSession
from pydough.database_connectors import (
    DatabaseDialect,
)
from pydough.logger import get_logger
from pydough.relational import RelationalRoot
from pydough.relational.relational_expressions import (
    RelationalExpression,
)
from pydough.sqlglot.sqlglot_helpers import normalize_column_name

from .override_canonicalize import canonicalize
from .override_eliminate_subqueries import eliminate_subqueries
from .override_merge_subqueries import merge_subqueries
from .override_pushdown_predicates import pushdown_predicates
from .override_pushdown_projections import pushdown_projections
from .override_qualify import qualify
from .override_simplify import simplify
from .override_unnest_subqueries import unnest_subqueries
from .sqlglot_relational_visitor import SQLGlotRelationalVisitor

__all__ = ["convert_relation_to_sql", "execute_df"]


def convert_relation_to_sql(
    relational: RelationalRoot, session: PyDoughSession, max_rows: int | None = None
) -> str:
    """
    Convert the given relational tree to a SQL string using the given dialect.

    Args:
        `relational`: The relational tree to convert.
        `session`: The PyDough session encapsulating the logic used to execute
        the logic, including the PyDough configs and the database context.
        `max_rows`: An optional limit on the number of rows to return.

    Returns:
        The SQL string representing the relational tree.
    """
    # Update the default configuration for the sqlglot dialect.
    # Preventing undesire sqlglot behaviour for a specific dialect
    change_sqlglot_dialect_configuration(session.database.dialect)
    glot_expr: SQLGlotExpression = SQLGlotRelationalVisitor(
        session
    ).relational_to_sqlglot(relational)

    # If `max_rows` is specified, add a LIMIT clause to the SQLGlot expression.
    if max_rows is not None:
        assert isinstance(glot_expr, Select)
        # If a limit does not already exist, add one.
        if glot_expr.args.get("limit") is None:
            glot_expr = glot_expr.limit(sqlglot_expressions.Literal.number(max_rows))
        # If one does exist, update its value to be the minimum of the
        # existing limit and `max_rows`.
        else:
            existing_limit_expr = glot_expr.args.get("limit").expression
            assert isinstance(existing_limit_expr, sqlglot_expressions.Literal)
            glot_expr = glot_expr.limit(
                sqlglot_expressions.Literal.number(
                    min(int(existing_limit_expr.this), max_rows)
                )
            )

    sqlglot_dialect: SQLGlotDialect = convert_dialect_to_sqlglot(
        session.database.dialect
    )
    # Apply the SQLGlot optimizer to the AST.
    try:
        glot_expr = apply_sqlglot_optimizer(glot_expr, relational, sqlglot_dialect)
    except SqlglotError as e:
        sql_text: str = glot_expr.sql(sqlglot_dialect, pretty=True)
        print(f"ERROR WHILE OPTIMIZING QUERY:\n{sql_text}")
        raise pydough.active_session.error_builder.sql_runtime_failure(
            sql_text, e, False
        ) from e

    # Convert the optimized AST back to a SQL string.
    sql: str = glot_expr.sql(sqlglot_dialect, pretty=True)
    reset_sqlglot_dialect_configuration(session.database.dialect)
    return sql


def apply_sqlglot_optimizer(
    glot_expr: SQLGlotExpression, relational: RelationalRoot, dialect: SQLGlotDialect
) -> SQLGlotExpression:
    """
    Apply the SQLGlot optimizer to the given SQLGlot expression.

    Args:
        glot_expr: The SQLGlot expression to optimize.
        relational: The relational tree to optimize the expression for.
        dialect: The dialect to use for the optimization.

    Returns:
        The optimized SQLGlot expression.
    """
    # Convert the SQLGlot AST to a SQL string and back to an AST hoping that
    # SQLGlot will "clean" up the AST to make it more compatible with the
    # optimizer.
    glot_expr = parse_one(glot_expr.sql(dialect), dialect=dialect)

    # Apply each rule explicitly with appropriate kwargs

    kwargs: dict[str, Any] = {
        "quote_identifiers": False,
        "isolate_tables": True,
        "validate_qualify_columns": False,
        "expand_alias_refs": False,
    }
    # Exclude Snowflake dialect to avoid some issues
    # related to name qualification
    if not isinstance(dialect, SnowflakeDialect):
        kwargs["dialect"] = dialect

    # Protect Oracle-reserved-word identifiers from being upper-cased by
    # qualify's normalize_identifiers step, before quote_oracle_identifiers
    # (below) has a chance to quote them with their original casing intact.
    protect_oracle_reserved_identifiers(glot_expr, dialect)

    # Rewrite sqlglot AST to have normalized and qualified tables and columns.
    glot_expr = qualify(glot_expr, **kwargs)

    # Rewrite sqlglot AST to remove unused columns projections.
    glot_expr = pushdown_projections(glot_expr)

    # Rewrite sqlglot AST into conjunctive normal form
    glot_expr = normalize(glot_expr)

    # Rewrite sqlglot AST to convert some predicates with subqueries into joins.
    # Convert scalar subqueries into cross joins.
    # Convert correlated or vectorized subqueries into a group by so it is not
    # a many to many left join.
    # PyDough skips this step if there are any recursive CTEs in the query, due
    # to flaws in how SQLGlot handles such subqueries.
    if not any(e.args.get("recursive") for e in glot_expr.find_all(With)):
        glot_expr = unnest_subqueries(glot_expr, dialect)

    # limit clauses, which is not correct.
    # Rewrite sqlglot AST to pushdown predicates in FROMS and JOINS.
    glot_expr = pushdown_predicates(glot_expr, dialect=dialect)

    # Removes cross joins if possible and reorder joins based on predicate
    glot_expr = optimize_joins(glot_expr)

    # Rewrite derived tables as CTES, deduplicating if possible.
    glot_expr = eliminate_subqueries(glot_expr)

    # Merge subqueries into one another if possible.
    glot_expr = merge_subqueries(glot_expr)

    # Remove unused joins from an expression.
    # This only removes joins when we know that the join condition doesn't
    # produce duplicate rows.
    glot_expr = eliminate_joins(glot_expr)

    # Remove unused CTEs from an expression.
    glot_expr = eliminate_ctes(glot_expr)

    # Infers the types of an expression, annotating its AST accordingly.
    # depends on the schema.
    glot_expr = annotate_types(glot_expr, dialect=dialect)

    # Converts a sql expression into a standard form.
    glot_expr = canonicalize(glot_expr, dialect=dialect)

    # Collapse complex ORDER BY keys that match a SELECT entry into a
    # positional reference before `simplify()` runs (see issue #664).
    protect_complex_order_by_keys(glot_expr)

    # Rewrite sqlglot AST to simplify expressions.
    glot_expr = simplify(glot_expr, dialect=dialect)

    # Databricks rejects QUALIFY clauses that contain aggregate functions
    # referencing columns outside the GROUP BY, even when that exact
    # aggregate is already computed (and grouped) in the SELECT clause.
    # Replace such aggregates with a reference to the matching SELECT alias.
    if isinstance(dialect, DatabricksDialect):
        collapse_qualify_aggregates(glot_expr)

    # Fix column names in the top-level SELECT expressions.
    # The optimizer changes the cases of column names, so we need to
    # match the alias in the relational tree.
    fix_column_case(glot_expr, relational.ordered_columns)

    # Replaces any grouping or ordering keys that point to a clause in the
    # SELECT with an index (e.g. ORDER BY 1, GROUP BY 1, 2)
    replace_keys_with_indices(glot_expr, dialect)

    # Remove table aliases if there is only one Table source in the FROM clause.
    remove_table_aliases_conditional(glot_expr)

    # Pull out ON conditions from a lateral join into a WHERE clause
    remove_lateral_on_conditions(glot_expr)

    # Remove the Tuple generated around each row in VALUES during the parsing step.
    # For example `(ROW(i))` becomes `ROW(i)`. The tuple would generate invalid
    # SQL.
    remove_tuple_row_values(glot_expr)

    # Quote identifiers when required
    # For Oracle add quotes to all alias starting with _
    quote_oracle_identifiers(glot_expr, dialect)

    return glot_expr


def collapse_qualify_aggregates(glot_expr: SQLGlotExpression) -> None:
    """
    Replace aggregate function calls inside a QUALIFY clause with a
    reference to the matching SELECT alias, when that exact aggregate
    expression is already computed in the SELECT clause.

    Databricks' QUALIFY clause does not allow aggregate functions that
    reference columns outside the GROUP BY, even when the same aggregate
    expression is grouped and aliased in the SELECT clause, so the inlined
    aggregate must be replaced with the alias reference.

    Window aggregates (e.g. `AVG(...) OVER (...)`) are left untouched, since
    Databricks allows those in QUALIFY regardless of GROUP BY.

    Note: this only matches non-window aggregates that appear as an
    *aliased* projection (`Alias`) in the SELECT clause, since PyDough always
    aliases its top-level SELECT projections. A non-window aggregate in
    QUALIFY with no matching aliased projection in SELECT raises an
    AssertionError, since that should not be possible given how PyDough
    generates SQL.

    Args:
        `glot_expr`: The SQLGlot expression to transform in-place.
    """
    for scope in traverse_scope(glot_expr):
        expression = scope.expression
        qualify_clause = expression.args.get("qualify")
        if qualify_clause is None:
            continue
        alias_for_expr: dict[SQLGlotExpression, str] = {
            projection.this: projection.alias
            for projection in expression.selects
            if isinstance(projection, Alias)
        }
        for agg in list(qualify_clause.find_all(sqlglot_expressions.AggFunc)):
            if isinstance(agg.parent, sqlglot_expressions.Window):
                continue
            alias = alias_for_expr.get(agg)
            assert alias is not None, (
                f"Aggregate {agg.sql()} in QUALIFY has no matching aliased "
                "projection in SELECT to collapse to."
            )
            agg.replace(sqlglot_expressions.column(alias))


def protect_complex_order_by_keys(glot_expr: SQLGlotExpression) -> None:
    """
    Replaces a non-trivial ORDER BY key (e.g. a CASE/CONCAT_WS expression,
    not a bare column or COLLATE-wrapped column) with a positional reference
    when it matches one of its scope's SELECT expressions.

    Runs before `simplify()`, since `simplify()` can simplify identical
    SELECT/ORDER BY copies differently and break the later, equality-based
    `replace_keys_with_indices` match (see issue #664).

    Args:
        `glot_expr`: The SQLGlot AST to transform.
    """
    assert isinstance(glot_expr, Select)
    for scope in traverse_scope(glot_expr):
        expression = scope.expression
        order = expression.args.get("order")
        if order is None:
            continue
        expressions: list[SQLGlotExpression] = [
            expr.this if isinstance(expr, Alias) else expr
            for expr in expression.expressions
        ]
        for order_expr in order.expressions:
            key: SQLGlotExpression = order_expr.this
            if isinstance(key, (Identifier, Column, SQLGlotCollate)) or key.is_int:
                continue
            if key in expressions:
                order_expr.set(
                    "this", sqlglot_expressions.convert(expressions.index(key) + 1)
                )


def replace_keys_with_indices(
    glot_expr: SQLGlotExpression, dialect: SQLGlotDialect
) -> None:
    """
    Runs a transformation postprocessing pass on the SQLGlot AST to make the
    following changes:
    - Replace ORDER BY keys that are in the select clause with indices, and if
      they have a COLLATE, move the COLLATE from the ORDER BY key to the
      operation in the select clause.
    - Replace GROUP BY keys that are in the select clause with indices, unless
      the key appears multiple times in the select clause (e.g. as a top level
      expression and as a subexpression in other scalar expressions).
    - If any window function ordering key expressions have become literals,
      delete and/or replace them with '1'
    """
    assert isinstance(glot_expr, Select)

    for scope in traverse_scope(glot_expr):
        expression = scope.expression

        # Obtain all the raw expressions in the SELECT clause, without aliases.
        expressions: list[SQLGlotExpression] = [
            expr.this if isinstance(expr, Alias) else expr
            for expr in expression.expressions
        ]
        expr_idx: int

        # Replace ORDER BY keys that are in the select clause with indices. This
        # includes cases where the entire ORDER BY key is in the select clause,
        # or a subexpression inside COLLATE is. If it is a collate, change the
        # original expression to include the collate instead.
        if expression.args.get("order") is not None:
            order_list: list[SQLGlotExpression] = expression.args["order"].expressions
            aliases: list[str | None] = []
            for expr in expression.expressions:
                if isinstance(expr, Alias):
                    aliases.append(expr.alias.lower())
                elif isinstance(expr, Column):
                    aliases.append(expr.name.lower())
                else:
                    aliases.append(None)
            for idx, order_expr in enumerate(order_list):
                if order_expr.this in expressions or (
                    isinstance(order_expr.this, Column)
                    and order_expr.this.name.lower() in aliases
                ):
                    if order_expr.this in expressions:
                        expr_idx = expressions.index(order_expr.this)
                    else:
                        expr_idx = aliases.index(order_expr.this.name.lower())
                    order_expr.set(
                        "this",
                        sqlglot_expressions.convert(expr_idx + 1),
                    )
                elif isinstance(order_expr.this, SQLGlotCollate) and (
                    order_expr.this.this in expressions
                    or (
                        isinstance(order_expr.this.this, Column)
                        and order_expr.this.this.name.lower() in aliases
                    )
                ):
                    collate: SQLGlotExpression = order_expr.this
                    if order_expr.this.this in expressions:
                        expr_idx = expressions.index(collate.this)
                    else:
                        expr_idx = aliases.index(collate.this.this.name.lower())
                    # Remove the COLLATE from the order expression, but change
                    # the original expression to include the collate.
                    order_expr.set(
                        "this",
                        sqlglot_expressions.convert(expr_idx + 1),
                    )
                    if isinstance(expression.expressions[expr_idx], Alias):
                        expression.expressions[expr_idx].set("this", collate)
                    else:
                        expression.expressions[expr_idx] = collate

        # Replace GROUP BY keys that are in the select clause with indices.
        # Oracle does not support indices in the GROUP BY, for this dialect this
        # step is skipped. Always use an index rather than falling back to the
        # alias name when a key repeats in the select clause: an alias can
        # collide with a real column name shared by multiple joined tables
        # (e.g. `customer_id` on both `customer` and `invoice`), which makes
        # the alias reference ambiguous even though the ordinal position is
        # always unambiguous.
        if expression.args.get("group") is not None and not isinstance(
            dialect, OracleDialect
        ):
            keys_list: list[SQLGlotExpression] = expression.args["group"].expressions
            for idx, key_expr in enumerate(keys_list):
                if key_expr in expressions:
                    expr_idx = expressions.index(key_expr)
                    keys_list[idx] = sqlglot_expressions.convert(expr_idx + 1)
            keys_list.sort(key=repr)

    # Now iterate through all window functions and replace any ordering keys
    # that are literals with '1'.
    for window_expr in glot_expr.find_all(sqlglot_expressions.Window):
        if window_expr.args.get("order") is not None:
            exprs: list[SQLGlotExpression] = window_expr.args.get("order").expressions
            original_length: int = len(exprs)
            for idx in range(len(exprs) - 1, -1, -1):
                order_expr = exprs[idx]
                if isinstance(order_expr.this, sqlglot_expressions.Literal):
                    exprs.pop(idx)
            if len(exprs) == 0 and original_length > 0:
                exprs.append(sqlglot_expressions.convert("1"))


def fix_column_case(
    glot_expr: SQLGlotExpression,
    ordered_columns: list[tuple[str, RelationalExpression]],
) -> None:
    """
    Fixes the column names in the SQLGlot expression to match the case
    of the column names in the original RelationalRoot.

    Args:
        glot_expr: The SQLGlot expression to fix
        ordered_columns: The ordered columns from the RelationalRoot
    """
    # Fix column names in the top-level SELECT expressions
    if hasattr(glot_expr, "expressions"):
        for idx, (col_name, _) in enumerate(ordered_columns):
            expr = glot_expr.expressions[idx]
            # Takes care of the quoted names
            quoted, col_name = normalize_column_name(col_name)
            # Handle expressions with aliases
            if isinstance(expr, Alias):
                identifier = expr.args.get("alias")
                quoted = quoted or identifier.args.get("quoted", False)
                identifier.set("this", col_name)
                identifier.set("quoted", quoted)
            elif isinstance(expr, Column):
                quoted = quoted or expr.this.this.args.get("quoted", False)
                expr.this.this.set("this", col_name)
                expr.this.this.set("quoted", quoted)


def remove_table_aliases_conditional(expr: SQLGlotExpression) -> None:
    """
    Visits the AST and removes table aliases if there is only one Table
    source in the FROM clause. Specifically, it removes the alias if the
    table name and alias are the same. It also updates the column names to
    be unqualified if the above condition is met.

    Args:
        expr: The SQLGlot expression to visit.

    Returns:
        None (The AST is modified in place.)
    """
    # Only remove aliases if there are no joins.
    if isinstance(expr, Select) and (
        expr.args.get("joins") is None or len(expr.args.get("joins")) == 0
    ):
        from_clause = expr.args.get("from_")
        # Only remove aliases if there is a table in the FROM clause as opposed
        # to a subquery.
        if from_clause is not None and isinstance(from_clause.this, Table):
            # Table(this=Identifier(this=..),..)
            table = from_clause.this
            # actual_table_name = table.name
            # Table(this=..,alias=TableAlias(this=Identifier(this=..)))
            alias = table.alias
            if len(alias) != 0:  # alias exists for the table
                # Remove cases like `..FROM t1 as t1..` or `..FROM t1 as t2..`
                # to get `..FROM t1..`.
                # This deleted the alias for generate_series, we keep the
                # alias in order to be used with the expected name and columns
                # as a subquery.
                if not isinstance(
                    table.this, sqlglot_expressions.ExplodingGenerateSeries
                ):
                    table.args.pop("alias")

                # "Scope" represents the current context of a Select statement.
                # For example, if we have a SELECT statement with a FROM clause
                # that contains a subquery, there are two scopes:
                # 1. The scope of the subquery.
                # 2. The scope of the outer query.
                # This loop is used to find all the columns in the scope of
                # the outer query and replace the qualified column names with
                # the unqualified column names.
                for column in find_all_in_scope(expr, Column):
                    skip: bool = False
                    # Skip if the table alias is not present in the qualified
                    # column name(check correl_11).
                    for part in column.parts[:-1]:
                        if alias != part.name:
                            skip = True
                    if skip:
                        continue
                    for part in column.parts[:-1]:
                        part.pop()

    # Remove aliases from the SELECT expressions if the alias is the same
    # as the column name.
    if isinstance(expr, Select) and expr.args.get("expressions") is not None:
        for i in range(len(expr.expressions)):
            cur_expr = expr.expressions[i]
            if (
                isinstance(cur_expr, Alias)
                and isinstance(cur_expr.args.get("this"), Column)
                and cur_expr.alias == cur_expr.this.name
            ):
                expr.expressions[i] = cur_expr.this

    # Recursively visit the AST.
    for arg in expr.args.values():
        if isinstance(arg, SQLGlotExpression):
            remove_table_aliases_conditional(arg)
        if isinstance(arg, list):
            for item in arg:
                if isinstance(item, SQLGlotExpression):
                    remove_table_aliases_conditional(item)


def remove_lateral_on_conditions(expr: SQLGlotExpression) -> None:
    """
    Pulls out ON conditions from a lateral join into a WHERE clause. This is
    necessary because not every dialect supports ON conditions in lateral joins.
    """
    # Find every lateral/unnest join that has an ON condition.
    if (
        isinstance(expr, Select)
        and expr.args.get("joins") is not None
        and len(expr.args.get("joins")) > 0
    ):
        popped_conditions: list[SQLGlotExpression] = []
        for join in expr.args.get("joins"):
            if (
                isinstance(join, Join)
                and join.args.get("on", None) is not None
                and join.find(Lateral, Unnest) is not None
            ):
                popped_conditions.append(join.args.pop("on"))
        # After the conditions were removed from the ON clause, insert them
        # into the WHERE clause.
        if len(popped_conditions) > 0:
            combined_condition: SQLGlotExpression = popped_conditions[0]
            for condition in popped_conditions[1:]:
                combined_condition = And(this=combined_condition, expression=condition)
            if expr.args.get("where") is None:
                expr.set("where", Where(this=combined_condition))
            else:
                expr.set(
                    "where",
                    Where(
                        this=And(
                            this=expr.args.get("where"), expression=combined_condition
                        )
                    ),
                )
    # Recursively visit the sub-expressions
    for sub_expr in expr.iter_expressions():
        remove_lateral_on_conditions(sub_expr)


def remove_tuple_row_values(expr: SQLGlotExpression) -> None:
    """
    Visits the AST and removes the tuple if there is only one item and it is
    a ROW. This remove the unneccesary tuple wrapper for each row. Which cause
    incorrect SQL generation.
    For example:
        invalid -> `(VALUES (ROW(1)), (ROW(2)), ... )`
        correct -> `(VALUES ROW(1), ROW(2), ... )`

    Args:
        expr: The SQLGlot expression to visit.

    Returns:
        None (The AST is modified in place.)
    """
    if isinstance(expr, sqlglot_expressions.Tuple) and len(expr.expressions) == 1:
        # Tuple with just one expression
        inner: SQLGlotExpression = expr.expressions[0]

        # If this inner expression is an Anonymous ROW, replace the tuple with
        # the ROW unwrapping it from the tuple.
        # (ROW(...)) -> ROW(...)
        if isinstance(inner, sqlglot_expressions.Anonymous) and inner.this == "ROW":
            expr.replace(inner)

    # Recursively visit the subexpressions.
    for arg in expr.iter_expressions():
        if isinstance(arg, SQLGlotExpression):
            remove_tuple_row_values(arg)


# Oracle reserved words that are not in SQLGlot's keyword list but must be
# double-quoted when used as column aliases (especially in CTAS, where Oracle
# creates actual column names). Sourced from Oracle 19c+ reserved word list
# and confirmed issues with TPCH column names.
_ORACLE_RESERVED_ALIASES: frozenset[str] = frozenset(
    {
        # Oracle 19c reserved words that appear as TPCH column aliases
        "comment",  # COMMENT ON TABLE/COLUMN DDL syntax
        "size",  # SIZE clause in storage specs
        "level",  # CONNECT BY LEVEL pseudo-column
        "date",  # DATE data type
        "number",  # NUMBER data type
        "key",  # Oracle 21c+ JSON KEY keyword
    }
)


def _oracle_identifier_needs_quoting(name: str) -> bool:
    """
    Checks whether a raw identifier name is invalid as an unquoted Oracle
    identifier:
    - Identifiers starting with '_' (Oracle syntax restriction)
    - Oracle reserved words used as column aliases (e.g. COMMENT, KEY, SIZE)
      which cause ORA-00923 parse errors, especially in CTAS statements.
    """
    return name.startswith("_") or name.lower() in _ORACLE_RESERVED_ALIASES


def protect_oracle_reserved_identifiers(
    expr: SQLGlotExpression, dialect: SQLGlotDialect
) -> None:
    """
    Marks Identifiers that will need Oracle quoting (see
    `_oracle_identifier_needs_quoting`) as case-sensitive, so that the
    `qualify` step's `normalize_identifiers` pass (which upper-cases any
    identifier not already marked quoted/case-sensitive) does not clobber
    their original casing before `quote_oracle_identifiers` gets a chance to
    quote them. Must run before `qualify` for the same reason.

    Note: This only is required for the Oracle dialect.

    Args:
        expr: The SQLGlot expression to visit.
        dialect: The dialect being generated for.

    Returns:
        None (The AST is modified in place.)
    """
    if not isinstance(dialect, OracleDialect):
        return

    # Stop transforming once inside a CONNECT statement, as the LEVEL
    # pseudo-column should remain untouched at that point.
    if isinstance(expr, exp.Connect) or (
        isinstance(expr, exp.Select) and expr.args.get("connect") is not None
    ):
        return

    if isinstance(expr, exp.Identifier):
        if not expr.quoted and _oracle_identifier_needs_quoting(expr.this):
            expr.meta["case_sensitive"] = True
        # Identifiers are leaf nodes, so no recursion is needed
        return

    # Recursively visit the subexpressions.
    for arg in expr.iter_expressions():
        protect_oracle_reserved_identifiers(arg, dialect)


def quote_oracle_identifiers(expr: SQLGlotExpression, dialect: SQLGlotDialect) -> None:
    """
    Add quotes to Identifiers that are invalid as unquoted Oracle identifiers
    (see `_oracle_identifier_needs_quoting`).

    Note: This only is required for the Oracle dialect.

    Args:
        expr: The SQLGlot expression to visit.

    Returns:
        None (The AST is modified in place.)
    """
    # This runs just for Oracle dialect
    if not isinstance(dialect, OracleDialect):
        return

    # Stop transforming once inside a CONNECT statement, as the LEVEL
    # pseudo-column should remain untouched at that point.
    if isinstance(expr, exp.Connect) or (
        isinstance(expr, exp.Select) and expr.args.get("connect") is not None
    ):
        return

    if isinstance(
        expr, sqlglot_expressions.Identifier
    ) and _oracle_identifier_needs_quoting(expr.this):
        new_identifier = sqlglot_expressions.Identifier(this=expr.this, quoted=True)
        expr.replace(new_identifier)
        # Identifiers are leaf nodes, so no recursion is needed
        return

    # Recursively visit the subexpressions.
    for arg in expr.iter_expressions():
        quote_oracle_identifiers(arg, dialect)


def convert_dialect_to_sqlglot(dialect: DatabaseDialect) -> SQLGlotDialect:
    """
    Convert the given DatabaseDialect to the corresponding SQLGlotDialect.

    Args:
        `dialect` The dialect to convert.

    Returns:
        The corresponding SQLGlot dialect.
    """
    match dialect:
        case DatabaseDialect.ANSI:
            # Note: ANSI is the base dialect for SQLGlot.
            return SQLGlotDialect()
        case DatabaseDialect.SQLITE:
            return SQLiteDialect()
        case DatabaseDialect.SNOWFLAKE | DatabaseDialect.BODOSQL:
            # The BodoSQL dialect is essentially a subset of the Snowflake SQL
            # dialect without many of the extraneous features.
            return SnowflakeDialect()
        case DatabaseDialect.TRINO:
            return TrinoDialect()
        case DatabaseDialect.MYSQL:
            return MySQLDialect()
        case DatabaseDialect.POSTGRES:
            return PostgresDialect()
        case DatabaseDialect.ORACLE:
            return OracleDialect()
        case DatabaseDialect.DATABRICKS:
            return DatabricksDialect()
        case DatabaseDialect.DUCKDB:
            return DuckDBDialect()
        case _:
            raise NotImplementedError(f"Unsupported dialect: {dialect}")


def lateral_sql_without_as(self, expression: exp.Lateral) -> str:
    """
    Override the SQLGlot definition of `lateral_sql` to remove the injection of
    the AS keyword for the table alias, since some dialects do not syntactically
    allow the AS keyword to be included in that spot.
    """
    this = self.sql(expression, "this")

    if expression.args.get("view"):
        alias = expression.args["alias"]
        columns = self.expressions(alias, key="columns", flat=True)
        table = f" {alias.name}" if alias.name else ""
        columns = f" AS {columns}" if columns else ""
        op_sql = self.seg(
            f"LATERAL VIEW{' OUTER' if expression.args.get('outer') else ''}"
        )
        return f"{op_sql}{self.sep()}{this}{table}{columns}"

    table_alias = expression.args.get("alias")
    offset = expression.this.args.get("offset")

    if (
        self.UNNEST_WITH_ORDINALITY
        and table_alias
        and isinstance(expression.this, exp.Unnest)
        and isinstance(offset, exp.Identifier)
    ):
        # UNNEST ... WITH ORDINALITY stores the ordinality column's name in Unnest.offset
        table_alias = table_alias.copy()
        table_alias.append("columns", offset.copy())

    alias = self.sql(table_alias)
    # PyDough Change: remove the injection of the AS
    # alias = f" AS {alias}" if alias else ""

    ordinality = expression.args.get("ordinality") or ""
    if ordinality:
        ordinality = f" WITH ORDINALITY{alias}"
        alias = ""

    return f"{self.lateral_op(expression)} {this}{alias}{ordinality}"


def change_sqlglot_dialect_configuration(dialect: DatabaseDialect) -> None:
    """
    Update the configuration of the sqlglot dialect for the given dialect

    Args:
        `dialect`: Dialect to be changed

    Note: Specify what each of the changes do in a coment above the new value
    """

    match dialect:
        case DatabaseDialect.MYSQL:
            # Avoid the generation of UNION ALL for values
            MySQL.Generator.VALUES_AS_TABLE = True
            # Keep the parenthesis around the values
            MySQL.Generator.WRAP_DERIVED_VALUES = True
        case DatabaseDialect.ORACLE:
            # Override the lateral SQL generation for Oracle to avoid using
            # the faulty injection of AS
            Oracle.Generator.lateral_sql = lateral_sql_without_as
            # This tells the Oracle generator to map DATETIME requests to DATE
            Oracle.Generator.TYPE_MAPPING[
                sqlglot_expressions.DataType.Type.DATETIME
            ] = "DATE"

            # Fixes VAR_POP call. Without it sqlglot uses VARIANCE_POP which
            # doesn't exist in Oracle
            Oracle.Generator.TRANSFORMS[sqlglot_expressions.VariancePop] = rename_func(
                "VAR_POP"
            )

            # This ensures the conversion of SEMI/ANTI joins to EXISTS/NOT EXISTS
            # which is necessary later when optimizing.
            Oracle.Generator.TRANSFORMS[sqlglot_expressions.Select] = (
                transforms.preprocess(
                    [
                        transforms.eliminate_distinct_on,
                        transforms.eliminate_qualify,
                        transforms.eliminate_semi_and_anti_joins,
                    ]
                )
            )

        case DatabaseDialect.DATABRICKS:
            # This ensures the conversion of SEMI/ANTI joins to EXISTS/NOT EXISTS
            # which is necessary later when optimizing. Without it, HAS()/HASNOT()
            # emit plain JOINs that inflate COUNT results or invert NOT EXISTS logic.
            DatabricksDialect.Generator.TRANSFORMS[sqlglot_expressions.Select] = (
                transforms.preprocess(
                    [
                        transforms.eliminate_distinct_on,
                        transforms.unnest_to_explode,
                        transforms.any_to_exists,
                        transforms.eliminate_semi_and_anti_joins,
                    ]
                )
            )
        case DatabaseDialect.DUCKDB:
            # This ensures the conversion of SEMI/ANTI joins to EXISTS/NOT EXISTS
            # which is necessary later when optimizing. Without it, HAS()/HASNOT()
            # emit plain JOINs that inflate COUNT results or invert NOT EXISTS logic.
            # Note: eliminate_qualify is intentionally absent — DuckDB natively
            # supports QUALIFY and does not need it rewritten to a subquery.
            DuckDBDialect.Generator.TRANSFORMS[sqlglot_expressions.Select] = (
                transforms.preprocess(
                    [
                        transforms.eliminate_semi_and_anti_joins,
                    ]
                )
            )
        case DatabaseDialect.TRINO:
            # Replace the DAYOFWEEK override for the Trino generator with the
            # default version, since PyDough handles the conversion logic
            # correctly whereas the SQLGlot version gets confused with multiple
            # rounds of parsing and unparsing.
            Trino.Generator.TRANSFORMS[sqlglot_expressions.DayOfWeek] = lambda self, e: (
                f"DAY_OF_WEEK({self.sql(e.this)})"
            )

        case _:
            pass


def reset_sqlglot_dialect_configuration(dialect: DatabaseDialect) -> None:
    """
    Restore the configuration for this dialect in sqlglot.
    """

    match dialect:
        case DatabaseDialect.MYSQL:
            MySQL.Generator.VALUES_AS_TABLE = False
            MySQL.Generator.WRAP_DERIVED_VALUES = False
        case DatabaseDialect.ORACLE:
            Oracle.Generator.lateral_sql = Generator.lateral_sql
            del Oracle.Generator.TYPE_MAPPING[
                sqlglot_expressions.DataType.Type.DATETIME
            ]
            del Oracle.Generator.TRANSFORMS[sqlglot_expressions.VariancePop]

            Oracle.Generator.TRANSFORMS[sqlglot_expressions.Select] = (
                transforms.preprocess(
                    [
                        transforms.eliminate_distinct_on,
                        transforms.eliminate_qualify,
                    ]
                )
            )
        case DatabaseDialect.DATABRICKS:
            DatabricksDialect.Generator.TRANSFORMS[sqlglot_expressions.Select] = (
                transforms.preprocess(
                    [
                        transforms.eliminate_distinct_on,
                        transforms.unnest_to_explode,
                        transforms.any_to_exists,
                    ]
                )
            )
        case DatabaseDialect.DUCKDB:
            # DuckDB has no Select TRANSFORM by default; delete the one added in
            # change_sqlglot_dialect_configuration rather than restoring a prior
            # value. The guard handles reset being called without a preceding
            # change (e.g. in SQL-only tests that never call change).
            if sqlglot_expressions.Select in DuckDBDialect.Generator.TRANSFORMS:
                del DuckDBDialect.Generator.TRANSFORMS[sqlglot_expressions.Select]
        case DatabaseDialect.TRINO:
            Trino.Generator.TRANSFORMS[sqlglot_expressions.DayOfWeek] = lambda self, e: (
                f"(({self.func('DAY_OF_WEEK', e.this)} % 7) + 1)"
            )

        case _:
            pass


def execute_df(
    relational: RelationalRoot,
    session: PyDoughSession,
    display_sql: bool = False,
    max_rows: int | None = None,
) -> pd.DataFrame:
    """
    Execute the given relational tree on the given database access
    context and return the result.

    Args:
        `relational`: The relational tree to execute.
        `session`: The PyDough session encapsulating the logic used to execute
        the logic, including the database context.
        `display_sql`: if True, prints out the SQL that will be run before
        it is executed.
        `max_rows`: An optional limit on the number of rows to return.

    Returns:
        The result of the query as a Pandas DataFrame
    """
    sql: str = convert_relation_to_sql(relational, session, max_rows)
    if display_sql:
        pyd_logger = get_logger(__name__)
        pyd_logger.info(f"SQL query:\n {sql}")
    return session._database.execute_query_df(sql)
