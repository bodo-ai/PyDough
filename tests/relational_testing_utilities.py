"""
Suite of testing utilities used for relational optimization tests in PyDough.
"""

__all__ = ["PyDoughRelOptTest"]

import ast
import re
from dataclasses import dataclass
from datetime import date, datetime
from functools import cache
from pathlib import Path

import pydough.pydough_operators as pydop
from pydough.configs import PyDoughSession
from pydough.conversion import (
    ColumnPruner,
    bubble_column_names,
    join_key_substitution,
    merge_projects,
    optimize_relational_tree,
    pull_aggregates_above_joins,
    pullup_projections,
    push_filters,
    remove_redundant_aggs,
    simplify_expressions,
    split_partial_aggregates,
)
from pydough.errors import PyDoughQDAGException
from pydough.metadata import (
    SimpleTableMetadata,
    TableColumnMetadata,
    parse_json_metadata_from_file,
)
from pydough.qdag import Literal
from pydough.relational import (
    Aggregate,
    CallExpression,
    ColumnReference,
    ColumnReferenceFinder,
    EmptySingleton,
    Explode,
    ExpressionSortInfo,
    Filter,
    Join,
    JoinCardinality,
    JoinType,
    Limit,
    LiteralExpression,
    Project,
    RelationalExpression,
    RelationalNode,
    RelationalRoot,
    Scan,
    WindowCallExpression,
)
from pydough.types import (
    ArrayType,
    BooleanType,
    DatetimeType,
    NumericType,
    PyDoughType,
    StringType,
    UnknownType,
)
from pydough.utilities import ExplodeSpec


@dataclass
class PyDoughRelOptTest:
    """
    A compact relational plan and the optimizations and reference used to test it.
    """

    test_plan: str
    """
    The test plan for the relational optimization test.
    """

    optimizations: list[str] | None
    """
    The list of optimizations to apply. If None, all optimizations from the
    optimization pipeline are applied. The valid strings are:

    * "Agg Split": performs aggregation splitting
    * "Prune Columns": prunes unused columns while retaining join condition columns
    * "Prune Columns Strict": prunes unused columns, including join condition columns
    * "Projection Pullup": pulls projections up the tree
    * "Substitute Join Keys": substitutes equivalent join keys
    * "Bubble Column Names": bubbles column names up from leaf nodes
    * "Filter Pushdown": pushes filters down the tree
    * "Merge Projects": merges projections without pushing into joins
    * "Merge Projects Deep": merges projections, including pushing into joins
    * "Agg Removal": removes redundant aggregations
    * "Transpose Join Aggregates": pulls aggregates above joins
    * "Simplify": simplifies expressions in place
    """

    test_name: str
    """
    The name of the test, which should be used to generate the reference
    solution file name.
    """

    def run_test(self, file_path: str, update: bool) -> None:
        """
        Parse and optimize the plan, then update or check its reference.

        Args:
            `file_path`: the path to the expected relational plan.
            `update`: whether to write the result instead of checking it.
        """
        # Build the input tree before applying the requested optimization pipeline.
        rel: RelationalNode = parse_relational_plan(self.test_plan)
        assert isinstance(rel, RelationalRoot), (
            "Parsed relational plan does not begin with a RelationalRoot"
        )
        session: PyDoughSession = PyDoughSession()
        if self.optimizations is None:
            # Run the entire PyDough optimization pipeline
            rel = optimize_relational_tree(rel, session, [])
        else:
            # Apply only the specified optimizations
            rel = run_specified_optimizations(rel, self.optimizations, session)
        # Either update the reference solution, or compare the generated
        # relational plan text against it.
        if update:
            with open(file_path, "w") as f:
                f.write(rel.to_tree_string() + "\n")
        else:
            with open(file_path) as f:
                expected_relational_string: str = f.read()
            assert rel.to_tree_string() == expected_relational_string.strip(), (
                "Mismatch between tree string representation of relational node and expected Relational tree string"
            )


def parse_relational_plan(plan: str) -> RelationalNode:
    """
    Parses a testing compact relational plan string into a RelationalNode
    object based on the TPC-H dataset. The plan strings have the following
    rules:

    * Each line represents a relational operator, starting with the root, and
      where indentation represents the tree structure of the relational plan.

    * The lines generally resemble the real relational plans, but are more
      compact for ease of writing.

    * An expression is one of the following:
      * Column/reference name, with a side prefix for joins e.g. `t0.key`,
        `t1.name`, `c_custkey`, etc.
      * Literal that is either an integer/float, quoted string, boolean, NULL,
        date/datetime (represented as `YYYY-MM-DD` or `YYYY-MM-DD HH:MM:SS`),
        or an array of literals. ISO dates/datetimes are unquoted; quoted
        values are always strings.
      * Function call, using one of the PyDough operators, e.g. in the form
        `SUM(extended_price)` or `DEFAULT_TO(expr, 0)`, though these can also
        be written with binary notation for certain operators (+ for addition,
        or `&` for logical AND, etc.), and parentheses can be used for grouping.
        Types should be inferred using each operator's type inference rules
        objects, the same way that the QDAG process infers the type.
      * Window function call, which is the same as a regular function call but
        potentially includes several specific keyword arguments: by (partition
        keys), order_by (ordering keys), cumulative, frame, n_buckets, etc.

    * Relational node formats allowed are as follows (comma separated values
      can have optional whitespace). Other relational node formats may exist but
      are not supported yet with this infrastructure:

      Both `NODE[...]` and `NODE(...)` delimiters are accepted.
      * `ROOT[columns,ordering,limit]`: represents a relational root node.
        * `columns`: in the form `{name1:expr1,...}`
        * `ordering` (optional): in the form `[expr1 ASC, expr2 DESC, ...]`.
          Directions default to ASC; NULLS FIRST/LAST is optional and defaults
          to NULLS LAST.
        * `limit` (optional): an integer representing a row cap to the result

      * `PROJECT[columns]`: represents a projection node.
        * `columns`: in the form `{name1:expr1,...}`

      * `FILTER[condition,columns]`: represents a filter node.
        * `condition`: an expression determining which rows to keep
        * `columns`: in the form `{name1:expr1,...}`

      * `LIMIT[limit,columns,ordering]`: represents a limit node
        * `limit`: an integer representing a row cap to the result
        * `columns`: in the form `{name1:expr1,...}`
        * `ordering` (optional): in the form `[expr1 ASC, expr2 DESC, ...]`

      * `AGGREGATE[keys,aggregations]`: represents an aggregate node.
        * `keys`: in the form `{name1:expr1,...}`
        * `aggregations`: in the form `{name1:expr1,...}` where each expression
          is an aggregation function.

      * `SCAN[table,columns]`: represents a scan node of a TPC-H table.
        * `table`: the name of the table to scan from the TPC-H dataset
        * `columns`: in the form `{name1,...}`, where each name corresponds to a
          column in the data set. The types of the columns should be inferred
          from the TPC-H dataset (obtained from the metadata).

      * `JOIN[condition,kind,cardinality,reverse_cardinality,columns]`: represents a
        join node.
        * `condition`: an expression determining how to join the tables
        * `kind`: the type of join (one of INNER, LEFT, ANTI, SEMI)
        * `cardinality`: the relationship from rows between the left side to the
          right side, using 2-letter abbreviations as shorthands for the
          JoinCardinality enum defined in the system (e.g. SA for singular
          access, or PF for plural filter)
        * `reverse_cardinality`: the same as `cardinality`, but for the
          relationship from rows between the right side to the left side.
        * `columns` (optional): a `{name:expr,...}` output mapping. By default,
          both inputs are included (only the left for SEMI/ANTI). If those
          inputs have colliding names, an explicit mapping is required.
          Unqualified references must always identify exactly one input column.

     * `EMPTYSINGLETON[]`: represents an empty singleton node.

     * `EXPLODE[data,value_name,index_name,version,delimiter,filtering,is_distinct,columns]`:
       represents an explode node
       * `data`: the data to be exploded, as an expression
       * `value_name`: the name of the value column
       * `index_name`: the name of the index column (null if omitted)
       * `version`: the version string (either `"string"` or `"array"`)
       * `delimiter` (optional): the delimiter used for string explosion (included
          if and only if the version is string)
       * `filtering`: a boolean that is False if each original row is kept, and
          True if some rows are filtered out during the explode operation
       * `is_distinct`: a boolean indicating that each exploded row is unique
          with regards to the original row it came from.
       * `columns`: in the form `{name1:expr1,...}`

    * If the `columns` argument for a node is ever omitted, it means that every
      column from the input is included with the same name. An omitted SCAN
      column list includes all columns from that table's metadata.

    * Window `by` and `order_by` arguments are lists of expressions and
      ordering keys, respectively. Other keyword values use Python literal
      syntax. `frame` is a `(lower, upper)` tuple: negative and positive
      integers mean rows before and after the current row, zero means the
      current row, and None means unbounded preceding or following. Bounds
      must be ordered. `cumulative=True` is equivalent to `frame=(None, 0)`;
      `cumulative` and `frame` cannot be specified together.

    Args:
        `plan`: the indented compact relational plan to parse.

    Returns:
        The relational node at the top of the parsed tree.

    Raises:
        ValueError: for malformed syntax, invalid references, or unsupported
        nodes/expressions. Errors include the offending plan line.
    """
    # Keep tree construction separate from the public grammar documentation.
    return RelationalPlanParser(plan).parse()


def _compact_token_end(text: str, start: int) -> int:
    """
    Find the end of a quoted string or balanced bracket group.

    Args:
        `text`: the string containing the token.
        `start`: the position of its opening quote or bracket.

    Returns:
        The position immediately after the token.

    Raises:
        ValueError: if a quote or bracket is unclosed or mismatched.
    """
    opening = text[start]
    # Escaped quotes do not terminate a string token.
    if opening in "'\"":
        i = start + 1
        while i < len(text):
            if text[i] == "\\":
                i += 2
            elif text[i] == opening:
                return i + 1
            else:
                i += 1
        raise ValueError("Unterminated quoted string")
    # Skip complete nested tokens while looking for the matching closing bracket.
    closing = {"(": ")", "[": "]", "{": "}"}[opening]
    i = start + 1
    while i < len(text):
        if text[i] == closing:
            return i + 1
        if text[i] in ")]}":
            raise ValueError(f"Mismatched delimiter {text[i]!r}")
        if text[i] in "'\"([{":
            i = _compact_token_end(text, i)
        else:
            i += 1
    raise ValueError(f"Unclosed delimiter {opening!r}")


def _compact_split(text: str, separator: str = ",") -> list[str]:
    """
    Split a string outside nested groups and quoted strings.

    Args:
        `text`: the compact syntax to split.
        `separator`: the single-character separator.

    Returns:
        The stripped top-level items, or an empty list for empty text.

    Raises:
        ValueError: if delimiters are invalid or an item is empty.
    """
    if not text.strip():
        return []
    parts: list[str] = []
    start = i = 0
    # Nested expressions and quoted separators belong to their containing item.
    while i < len(text):
        if text[i] in "'\"([{":
            i = _compact_token_end(text, i)
            continue
        if text[i] in ")]}":
            raise ValueError(f"Unexpected delimiter {text[i]!r}")
        if text[i] == separator:
            parts.append(text[start:i].strip())
            start = i + 1
        i += 1
    # Preserve the last item and reject missing items rather than ignoring them.
    parts.append(text[start:].strip())
    if any(not part for part in parts):
        raise ValueError(f"Empty item around {separator!r}")
    return parts


def _compact_contents(text: str, opening: str) -> str:
    """
    Remove the brackets around one complete compact syntax group.

    Args:
        `text`: the bracketed group.
        `opening`: the expected opening bracket.

    Returns:
        The contents without the outer brackets.

    Raises:
        ValueError: if the text is not exactly one balanced group.
    """
    # Require the closing bracket to end the text, rejecting trailing syntax.
    text = text.strip()
    if not text.startswith(opening) or _compact_token_end(text, 0) != len(text):
        raise ValueError(f"Expected a single {opening!r} group, got {text!r}")
    return text[1:-1]


def parse_literal_value(node: ast.expr) -> object:
    """
    Decode a literal AST without executing Python code.

    Args:
        `node`: a scalar, sequence, or signed numeric literal AST.

    Returns:
        The Python literal value.

    Raises:
        ValueError: if the AST contains anything other than a supported literal.
    """
    # Recognize scalar constants and the compact spelling of boolean/null values.
    if isinstance(node, ast.Constant) and (
        node.value is None or isinstance(node.value, (str, bool, int, float))
    ):
        return node.value
    if isinstance(node, ast.Name):
        literals = {"true": True, "false": False, "null": None, "none": None}
        if node.id.lower() in literals:
            return literals[node.id.lower()]
    # Decode nested sequences and numeric signs recursively.
    if isinstance(node, (ast.List, ast.Tuple)):
        values = [parse_literal_value(item) for item in node.elts]
        return tuple(values) if isinstance(node, ast.Tuple) else values
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        value = parse_literal_value(node.operand)
        if isinstance(value, (int, float)):
            return -value if isinstance(node.op, ast.USub) else value
    raise ValueError(f"Expected a literal, got {ast.unparse(node)!r}")


def build_literal(value: object) -> LiteralExpression:
    """
    Build a typed relational literal from a Python value.

    Args:
        `value`: a supported scalar or array of literals.

    Returns:
        The relational literal with its inferred PyDough type.

    Raises:
        ValueError: for unsupported values or inconsistent array element types.
    """
    # Check booleans before numbers because Python booleans are also integers.
    data_type: PyDoughType
    match value:
        case None:
            data_type = UnknownType()
        case bool():
            data_type = BooleanType()
        case int() | float():
            data_type = NumericType()
        case str():
            data_type = StringType()
        case date() | datetime():
            data_type = DatetimeType()
        case list():
            # Null elements do not constrain an array's element type.
            element_types = [
                build_literal(item).data_type for item in value if item is not None
            ]
            element_type = element_types[0] if element_types else UnknownType()
            if any(typ != element_type for typ in element_types):
                raise ValueError("Array literals must have a consistent element type")
            data_type = ArrayType(element_type)
        case _:
            raise ValueError(f"Unsupported literal {value!r}")
    return LiteralExpression(value, data_type)


class PlanExpressions:
    """
    Parse compact expressions against the schemas of a relational node's inputs.
    """

    def __init__(self, inputs: list[RelationalNode]) -> None:
        """
        Initialize the schemas available to column references.

        Args:
            `inputs`: the node inputs, ordered left to right for a join.
        """
        self.inputs = inputs

    def reference(self, name: str, side: int | None = None) -> ColumnReference:
        """
        Resolve a column name to exactly one input.

        Args:
            `name`: the input column name.
            `side`: an optional input index restricting resolution.

        Returns:
            A typed column reference, qualified with t0/t1 for joins.

        Raises:
            ValueError: if the reference is unknown or ambiguous.
        """
        # Resolve against input schemas, not aliases defined alongside this reference.
        matches: list[tuple[int, RelationalExpression]] = [
            (i, node.columns[name])
            for i, node in enumerate(self.inputs)
            if name in node.columns and (side is None or side == i)
        ]
        if not matches:
            raise ValueError(f"Unknown column reference {name!r}")
        if len(matches) > 1:
            raise ValueError(f"Ambiguous column reference {name!r}; use t0/t1")
        # Join references retain their input side in the relational expression.
        i, expression = matches[0]
        return ColumnReference(
            name, expression.data_type, f"t{i}" if len(self.inputs) == 2 else None
        )

    def columns(self, text: str | None) -> dict[str, RelationalExpression]:
        """
        Parse a column mapping or pass through all input columns.

        Args:
            `text`: a brace-enclosed mapping, or None for all input columns.

        Returns:
            An ordered mapping from output names to expressions.

        Raises:
            ValueError: for invalid names, duplicate outputs, or invalid expressions.
        """
        # Omitted mappings preserve names, so colliding join inputs need aliases.
        if text is None:
            result: dict[str, RelationalExpression] = {}
            for i, node in enumerate(self.inputs):
                for name in node.columns:
                    if name in result:
                        raise ValueError(
                            f"Duplicate input column {name!r}; specify an output mapping"
                        )
                    result[name] = self.reference(name, i)
            return result
        # A bare name is shorthand for name:name; explicit entries parse the value.
        result = {}
        for item in _compact_split(_compact_contents(text, "{")):
            pair = _compact_split(item, ":")
            if not re.fullmatch(r"[A-Za-z_]\w*", pair[0]):
                raise ValueError(f"Invalid column mapping {item!r}")
            name = pair[0]
            if name in result:
                raise ValueError(f"Duplicate output column {name!r}")
            # Colons after the alias separator can belong to an ISO timestamp.
            result[name] = self.parse(":".join(pair[1:]) if len(pair) > 1 else name)
        return result

    def orderings(self, text: str) -> list[ExpressionSortInfo]:
        """
        Parse ordering expressions and their direction and null placement.

        Args:
            `text`: a bracket-enclosed list of ordering keys.

        Returns:
            Sort information with ASC and NULLS LAST defaults.
        """
        result = []
        # Strip only a trailing ordering suffix, leaving the expression intact.
        for item in _compact_split(_compact_contents(text, "[")):
            suffix = re.search(
                r"\s+(?:(ASC|DESC)(?:\s+NULLS\s+(FIRST|LAST))?|NULLS\s+(FIRST|LAST))$",
                item,
                re.IGNORECASE,
            )
            ascending = True
            nulls_first = False
            if suffix is not None:
                ascending = (suffix[1] or "ASC").upper() == "ASC"
                nulls_first = (suffix[2] or suffix[3] or "LAST").upper() == "FIRST"
                item = item[: suffix.start()]
            result.append(ExpressionSortInfo(self.parse(item), ascending, nulls_first))
        return result

    def call(
        self, op: pydop.PyDoughExpressionOperator, args: list[RelationalExpression]
    ) -> CallExpression:
        """
        Build a call using the operator's QDAG argument checks and type inference.

        Args:
            `op`: the PyDough expression operator.
            `args`: the relational argument expressions.

        Returns:
            A typed relational call.
        """
        # Type inference expects QDAG expressions, not relational expressions.
        typed_args = [Literal(None, arg.data_type) for arg in args]
        # Relational COUNT() counts rows; QDAG COUNT expects a collection argument.
        if op != pydop.COUNT or args:
            op.verify_allows_args(typed_args)
        return CallExpression(op, op.infer_return_type(typed_args), args)

    def function(self, name: str, text: str) -> RelationalExpression:
        """
        Parse a named function's positional arguments and window keywords.

        Args:
            `name`: the exported PyDough operator name.
            `text`: the text inside the function's parentheses.

        Returns:
            A regular or window relational call.

        Raises:
            ValueError: for unknown operators or invalid keyword arguments.
        """
        # Only PyDough operator instances can be called; arbitrary Python is rejected.
        operator = getattr(pydop, name, None)
        if not isinstance(operator, pydop.PyDoughExpressionOperator):
            raise ValueError(f"Unknown expression operator {name!r}")
        args: list[RelationalExpression] = []
        keywords: dict[str, str] = {}
        # Separate keyword arguments without confusing equality expressions with them.
        for item in _compact_split(text):
            keyword = re.fullmatch(r"([A-Za-z_]\w*)\s*=(?!=)(.*)", item)
            if keyword:
                if keyword[1] in keywords:
                    raise ValueError(f"Duplicate keyword {keyword[1]!r}")
                keywords[keyword[1]] = keyword[2].strip()
            elif keywords:
                raise ValueError("Positional argument follows keyword argument")
            else:
                args.append(self.parse(item))
        # Window partition/order keys are expressions; remaining keywords are literals.
        if isinstance(operator, pydop.ExpressionWindowOperator):
            partitions = [
                self.parse(item)
                for item in _compact_split(
                    _compact_contents(keywords.pop("by", "[]"), "[")
                )
            ]
            orderings = self.orderings(keywords.pop("order_by", "[]"))
            if operator.requires_order and not orderings:
                raise ValueError(f"{name} requires order_by")
            kwargs = {
                key: parse_literal_value(ast.parse(value, mode="eval").body)
                for key, value in keywords.items()
            }
            # Match the window frame syntax used by PyDough and SQL generation.
            if "frame" in kwargs:
                if "cumulative" in kwargs:
                    raise ValueError("cumulative and frame cannot be used together")
                frame = kwargs["frame"]
                if (
                    not isinstance(frame, tuple)
                    or len(frame) != 2
                    or any(
                        type(bound) is not int and bound is not None for bound in frame
                    )
                ):
                    raise ValueError("frame must be a tuple of two integers or None")
                lower, upper = frame
                if lower is not None and upper is not None and lower >= upper:
                    raise ValueError(
                        "frame lower bound must be less than the upper bound"
                    )
            return WindowCallExpression(
                operator,
                self.call(operator, args).data_type,
                args,
                partitions,
                orderings,
                kwargs,
            )
        if keywords:
            raise ValueError(
                f"Keyword arguments are only supported for windows: {name}"
            )
        return self.call(operator, args)

    def parse(self, text: str) -> RelationalExpression:
        """
        Parse an expression with compact dates, calls, and Python-style operators.

        Args:
            `text`: the compact expression string.

        Returns:
            The typed relational expression.
        """
        text = text.strip()
        # Generate placeholder names that cannot collide with user-written names.
        prefix = "__compact_expr"
        while prefix in text:
            prefix += "_"
        replacements: dict[str, RelationalExpression] = {}
        pieces: list[str] = []
        i = 0
        # Replace compact dates and calls before Python parses operator precedence.
        while i < len(text):
            if text[i] in "'\"":
                end = _compact_token_end(text, i)
                pieces.append(text[i:end])
                i = end
                continue
            iso_date = (
                re.match(r"\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2}:\d{2})?(?![\w.])", text[i:])
                if (i == 0 or not (text[i - 1].isalnum() or text[i - 1] in "_."))
                else None
            )
            identifier = re.match(r"[A-Za-z_]\w*", text[i:])
            name = re.match(r"[A-Za-z_]\w*\s*\(", text[i:])
            if iso_date is not None:
                value = iso_date[0]
                expression: RelationalExpression = build_literal(
                    datetime.fromisoformat(value)
                    if " " in value
                    else date.fromisoformat(value)
                )
                end = i + len(value)
            elif (
                name is not None
                and identifier is not None
                and identifier[0] not in ("and", "or", "not")
            ):
                opening = i + len(name[0]) - 1
                end = _compact_token_end(text, opening)
                expression = self.function(
                    name[0][:-1].strip(), text[opening + 1 : end - 1]
                )
            else:
                end = i + len(identifier[0]) if identifier is not None else i + 1
                pieces.append(text[i:end])
                i = end
                continue
            key = f"{prefix}{len(replacements)}"
            replacements[key] = expression
            pieces.append(key)
            i = end
        # Translate the restricted AST rather than evaluating any Python code.
        return self.from_ast(ast.parse("".join(pieces), mode="eval").body, replacements)

    def from_ast(
        self, node: ast.expr, replacements: dict[str, RelationalExpression]
    ) -> RelationalExpression:
        """
        Translate a supported expression AST into relational expressions.

        Args:
            `node`: the AST expression to translate.
            `replacements`: pre-parsed calls and dates keyed by placeholder name.

        Returns:
            The relational expression represented by the AST.

        Raises:
            ValueError: if the AST contains unsupported expression syntax.
        """
        # Resolve names, join-side references, and literal expressions first.
        if isinstance(node, ast.Name):
            if node.id in replacements:
                return replacements[node.id]
            if node.id.lower() in ("true", "false", "null", "none"):
                return build_literal(parse_literal_value(node))
            return self.reference(node.id)
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id in ("t0", "t1")
            and len(self.inputs) == 2
        ):
            return self.reference(node.attr, int(node.value.id[1]))
        if isinstance(node, ast.Constant):
            return build_literal(parse_literal_value(node))
        if isinstance(node, ast.List):
            elements = [self.from_ast(item, replacements) for item in node.elts]
            if not all(isinstance(item, LiteralExpression) for item in elements):
                raise ValueError("Arrays may only contain literals")
            return build_literal(
                [item.value for item in elements if isinstance(item, LiteralExpression)]
            )
        # Reuse PyDough's operators and type inference for arithmetic and comparisons.
        binary_ops = {
            ast.Add: pydop.ADD,
            ast.Sub: pydop.SUB,
            ast.Mult: pydop.MUL,
            ast.Div: pydop.DIV,
            ast.Mod: pydop.MOD,
            ast.Pow: pydop.POW,
            ast.BitAnd: pydop.BAN,
            ast.BitOr: pydop.BOR,
            ast.BitXor: pydop.BXR,
            ast.Eq: pydop.EQU,
            ast.NotEq: pydop.NEQ,
            ast.Lt: pydop.LET,
            ast.LtE: pydop.LEQ,
            ast.Gt: pydop.GRT,
            ast.GtE: pydop.GEQ,
        }
        if isinstance(node, ast.BinOp) and type(node.op) in binary_ops:
            return self.call(
                binary_ops[type(node.op)],
                [
                    self.from_ast(node.left, replacements),
                    self.from_ast(node.right, replacements),
                ],
            )
        # A comparison chain represents the conjunction of adjacent comparisons.
        if isinstance(node, ast.Compare) and all(
            type(op) in binary_ops for op in node.ops
        ):
            terms = [node.left, *node.comparators]
            comparisons: list[RelationalExpression] = [
                self.call(
                    binary_ops[type(op)],
                    [
                        self.from_ast(terms[i], replacements),
                        self.from_ast(terms[i + 1], replacements),
                    ],
                )
                for i, op in enumerate(node.ops)
            ]
            return (
                comparisons[0]
                if len(comparisons) == 1
                else self.call(pydop.BAN, comparisons)
            )
        # Logical operations and signed expressions share the same call construction.
        if isinstance(node, ast.BoolOp):
            return self.call(
                pydop.BAN if isinstance(node.op, ast.And) else pydop.BOR,
                [self.from_ast(value, replacements) for value in node.values],
            )
        if isinstance(node, ast.UnaryOp):
            operand = self.from_ast(node.operand, replacements)
            if isinstance(node.op, (ast.Invert, ast.Not)):
                return self.call(pydop.NOT, [operand])
            if isinstance(node.op, (ast.USub, ast.UAdd)):
                if isinstance(operand, LiteralExpression) and isinstance(
                    operand.value, (int, float)
                ):
                    return build_literal(
                        -operand.value
                        if isinstance(node.op, ast.USub)
                        else operand.value
                    )
                if isinstance(node.op, ast.USub):
                    return self.call(pydop.SUB, [build_literal(0), operand])
                return self.call(pydop.ADD, [build_literal(0), operand])
        raise ValueError(f"Unsupported expression {ast.unparse(node)!r}")


@cache
def tpch_plan_tables() -> dict[str, SimpleTableMetadata]:
    """
    Load the TPC-H tables used to type compact testing plans.

    Returns:
        Table metadata indexed by uppercase physical table name.
    """
    # Cache the repository's standard metadata rather than depending on a session.
    graph = parse_json_metadata_from_file(
        str(Path(__file__).parent / "test_metadata" / "sample_graphs.json"), "TPCH"
    )
    return {
        collection.table_path.rsplit(".", 1)[-1].upper(): collection
        for name in graph.get_collection_names()
        if isinstance(collection := graph.get_collection(name), SimpleTableMetadata)
    }


class RelationalPlanParser:
    """
    Build a relational tree from compact operator lines and their indentation.
    """

    def __init__(self, plan: str) -> None:
        """
        Record nonempty plan lines and their original positions.

        Args:
            `plan`: the indented compact relational plan.
        """
        # Keep source line numbers for errors while ignoring empty formatting lines.
        self.lines = [
            (number, len(line) - len(line.lstrip(" ")), line.strip())
            for number, line in enumerate(plan.splitlines(), 1)
            if line.strip()
        ]
        if any(
            "\t" in line[: len(line) - len(line.lstrip())] for line in plan.splitlines()
        ):
            raise ValueError("Plan indentation must use spaces, not tabs")
        self.position = 0

    def parse(self) -> RelationalNode:
        """
        Parse exactly one relational tree.

        Returns:
            The top node of the parsed plan.

        Raises:
            ValueError: if the input is empty or contains multiple top-level nodes.
        """
        # A complete parse must consume every nonempty source line.
        if not self.lines:
            raise ValueError("Relational plan is empty")
        result = self.node()
        if self.position != len(self.lines):
            raise ValueError(
                f"Line {self.lines[self.position][0]}: unexpected extra root"
            )
        return result

    def node(self) -> RelationalNode:
        """
        Parse the next operator and its indented descendants.

        Returns:
            The relational node after all its inputs have been constructed.

        Raises:
            ValueError: for invalid indentation or operator syntax.
        """
        number, indent, text = self.lines[self.position]
        self.position += 1
        children = []
        child_indent: int | None = None
        # Parse inputs first so the parent's expressions can resolve their schemas.
        while self.position < len(self.lines) and self.lines[self.position][1] > indent:
            next_indent = self.lines[self.position][1]
            if child_indent is None:
                child_indent = next_indent
            elif next_indent != child_indent:
                raise ValueError(
                    f"Line {self.lines[self.position][0]}: inconsistent sibling indentation"
                )
            children.append(self.node())
        # Attach the original operator line to syntax and type-inference failures.
        try:
            return self.build(text, children)
        except (ValueError, SyntaxError, PyDoughQDAGException) as error:
            raise ValueError(f"Line {number} ({text}): {error}") from error

    def build(self, text: str, inputs: list[RelationalNode]) -> RelationalNode:
        """
        Dispatch one operator line to its relational node constructor.

        Args:
            `text`: the compact operator line without indentation.
            `inputs`: the already parsed input nodes.

        Returns:
            The constructed relational node.

        Raises:
            ValueError: for unknown operators or incorrect input/argument counts.
        """
        # Validate the outer syntax before interpreting operator-specific arguments.
        match = re.fullmatch(r"([A-Z]+)\s*([\[(].*)", text)
        if match is None:
            raise ValueError("Expected NODE(...) or NODE[...]")
        kind, group = match.groups()
        args = _compact_split(_compact_contents(group, group[0]))
        arities = {
            "ROOT": (0, 3, 1),
            "PROJECT": (0, 1, 1),
            "FILTER": (1, 2, 1),
            "LIMIT": (1, 3, 1),
            "AGGREGATE": (2, 2, 1),
            "SCAN": (1, 2, 0),
            "JOIN": (4, 5, 2),
            "EMPTYSINGLETON": (0, 0, 0),
            "EXPLODE": (6, 8, 1),
        }
        if kind not in arities:
            raise ValueError(f"Unsupported relational operator {kind!r}")
        minimum, maximum, n_inputs = arities[kind]
        if len(inputs) != n_inputs:
            raise ValueError(f"{kind} requires {n_inputs} inputs, got {len(inputs)}")
        if not minimum <= len(args) <= maximum:
            raise ValueError(
                f"{kind} requires {minimum}..{maximum} arguments, got {len(args)}"
            )
        # Keep each node family's schema and argument handling together.
        expressions = PlanExpressions(inputs)
        match kind:
            case "EMPTYSINGLETON":
                return EmptySingleton()
            case "SCAN":
                return self.build_scan(args)
            case "JOIN":
                return self.build_join(args, inputs, expressions)
            case "AGGREGATE":
                keys, columns = (
                    expressions.columns(args[0]),
                    expressions.columns(args[1]),
                )
                aggregations: dict[str, CallExpression] = {}
                # Aggregations must be calls, not arbitrary expressions containing calls.
                for name, expr in columns.items():
                    if not isinstance(expr, CallExpression) or not expr.is_aggregation:
                        raise ValueError(f"Expected an aggregation call for {name!r}")
                    aggregations[name] = expr
                if keys.keys() & aggregations.keys():
                    raise ValueError("Keys and aggregations must have distinct names")
                return Aggregate(inputs[0], keys, aggregations)
            case "EXPLODE":
                return self.build_explode(args, inputs[0], expressions)
            case "ROOT" | "PROJECT" | "FILTER" | "LIMIT":
                return self.build_unary(kind, args, inputs[0], expressions)
            case _:
                raise ValueError(f"Unsupported relational operator {kind!r}")

    def build_scan(self, args: list[str]) -> Scan:
        """
        Build a TPC-H scan with column types and uniqueness from metadata.

        Args:
            `args`: the table name and optional column-name set.

        Returns:
            The typed scan with the table's unique column combinations.
        """
        # Resolve the physical table and expose only its scalar table columns.
        table = tpch_plan_tables().get(args[0].upper().removeprefix("TPCH."))
        if table is None:
            raise ValueError(f"Unknown TPC-H table {args[0]!r}")
        properties = {
            prop.column_name: prop
            for prop in table.properties.values()
            if isinstance(prop, TableColumnMetadata)
        }
        names = (
            _compact_split(_compact_contents(args[1], "{"))
            if len(args) == 2
            else list(properties)
        )
        if len(set(names)) != len(names) or any(
            name not in properties for name in names
        ):
            raise ValueError(f"Invalid or duplicate SCAN columns {names!r}")

        # Optimization passes need physical uniqueness information as well as types.
        unique_sets = {
            frozenset(
                prop.column_name
                for name in ([unique] if isinstance(unique, str) else unique)
                if isinstance(prop := table.get_property(name), TableColumnMetadata)
            )
            for unique in table.unique_properties
        }
        return Scan(
            table.table_path,
            {name: ColumnReference(name, properties[name].data_type) for name in names},
            unique_sets,
        )

    def build_join(
        self,
        args: list[str],
        inputs: list[RelationalNode],
        expressions: PlanExpressions,
    ) -> Join:
        """
        Build a join and resolve its side-qualified output columns.

        Args:
            `args`: the condition, kind, cardinalities, and optional output mapping.
            `inputs`: the left and right relational inputs.
            `expressions`: the resolver for both input schemas.

        Returns:
            The join with typed condition and outputs.
        """
        # Expand the compact cardinality abbreviations using the enum names.
        try:
            join_type = JoinType[args[1]]
            cardinalities = {
                "".join(word[0] for word in cardinality.name.split("_")): cardinality
                for cardinality in JoinCardinality
            }
            cardinality, reverse = cardinalities[args[2]], cardinalities[args[3]]
        except KeyError as error:
            raise ValueError(f"Invalid join kind or cardinality: {error}") from error

        # SEMI/ANTI joins expose only the left side, even when both inputs share names.
        left_only = join_type in (JoinType.SEMI, JoinType.ANTI)
        if len(args) == 5:
            columns = expressions.columns(args[4])
        elif left_only:
            columns = {
                name: expressions.reference(name, 0) for name in inputs[0].columns
            }
        else:
            columns = expressions.columns(None)
        if left_only:
            finder = ColumnReferenceFinder()
            for expr in columns.values():
                expr.accept(finder)
            if any(ref.input_name == "t1" for ref in finder.get_column_references()):
                raise ValueError("SEMI/ANTI joins may only output left input columns")

        # Conditions use both schemas regardless of which columns the join outputs.
        condition = expressions.parse(args[0])
        if not isinstance(condition.data_type, BooleanType):
            raise ValueError("JOIN condition must be boolean")
        return Join(inputs, condition, join_type, columns, cardinality, reverse)

    def build_explode(
        self, args: list[str], input_node: RelationalNode, expressions: PlanExpressions
    ) -> Explode:
        """
        Build a string or array explode with its positional specification.

        Args:
            `args`: the explode data, output names, options, and optional columns.
            `input_node`: the input relational node.
            `expressions`: the input schema's expression resolver.

        Returns:
            The explode node including the generated value/index columns.
        """
        # Only the string version consumes a delimiter argument.
        version = parse_literal_value(ast.parse(args[3], mode="eval").body)
        match version:
            case "string":
                column_index = 7
                delimiter = parse_literal_value(ast.parse(args[4], mode="eval").body)
                if not isinstance(delimiter, str):
                    raise ValueError("Invalid EXPLODE delimiter or boolean flags")
            case "array":
                column_index = 6
                delimiter = None
            case _:
                raise ValueError("EXPLODE version must be 'string' or 'array'")
        if len(args) not in (column_index, column_index + 1):
            raise ValueError("EXPLODE delimiter is required only for string version")

        # Validate generated column names and boolean flags before building the spec.
        value_name = args[1]
        index_name = None if args[2].lower() in ("null", "none") else args[2]
        if not re.fullmatch(r"[A-Za-z_]\w*", value_name) or (
            index_name is not None and not re.fullmatch(r"[A-Za-z_]\w*", index_name)
        ):
            raise ValueError("EXPLODE value/index names must be identifiers")
        filtering = parse_literal_value(
            ast.parse(args[column_index - 2], mode="eval").body
        )
        distinct = parse_literal_value(
            ast.parse(args[column_index - 1], mode="eval").body
        )
        if not isinstance(filtering, bool) or not isinstance(distinct, bool):
            raise ValueError("Invalid EXPLODE delimiter or boolean flags")
        spec = ExplodeSpec(
            value_name, index_name, version, delimiter, filtering, distinct
        )
        return Explode(
            input_node,
            expressions.parse(args[0]),
            spec,
            expressions.columns(
                args[column_index] if len(args) > column_index else None
            ),
        )

    def build_unary(
        self,
        kind: str,
        args: list[str],
        input_node: RelationalNode,
        expressions: PlanExpressions,
    ) -> RelationalNode:
        """
        Build a root, project, filter, or limit with an optional column mapping.

        Args:
            `kind`: the compact operator name.
            `args`: the operator's positional arguments.
            `input_node`: the input relational node.
            `expressions`: the input schema's expression resolver.

        Returns:
            The constructed unary relational node.
        """
        # Detect optional column mappings by their braces rather than argument count.
        remaining = args[1:] if kind in ("FILTER", "LIMIT") else args[:]
        columns = expressions.columns(
            remaining.pop(0) if remaining and remaining[0].startswith("{") else None
        )
        match kind:
            case "PROJECT":
                if remaining:
                    raise ValueError("PROJECT expects a column mapping")
                return Project(input_node, columns)
            case "FILTER":
                if remaining:
                    raise ValueError("FILTER expects an optional column mapping")
                condition = expressions.parse(args[0])
                if not isinstance(condition.data_type, BooleanType):
                    raise ValueError("FILTER condition must be boolean")
                return Filter(input_node, condition, columns)

        # ROOT and LIMIT share ordering syntax but place their row cap differently.
        orderings = (
            expressions.orderings(remaining.pop(0))
            if remaining and remaining[0].startswith("[")
            else []
        )
        match kind:
            case "LIMIT":
                limit_text = args[0]
            case "ROOT":
                limit_text = remaining.pop(0) if remaining else "None"
            case _:
                raise ValueError(f"Unsupported unary operator {kind!r}")
        if remaining:
            raise ValueError(f"Unexpected {kind} arguments {remaining!r}")
        limit = None
        if limit_text.lower() not in ("none", "null"):
            value = parse_literal_value(ast.parse(limit_text, mode="eval").body)
            if type(value) is not int or value < 0:
                raise ValueError("Row limit must be a nonnegative integer")
            limit = build_literal(value)
        match kind:
            case "LIMIT":
                if limit is None:
                    raise ValueError("LIMIT requires an integer row limit")
                return Limit(input_node, limit, columns, orderings)
            case "ROOT":
                return RelationalRoot(
                    input_node, list(columns.items()), orderings, limit
                )
            case _:
                raise ValueError(f"Unsupported unary operator {kind!r}")


def run_specified_optimizations(
    rel: RelationalNode, optimizations: list[str], session: PyDoughSession
) -> RelationalNode:
    """
    Apply the named optimizations in order, allowing repeated passes.

    Args:
        `rel`: the relational tree to optimize.
        `optimizations`: the ordered optimization names.
        `session`: the session providing optimizer configuration.

    Returns:
        The transformed relational tree.

    Raises:
        ValueError: if an optimization name is unknown.
    """
    # Each pass consumes the previous pass's output; simplification mutates it in place.
    for optimization in optimizations:
        match optimization:
            case "Agg Split":
                rel = split_partial_aggregates(rel, session)
            case "Prune Columns" | "Prune Columns Strict":
                assert isinstance(rel, RelationalRoot)
                rel = ColumnPruner().prune_unused_columns(
                    rel,
                    keep_condition_columns=(optimization == "Prune Columns"),
                )
            case "Projection Pullup":
                rel = pullup_projections(rel)
            case "Substitute Join Keys":
                rel = join_key_substitution(rel)
            case "Bubble Column Names":
                assert isinstance(rel, RelationalRoot)
                rel = bubble_column_names(rel)
            case "Filter Pushdown":
                rel = push_filters(rel, session)
            case "Merge Projects" | "Merge Projects Deep":
                rel = merge_projects(
                    rel, push_into_joins=(optimization == "Merge Projects Deep")
                )
            case "Agg Removal":
                assert isinstance(rel, RelationalRoot)
                rel = remove_redundant_aggs(rel)
            case "Transpose Join Aggregates":
                assert isinstance(rel, RelationalRoot)
                rel = pull_aggregates_above_joins(rel)
            case "Simplify":
                simplify_expressions(rel, session)
            case _:
                raise ValueError(f"Unknown optimization: {optimization}")
    return rel
