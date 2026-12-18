"""
Utilities used by PyDough test files, such as the TestInfo classes used to
build QDAG nodes for unit tests.
"""

import sys
from types import NoneType

from dateutil import parser  # type: ignore[import-untyped]

__all__ = [
    "AstNodeTestInfo",
    "BackReferenceExpressionInfo",
    "CalculateInfo",
    "ChildReferenceExpressionInfo",
    "ColumnInfo",
    "FunctionInfo",
    "LiteralInfo",
    "OrderInfo",
    "PartitionInfo",
    "ReferenceInfo",
    "SingularInfo",
    "SubCollectionInfo",
    "TableCollectionInfo",
    "TopKInfo",
    "WhereInfo",
    "extract_batch_requests_from_logs",
    "get_day_of_week",
    "get_start_of_week",
    "graph_fetcher",
    "map_over_dict_values",
    "temp_env_override",
]

import datetime
import os
import re
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import numpy as np
import pandas as pd
import pytest

import pydough
import pydough.pydough_operators as pydop
from pydough import init_pydough_context, to_df, to_sql, to_table
from pydough.configs import DayOfWeek, PyDoughConfigs, PyDoughSession
from pydough.conversion import convert_ast_to_relational
from pydough.database_connectors import DatabaseContext, DatabaseDialect
from pydough.errors import PyDoughTestingException
from pydough.evaluation.evaluate_unqualified import _load_column_selection
from pydough.mask_server import MaskServerInfo
from pydough.metadata import GraphMetadata
from pydough.pydough_operators import get_operator_by_name
from pydough.qdag import (
    AstNodeBuilder,
    ChildOperatorChildAccess,
    ChildReferenceExpression,
    CollationExpression,
    PyDoughCollectionQDAG,
    PyDoughExpressionQDAG,
    PyDoughQDAG,
    Singular,
)
from pydough.relational import (
    ColumnReference,
    ExpressionSortInfo,
    LiteralExpression,
    RelationalExpression,
    RelationalRoot,
    Scan,
)
from pydough.types import PyDoughType, UnknownType
from pydough.unqualified import (
    UnqualifiedNode,
    qualify_node,
)

# Type alias for a function that takes in a string and generates metadata
# for a graph based on it.
graph_fetcher = Callable[[str], GraphMetadata]


@contextmanager
def temp_env_override(env_vars: dict[str, str | None]):
    """Update the current environment variables with key-value pairs provided
    in a dictionary and then restore it after.

    Args
        env_vars (dict(str, str or None)): A dictionary of environment variables to set.
            A value of None indicates a variable should be removed.
    """

    def update_env_vars(env_vars):
        old_env_vars: dict[str, str | None] = {}
        for k, v in env_vars.items():
            if k in os.environ:
                old_env_vars[k] = os.environ[k]
            else:
                old_env_vars[k] = None

            if v is None:
                if k in os.environ:
                    del os.environ[k]
            else:
                os.environ[k] = v
        return old_env_vars

    old_env = {}
    try:
        old_env = update_env_vars(env_vars)
        yield
    finally:
        update_env_vars(old_env)


def map_over_dict_values(
    dictionary: dict[Any, Any], func: Callable[[Any], Any]
) -> dict[Any, Any]:
    """
    Applies a lambda function to the values of a dictionary, returning a
    new dictionary with the transformation applied.

    Args:
        `dictionary`: The input dictionary whose values are to be transformed.
        `func`: The lambda to call that transforms each value in `dictionary`.

    Returns:
        The transformed dictionary, with the same keys as `dictionary`.
    """
    return {key: func(val) for key, val in dictionary.items()}


class AstNodeTestInfo(ABC):
    """
    Base class used in tests to specify information about a QDAG node
    before it can be created, e.g. describing column properties or
    function calls by name before a builder can be used to create them.
    """

    @abstractmethod
    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        """
        Uses a passed-in QDAG node builder to construct the node.

        Args:
            `builder`: the builder that should be used to create the QDAG
            objects.
            `context`: an optional collection QDAG used as the context within
            which the QDAG is created.
            `children_contexts`: an optional list of collection QDAGs of
            child nodes of a CALCULATE that are accessible for
            ChildReferenceExpression usage.

        Returns:
            The new instance of the QDAG object.
        """

    def __repr__(self):
        return self.to_string()

    @abstractmethod
    def to_string(self) -> str:
        """
        String representation of the TestInfo before it is built into a QDAG node.
        """


class LiteralInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a PyDough literal. Contains the
    following fields:
    - `value`: the object stored in the literal
    - `data_type`: the PyDough type of the literal
    """

    def __init__(self, value: object, data_type: PyDoughType):
        self.value: object = value
        self.data_type: PyDoughType = data_type

    def to_string(self) -> str:
        return f"Literal[{self.value!r}]"

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        return builder.build_literal(self.value, self.data_type)


class ColumnInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a table column. Contains the
    following fields:
    - `collection_name`: the name of the collection for the table.
    - `property_name`: the name of the collection property for the column.
    """

    def __init__(self, collection_name: str, property_name: str):
        self.collection_name: str = collection_name
        self.property_name: str = property_name

    def to_string(self) -> str:
        return f"Column[{self.collection_name}.{self.property_name}]"

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        return builder.build_column(self.collection_name, self.property_name)


class FunctionInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a function call. Contains the
    following fields:
    - `function_name`: the name of PyDough operator to be invoked.
    - `args_info`: a list of TestInfo objects used to build the arguments.
    """

    def __init__(self, function_name: str, args_info: list[AstNodeTestInfo]):
        self.function_name: str = function_name
        self.args_info: list[AstNodeTestInfo] = args_info

    def to_string(self) -> str:
        arg_strings: list[str] = [arg.to_string() for arg in self.args_info]
        return f"Call[{self.function_name} on ({', '.join(arg_strings)})]"

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        args: list[PyDoughQDAG] = [
            info.build(builder, context, children_contexts) for info in self.args_info
        ]
        operator = get_operator_by_name(self.function_name)
        return builder.build_expression_function_call(operator, args)


class WindowInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a window call. Contains the
    following fields:
    - `function_name`: the name of the window function to be invoked.
    - `collation`: a list of TestInfo objects used to build the collation
        arguments (passed in via *args).
    - `levels`: the number of levels upward to reference (passed in via
        kwargs).
    - `kwargs`: any additional keyword arguments to the window function call.
    """

    def __init__(self, name: str, *args, **kwargs):
        self.name: str = name
        self.collation: tuple[tuple[AstNodeTestInfo, bool, bool]] = args
        self.levels: int | None = None
        if "levels" in kwargs:
            self.levels = kwargs.pop("levels")
        self.kwargs: dict[str, object] = kwargs

    def to_string(self) -> str:
        collation_strings: list[str] = []
        for info, asc, na_last in self.collation:
            suffix = "ASC" if asc else "DESC"
            kwarg = "'last'" if na_last else "'first'"
            collation_strings.append(f"({info.to_string()}).{suffix}(na_pos={kwarg})")
        kwargs_str: str = ""
        for kwarg, val in self.kwargs.items():
            kwargs_str += f", {kwarg}={val!r}"
        match self.name:
            case "RANKING":
                return f"{self.name}(by=({', '.join(collation_strings)}), levels={self.levels}{kwargs_str})"
            case _:
                raise PyDoughTestingException(
                    f"Unsupported window function {self.name}"
                )

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        assert context is not None, (
            "Cannot call .build() on RankingInfo without providing a context"
        )
        collation_args: list[CollationExpression] = []
        for arg in self.collation:
            expr = arg[0].build(builder, context, children_contexts)
            assert isinstance(expr, PyDoughExpressionQDAG)
            collation_args.append(CollationExpression(expr, arg[1], arg[2]))
        match self.name:
            case "RANKING":
                return builder.build_window_call(
                    pydop.RANKING,
                    [],
                    collation_args,
                    self.levels,
                    self.kwargs,
                )
            case _:
                raise PyDoughTestingException(
                    f"Unsupported window function {self.name}"
                )


class ReferenceInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a reference. Contains the
    following fields:
    - `name`: the name of the term being referenced from the preceding context.
    """

    def __init__(self, name: str):
        self.name: str = name

    def to_string(self) -> str:
        return f"Reference[{self.name}]"

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        assert context is not None, (
            "Cannot call .build() on ReferenceInfo without providing a context"
        )
        typ: PyDoughType = context.get_expr(self.name).pydough_type
        return builder.build_reference(context, self.name, typ)


class BackReferenceExpressionInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a back reference expression.
    Contains the following fields:
    - `name`: the name of the term being referenced.
    - `levels`: the number of levels upward to reference.
    """

    def __init__(self, name: str, levels: int):
        self.name: str = name
        self.levels: int = levels

    def to_string(self) -> str:
        return f"BackReferenceExpression[{self.levels}:{self.name}]"

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        assert context is not None, (
            "Cannot call .build() on BackReferenceExpressionInfo without providing a context"
        )
        return builder.build_back_reference_expression(context, self.name, self.levels)


class ChildReferenceExpressionInfo(AstNodeTestInfo):
    """
    TestInfo implementation class to build a child reference expression.
    Contains the following fields:
    - `name`: the name of the term being referenced.
    - `child_idx`: the index of the child being referenced.
    """

    def __init__(self, name: str, child_idx: int):
        self.name: str = name
        self.child_idx: int = child_idx

    def to_string(self) -> str:
        return f"${self.child_idx}.{self.name}"

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughQDAG:
        assert children_contexts is not None, (
            "Cannot call .build() on ChildReferenceExpressionInfo without providing a list of child contexts"
        )
        return builder.build_child_reference_expression(
            children_contexts, self.child_idx, self.name
        )


class CollectionTestInfo(AstNodeTestInfo):
    """
    Abstract base class for TestInfo implementations that build collections.
    Each implementation the following additional features:
    - `successor`: the TestInfo for a collection node that is to be built using
      the collection node built by this builder as its parent/preceding context.
    - Can use the `**` operator to pipeline collection infos into one another.
    - `build` is already implemented and automatically pipelines into the next
      collection test info. Instead, each implementation class must implement
      a `local_build` method that works like the regular `build`.
    - `to_string` is already implemented and automatically concatenated with
      the next collection test info. Instead, each implementation class must
      implement a `local_string` method that works like the regular `to_string`.
    """

    def __init__(self):
        self.successor: CollectionTestInfo | None = None

    def __pow__(self, other):
        """
        Specifies that `other` is the successor of `self`, meaning that when
        `self.succeed` is called, it uses `self` as the predecessor/parent
        when building `other`.
        """
        assert isinstance(other, CollectionTestInfo), (
            f"can only use ** for pipelining collection info when the right hand side is a collection info, not {other.__class__.__name__}"
        )
        self.successor = other
        return self

    @abstractmethod
    def local_string(self) -> str:
        """
        String representation of the TestInfo before it is built into a QDAG node.
        """

    def to_string(self) -> str:
        local_result: str = self.local_string()
        if self.successor is None:
            return local_result
        return f"{local_result} -> {self.successor.to_string()}"

    @abstractmethod
    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        """
        Uses a passed-in QDAG node builder to construct the collection node.

        Args:
            `builder`: the builder that should be used to create the QDAG
            objects.
            `context`: an optional collection QDAG used as the context within
            which the QDAG is created.
            `children_contexts`: an optional list of collection QDAG of child
            nodes of a CALCULATE that are accessible for
            ChildReferenceExpression usage.

        Returns:
            The new instance of the collection QDAG object.
        """

    def build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        local_result: PyDoughCollectionQDAG = self.local_build(
            builder, context, children_contexts
        )
        if self.successor is None:
            return local_result
        return self.successor.build(builder, local_result, children_contexts)


class TableCollectionInfo(CollectionTestInfo):
    """
    CollectionTestInfo implementation class to build a table collection.
    Contains the following fields:
    - `name`: the name of the table collection within the graph.
    """

    def __init__(self, name: str):
        super().__init__()
        self.name: str = name

    def local_string(self) -> str:
        return f"Table[{self.name}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            context = builder.build_global_context()
        return builder.build_child_access(self.name, context)


class SubCollectionInfo(TableCollectionInfo):
    """
    CollectionTestInfo implementation class to create a subcollection access,
    either as a direct subcollection or via a compound relationship. Contains
    the following fields:
    - `name`: the name of the subcollection property within the collection.

    NOTE: must provide a `context` when building.
    """

    def local_string(self) -> str:
        return f"SubCollection[{self.name}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        assert context is not None, (
            "Cannot call .build() on ReferenceInfo without providing a context"
        )
        return builder.build_child_access(self.name, context)


class ChildOperatorChildAccessInfo(CollectionTestInfo):
    """
    CollectionTestInfo implementation class that wraps around a subcollection
    info within a CALCULATE context. Contains the following fields:
    - `child_info`: the collection info for the child subcollection.

    NOTE: must provide a `context` when building.
    """

    def __init__(self, child_info: CollectionTestInfo):
        self.child_info: CollectionTestInfo = child_info
        self.successor = child_info.successor

    def local_string(self) -> str:
        return f"ChildSubCollection[{self.child_info!r}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        assert context is not None, (
            "Cannot call .build() on ReferenceInfo without providing a context"
        )
        access: PyDoughCollectionQDAG = self.child_info.local_build(
            builder, context, children_contexts
        )
        return ChildOperatorChildAccess(access)


class ChildReferenceCollectionInfo(CollectionTestInfo):
    """
    CollectionTestInfo implementation class to build a reference to a
    child collection. Contains the following fields:
    - `idx`: the index of the child collection being referenced.

    NOTE: must provide a `context` when building.
    """

    def __init__(self, idx: int):
        super().__init__()
        self.idx: int = idx

    def local_string(self) -> str:
        return f"ChildReferenceCollection[{self.idx}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        assert context is not None, (
            "Cannot call .build() on ChildReferenceCollection without providing a context"
        )
        assert children_contexts is not None, (
            "Cannot call .build() on ChildReferenceCollection without providing a list of child contexts"
        )
        return builder.build_child_reference_collection(
            context, children_contexts, self.idx
        )


class ChildOperatorInfo(CollectionTestInfo):
    """
    Base class for types of CollectionTestInfo that have child nodes, such as
    CALCULATE or WHERE.  Contains the following fields:
    - `children_info`: a list of CollectionTestInfo objects that will be used
       to build the child contexts.
    """

    def __init__(self, children: list[CollectionTestInfo]):
        super().__init__()
        self.children_info: list[CollectionTestInfo] = children

    def child_strings(self) -> str:
        """
        Returns the string representations of all the children in a way that
        can be easily used in each `local_string` implementation.
        """
        child_strings: list[str] = []
        for idx, child in enumerate(self.children_info):
            child_strings.append(f"${idx}: {child.to_string()}")
        if len(self.children_info) == 0:
            return ""
        return "\n" + "\n".join(child_strings) + "\n"

    def build_children(
        self, builder: AstNodeBuilder, context: PyDoughCollectionQDAG | None = None
    ) -> list[PyDoughCollectionQDAG]:
        """
        Builds all of the child infos into the children of the operator.

        Args:
            `builder`: the builder that should be used to create the QDAG
            objects.
            `context`: an optional collection QDAG used as the context within
            which the QDAG is created.

        Returns:
            The list of built child collections.
        """
        children: list[PyDoughCollectionQDAG] = []
        for idx, child_info in enumerate(self.children_info):
            child = ChildOperatorChildAccessInfo(child_info).build(builder, context)
            assert isinstance(child, PyDoughCollectionQDAG)
            children.append(child)
        return children


class CalculateInfo(ChildOperatorInfo):
    """
    CollectionTestInfo implementation class to build a CALCULATE node.
    Contains the following fields:
    - `children_info`: a list of CollectionTestInfo objects that will be used
       to build the child contexts.
    - `args`: a list tuples containing a field name and a test info to derive
       an expression in the CALCULATE. Passed in via keyword arguments to the
       constructor, where the argument names are the field names and the
       argument values are the expression infos.
    """

    def __init__(self, children: list[CollectionTestInfo], **kwargs):
        super().__init__(children)
        self.args: list[tuple[str, AstNodeTestInfo]] = list(kwargs.items())

    def local_string(self) -> str:
        args_strings: list[str] = [
            f"{name}={arg.to_string()}" for name, arg in self.args
        ]
        return f"Calculate[{self.child_strings()}{', '.join(args_strings)}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            context = builder.build_global_context()
        children: list[PyDoughCollectionQDAG] = self.build_children(
            builder,
            context,
        )
        args: list[tuple[str, PyDoughExpressionQDAG]] = []
        for name, info in self.args:
            expr = info.build(builder, context, children)
            assert isinstance(expr, PyDoughExpressionQDAG)
            args.append((name, expr))
        return builder.build_calculate(context, children, args)


class WhereInfo(ChildOperatorInfo):
    """
    CollectionTestInfo implementation class to build a WHERE clause.
    Contains the following fields:
    - `condition`: a test info describing the predicate for the WHERE clause.

    NOTE: must provide a `context` when building.
    """

    def __init__(self, children: list[CollectionTestInfo], condition: AstNodeTestInfo):
        super().__init__(children)
        self.condition: AstNodeTestInfo = condition

    def local_string(self) -> str:
        return f"WHERE[{self.child_strings()}{self.condition.to_string()}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            raise PyDoughTestingException(
                "Must provide a context when building a WHERE clause."
            )
        children: list[PyDoughCollectionQDAG] = self.build_children(builder, context)
        cond = self.condition.build(builder, context, children)
        assert isinstance(cond, PyDoughExpressionQDAG)
        return builder.build_where(context, children, cond)


class SingularInfo(ChildOperatorInfo):
    """
    CollectionTestInfo implementation class to build a SINGULAR clause.
    Contains the following fields:
    - `condition`: a test info describing the predicate for the WHERE clause.

    NOTE: must provide a `context` when building.
    """

    def __init__(
        self,
    ):
        super().__init__([])

    def local_string(self) -> str:
        return f"SINGULAR[{self.child_strings()}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            raise PyDoughTestingException(
                "Must provide a context when building a Singular clause."
            )
        raw_singular: Singular = builder.build_singular(context)
        return raw_singular


class OrderInfo(ChildOperatorInfo):
    """
    CollectionTestInfo implementation class to build a ORDERBEY clause.
    Contains the following fields:
    - `collations`: a list of tuples in the form `(test_info, asc, na_last)`
      ordering keys for the ORDER BY clause. Passed in via variadic arguments.

    NOTE: must provide a `context` when building.
    """

    def __init__(
        self,
        children: list[CollectionTestInfo],
        *args,
    ):
        super().__init__(children)
        self.collation: tuple[tuple[AstNodeTestInfo, bool, bool]] = args

    def local_string(self) -> str:
        collation_strings: list[str] = []
        for info, asc, na_last in self.collation:
            suffix = "ASC" if asc else "DESC"
            kwarg = "'last'" if na_last else "'first'"
            collation_strings.append(f"({info.to_string()}).{suffix}(na_pos={kwarg})")
        return f"OrderBy[{self.child_strings()}{', '.join(collation_strings)}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            raise PyDoughTestingException(
                "Must provide context and children_contexts when building an ORDER BY clause."
            )
        children: list[PyDoughCollectionQDAG] = self.build_children(builder, context)
        collation: list[CollationExpression] = []
        for info, asc, na_last in self.collation:
            expr = info.build(builder, context, children)
            assert isinstance(expr, PyDoughExpressionQDAG)
            collation.append(CollationExpression(expr, asc, na_last))
        return builder.build_order(context, children, collation)


class TopKInfo(ChildOperatorInfo):
    """
    CollectionTestInfo implementation class to build a TOP K clause.
    Contains the following fields:
    - `records_to_keep`: the `K` value in TOP K.
    - `collations`: a list of tuples in the form `(test_info, asc, na_last)`
      ordering keys for the ORDER BY clause. Passed in via variadic arguments.

    NOTE: must provide a `context` when building.
    """

    def __init__(
        self,
        children: list[CollectionTestInfo],
        records_to_keep: int,
        *args,
    ):
        super().__init__(children)
        self.records_to_keep: int = records_to_keep
        self.collation: tuple[tuple[AstNodeTestInfo, bool, bool]] = args

    def local_string(self) -> str:
        collation_strings: list[str] = []
        for info, asc, na_last in self.collation:
            suffix = "ASC" if asc else "DESC"
            kwarg = "'last'" if na_last else "'first'"
            collation_strings.append(f"({info.to_string()}).{suffix}(na_pos={kwarg})")
        return f"TopK[{self.child_strings()}{self.records_to_keep}, {', '.join(collation_strings)}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            raise PyDoughTestingException(
                "Must provide context and children_contexts when building a TOPK clause."
            )
        children: list[PyDoughCollectionQDAG] = self.build_children(builder, context)
        collation: list[CollationExpression] = []
        for info, asc, na_last in self.collation:
            expr = info.build(builder, context, children)
            assert isinstance(expr, PyDoughExpressionQDAG)
            collation.append(CollationExpression(expr, asc, na_last))
        return builder.build_top_k(context, children, self.records_to_keep, collation)


class PartitionInfo(ChildOperatorInfo):
    """
    CollectionTestInfo implementation class to build a PARTITION BY clause.
    Contains the following fields:
    - `child_name`: the name used to access the child.
    - `keys`: a list of test info for the keys to partition on.
    """

    def __init__(
        self,
        child: CollectionTestInfo,
        name: str,
        keys: list[AstNodeTestInfo],
    ):
        super().__init__([child])
        self.name: str = name
        self.keys: list[AstNodeTestInfo] = keys

    def local_string(self) -> str:
        key_strings_tup: tuple = tuple([key.to_string() for key in self.keys])
        return f"PartitionBy[{self.child_strings()}name={self.name!r}, by={key_strings_tup}]"

    def local_build(
        self,
        builder: AstNodeBuilder,
        context: PyDoughCollectionQDAG | None = None,
        children_contexts: list[PyDoughCollectionQDAG] | None = None,
    ) -> PyDoughCollectionQDAG:
        if context is None:
            context = builder.build_global_context()
        children: list[PyDoughCollectionQDAG] = self.build_children(builder, context)
        assert len(children) == 1
        keys: list[ChildReferenceExpression] = []
        for info in self.keys:
            expr = info.build(builder, context, children)
            assert isinstance(expr, ChildReferenceExpression)
            keys.append(expr)
        return builder.build_partition(context, children[0], self.name, keys)


def make_relational_column_reference(
    name: str, typ: PyDoughType | None = None, input_name: str | None = None
) -> ColumnReference:
    """
    Make a column reference given name and type. This is used
    for generating various relational nodes.

    Args:
        `name`: The name of the column in the input.
        `typ`: The PyDoughType of the column. Defaults to
            None.
        `input_name`: The name of the input node. This is
            used by Join to differentiate between the left and right.
            Defaults to None.

    Returns:
        The output column.
    """
    pydough_type = typ if typ is not None else UnknownType()
    return ColumnReference(name, pydough_type, input_name)


def make_relational_literal(value: Any, typ: PyDoughType | None = None):
    """
    Make a literal given value and type. This is used for
    generating various relational nodes.

    Args:
        `value`: The value of the literal.

    Returns:
        The output literal.
    """
    pydough_type = typ if typ is not None else UnknownType()
    return LiteralExpression(value, pydough_type)


def build_simple_scan() -> Scan:
    """
    Build a simple scan node for reuse in tests.

    Returns:
        The Scan node.
    """
    return Scan(
        "table",
        {
            "a": make_relational_column_reference("a"),
            "b": make_relational_column_reference("b"),
        },
    )


def make_relational_ordering(
    expr: RelationalExpression, ascending: bool = True, nulls_first: bool = True
):
    """
    Create an ordering as a function of a Relational column reference
    with the given ascending and nulls_first parameters.

    Args:
        `expr`: The expression used as a sorting key.
        `ascending`: Whether the ordering is ascending or descending.
        `nulls_first`: Whether the ordering places nulls first or last.

    Returns:
        The column ordering information.
    """
    return ExpressionSortInfo(expr, ascending, nulls_first)


def apply_table_name_prefix(pydough_code: str, prefix: str) -> str:
    """
    Apply a table name prefix to all to_table calls in a PyDough code string.
    This is used for cross-database writes (e.g., Snowflake writing to DEFOG
    database).

    For each ``pydough.to_table(...)`` call found, this inserts a
    ``write_path=`` keyword argument containing the fully-qualified SQL path
    (``prefix + name``). The ``name=`` argument is left unchanged so that
    PyDough can still resolve ``per='name'`` references using the short name.

    Args:
        pydough_code: The PyDough code string containing to_table calls.
        prefix: The prefix to prepend to table names (e.g.,
            ``"E2E_TESTS_DB.PUBLIC."``).

    Returns:
        The modified PyDough code string with ``write_path=`` injected into
        each ``pydough.to_table(...)`` call.
    """
    import re

    # Each entry: (name_end, quote, name) where name_end is one past the
    # closing quote of the name= value and quote is the quote character used.
    name_spans: list[tuple[int, str, str]] = []

    for call_m in re.finditer(r"pydough\.to_table\s*\(", pydough_code):
        pos = call_m.end()
        depth = 1
        in_str: str | None = None
        while pos < len(pydough_code) and depth > 0:
            ch = pydough_code[pos]
            if in_str:
                if ch == in_str:
                    in_str = None
            elif ch in ("'", '"'):
                in_str = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    break
            # At depth 1 (top-level args), check for name=<quote>...<quote>
            elif depth == 1 and pydough_code[pos : pos + 5] == "name=":
                j = pos + 5
                if j < len(pydough_code) and pydough_code[j] in ("'", '"'):
                    q = pydough_code[j]
                    k = pydough_code.find(q, j + 1)
                    if k != -1:
                        table_name = pydough_code[j + 1 : k]
                        name_spans.append((k + 1, q, table_name))
                        pos = k + 1
                        continue
            pos += 1

    # Insert write_path= after each name=... in reverse order to preserve
    # indices.
    result = pydough_code
    for name_end, quote, table_name in reversed(name_spans):
        insert = f", write_path={quote}{prefix}{table_name}{quote}"
        result = result[:name_end] + insert + result[name_end:]

    return result


def transform_and_exec_pydough(
    pydough_impl: Callable[..., UnqualifiedNode] | str,
    graph: GraphMetadata,
    kwargs: dict | None,
    session: PyDoughSession | None = None,
) -> UnqualifiedNode:
    """
    Obtains the unqualified node from a PyDough function by invoking the
    decorator to transform it (or evaluating the string if provided), then
    calling the transformed function.

    Args:
        `pydough_impl`: The PyDough function to be transformed and executed,
        or the string containing the PyDough code to be executed.
        `graph`: The metadata being used.
        `kwargs`: The keyword arguments to pass to the PyDough function, if
        any.
        `session`: An optional PyDoughSession to use during string execution.
        This allows functions like `pydough.to_table` to access database
        connections when called within string code.

    Returns:
        The unqualified node created by running the transformed version of
        `pydough_impl`.
    """
    kwargs = kwargs if kwargs is not None else {}
    if isinstance(pydough_impl, str):
        if session is None:
            session = kwargs.get("session", None)
        # If the pydough_impl is a string, parse it with pydough.from_string.
        # Pass either session or metadata, not both (session carries its own metadata).
        if session is not None:
            return pydough.from_string(
                pydough_impl, environment=kwargs, session=session
            )
        return pydough.from_string(pydough_impl, metadata=graph, environment=kwargs)
    else:
        # Otherwise, transform the function with the decorator and call it.

        # Temporarily set the active session so testing with functions
        # can resolve templates directly or with pydough.call_template api via
        # pydough.active_session.metadata, and so functions like
        # pydough.to_table can access session info during execution.
        old_session = pydough.active_session
        try:
            if session is not None:
                pydough.active_session = session
            else:
                pydough.active_session.metadata = graph
            return init_pydough_context(graph)(pydough_impl)(**kwargs)
        finally:
            if session is not None:
                pydough.active_session = old_session
            else:
                pydough.active_session.metadata = old_session.metadata


@dataclass
class PyDoughSQLComparisonTest:
    """
    The data packet encapsulating the information to run a PyDough e2e test
    that compares the result against a reference answer derived by executing a
    SQL query.
    """

    pydough_function: Callable[..., UnqualifiedNode]
    """
    Function that returns the PyDough code evaluated by the unit test.
    """

    graph_name: str
    """
    The graph that the PyDough code will use.
    """

    sql_function: Callable[[], str]
    """
    Function that returns the SQL code that should be executed on the database
    to derive the reference solution.
    """

    test_name: str
    """
    The name of the unit test
    """

    columns: dict[str, str] | list[str] | None = None
    """
    If provided, passed in as the columns argument to the `to_sql` or `to_df`
    function.
    """

    order_sensitive: bool = False
    """
    If False, the resulting data frames will be sorted so the order
    of the results is not taken into account
    """

    fix_column_names: bool = True
    """
    If True, ignore whatever column names are in the output and just use the
    same column names as in the reference solution.
    """

    fixed_today: pd.Timestamp | None = None
    """
    If set, ``pd.Timestamp.today`` is patched to return this value during
    SQL generation in ``test_defog_until_sql``. Use this for queries that
    call ``pd.Timestamp.today()`` internally (e.g. to build a date-range
    dataframe), so the generated SQL stays deterministic and the reference
    ``.sql`` files never go stale. The execution test (``test_defog_e2e``)
    is unaffected; it uses SQL-native ``DATE('now', ...)`` expressions.
    """

    def run_e2e_test(
        self,
        fetcher: graph_fetcher,
        database: DatabaseContext,
        config: PyDoughConfigs | None = None,
        reference_database: DatabaseContext | None = None,
        coerce_types: bool = False,
        rtol: float = 1.0e-5,
        atol: float = 1.0e-5,
    ):
        """
        Runs an end-to-end test using the data in the SQL comparison test,
        comparing the result of the PyDough code against the reference solution
        derived by executing the SQL query.

        Args:
            `fetcher`: The function that takes in the name of the graph used
            by the test and fetches the graph metadata.
            `database`: The database context to use for executing SQL.
            `config`: The PyDough configuration to use for the test, if any.
            `reference_database`: The database context to use for executing
                                the reference SQL.
            `coerce_types`: If True, coerces the types of the result and reference
            solution DataFrames to ensure compatibility.
        """
        # Obtain the graph and the unqualified node
        graph: GraphMetadata = fetcher(self.graph_name)
        # Create a session with the database so that functions like pydough.to_table
        # can access it when called within string code
        session = PyDoughSession()
        session.metadata = graph
        session.database = database
        if config is not None:
            session.config = config
        root: UnqualifiedNode = transform_and_exec_pydough(
            self.pydough_function, graph, None, session=session
        )

        # Obtain the DataFrame result from the PyDough code
        call_kwargs: dict = {"metadata": graph, "database": database}
        if config is not None:
            call_kwargs["config"] = config
        if self.columns is not None:
            call_kwargs["columns"] = self.columns
        result: pd.DataFrame = to_df(root, **call_kwargs, display_sql=True)

        # Obtain the reference solution by executing the refsol SQL query
        sql_text: str = self.sql_function()
        refsol: pd.DataFrame
        if reference_database is not None:
            refsol = reference_database.execute_query_df(sql_text)
        else:
            refsol = database.execute_query_df(sql_text)

        # If the query does not care about column names, update the answer to use
        # the column names in the refsol.
        if self.fix_column_names:
            assert len(result.columns) == len(refsol.columns)
            result.columns = refsol.columns

        # If the query is not order-sensitive, sort the DataFrames before comparison
        if not self.order_sensitive and len(result) > 1 and len(refsol) > 1:
            result = result.sort_values(by=list(result.columns)).reset_index(drop=True)
            refsol = refsol.sort_values(by=list(refsol.columns)).reset_index(drop=True)

        # Harmonize types between result and reference solution
        if coerce_types:
            for col_name in result.columns:
                result[col_name], refsol[col_name] = harmonize_types(
                    result[col_name], refsol[col_name]
                )

        # Perform the comparison between the result and the reference solution
        pd.testing.assert_frame_equal(
            result, refsol, rtol=rtol, atol=atol, check_dtype=not coerce_types
        )


@dataclass
class PyDoughPandasTest:
    """
    The data packet encapsulating the information to run a PyDough e2e test
    that compares the result against a reference answer derived by running
    a function that returns a Pandas DataFrame. The dataclass contains the
    following fields:
    - `pydough_function`: the function that returns the PyDough code evaluated
      by the unit test, or a string representing the PyDough code.
    - `graph_name`: the name of the graph that the PyDough code will use.
    - `pd_function`: the function that returns the Pandas DataFrame that should
      be used as the reference solution.
    - `test_name`: the name of the unit test.
    - `columns` (optional): if provided, passed in as the columns argument to
      the `to_sql` or `to_df` function.
    - `order_sensitive` (optional): if False, the resulting data frames will be
      sorted so the order of the results is not taken into account.
    - `fix_column_names` (optional): if True, ignore whatever column names are
      in the output and just use the same column names as in the reference
      solution.
    - `kwargs` (optional): additional keyword arguments to pass to the PyDough
      function, or to use as the environment when evaluating the PyDough code if
      it is provided as a string.
    - `extra_test_data` (optional): a dictionary of any additional data that
      should be used by the test to handle additional checks or logic.
    - `skip_relational`: (optional): if True, does not run the test as part of
       relational plan testing. Default is False.
    - `skip_sql`: (optional): if True, does not run the test as part of SQL
       testing. Default is False.
    - `fix_output_dialect`: (optional): update refsol to match Dialect behavior
    """

    pydough_function: Callable[..., UnqualifiedNode] | str
    """
    Function that returns the PyDough code evaluated by the unit test, or a
    string representing the PyDough code.
    """

    graph_name: str
    """
    The graph that the PyDough code will use.
    """

    pd_function: Callable[[], pd.DataFrame]
    """
    Function that returns the SQL code that should be executed on the database
    to derive the reference solution.
    """

    test_name: str
    """
    The name of the unit test
    """

    columns: dict[str, str] | list[str] | None = None
    """
    If provided, passed in as the columns argument to the `to_sql` or `to_df`
    function.
    """

    order_sensitive: bool = False
    """
    If False, the resulting data frames will be sorted so the order
    of the results is not taken into account
    """

    fix_column_names: bool = True
    """
    If True, ignore whatever column names are in the output and just use the
    same column names as in the reference solution.
    """

    kwargs: dict | None = None
    """
    Any additional keyword arguments to pass to the PyDough function when
    executing it. If None, no additional keyword arguments are passed.
    """

    extra_test_data: dict | None = None
    """
    A dictionary of any additional data that should be used by the test to
    handle additional checks or logic. For example, this could be used to store
    expected logging messages for tests that will verify the logging messages
    match certain values.
    """

    skip_relational: bool = False
    """
    If True, does not run the test as part of relational plan testing.
    """

    skip_sql: bool = False
    """
    If True, does not run the test as part of SQL testing.
    """

    skipped_dialects: set[str] | None = None
    """
    If provided, contains the names of all dialects to skip when running the
    test in SQL or E2E mode.
    """

    ignore_array_order: bool = False
    """
    If True, when comparing results, ignores order of elements within array
    columns.
    """

    fix_output_dialect: str = "sqlite"
    """
    Dialect name to update output
    """

    def run_relational_test(
        self,
        fetcher: graph_fetcher,
        file_path: str,
        update: bool,
        config: PyDoughConfigs | None = None,
        mask_server: MaskServerInfo | None = None,
    ) -> None:
        """
        Runs a test on the relational plan code generated by the PyDough code,
        comparing the generated relational plan against the expected SQL stored
        in the reference file.

        Args:
            `fetcher`: The function that takes in the name of the graph used
            by the test and fetches the graph metadata.
            `file_path`: The path to the file containing the expected SQL text.
            `update`: If True, updates the file with the generated relational
            plan text, otherwise compares the generated relational plan text
            against the expected relational plan text in the file.
            `config`: The PyDough configuration to use for the test, if any.
            `mask_server`: The mask server to use for the test, if any.
        """
        # Skip if indicated.
        if self.skip_relational:
            pytest.skip(f"Skipping relational plan test for {self.test_name}")

        # Obtain the graph and the unqualified node
        graph: GraphMetadata = fetcher(self.graph_name)
        root: UnqualifiedNode = transform_and_exec_pydough(
            self.pydough_function, graph, self.kwargs
        )

        # Run the PyDough code through the pipeline up until it is converted to
        # a relational plan.
        session: PyDoughSession = PyDoughSession()
        session.metadata = graph
        session.config = config if config is not None else pydough.active_session.config
        session.mask_server = mask_server
        qualified: PyDoughQDAG = qualify_node(root, session)
        assert isinstance(qualified, PyDoughCollectionQDAG), (
            "Expected qualified answer to be a collection, not an expression"
        )
        relational: RelationalRoot = convert_ast_to_relational(
            qualified, _load_column_selection({"columns": self.columns}), session
        )

        # Either update the reference solution, or compare the generated
        # relational plan text against it.
        if update:
            with open(file_path, "w") as f:
                f.write(relational.to_tree_string() + "\n")
        else:
            with open(file_path) as f:
                expected_relational_string: str = f.read()
            assert relational.to_tree_string() == expected_relational_string.strip(), (
                "Mismatch between tree string representation of relational node and expected Relational tree string"
            )

    def run_sql_test(
        self,
        fetcher: graph_fetcher,
        file_path: str,
        update: bool,
        database: DatabaseContext,
        config: PyDoughConfigs | None = None,
        mask_server: MaskServerInfo | None = None,
        max_rows: int | None = None,
        table_name_prefix: str = "",
    ) -> None:
        """
        Runs a test on the SQL code generated by the PyDough code,
        comparing the generated SQL against the expected SQL stored in
        the reference file.

        Args:
            `fetcher`: The function that takes in the name of the graph used
            by the test and fetches the graph metadata.
            `file_path`: The path to the file containing the expected SQL text.
            `update`: If True, updates the file with the generated SQL text,
            otherwise compares the generated SQL text against the expected SQL
            text in the file.
            `database`: The database context to determine what dialect of SQL
            to use when generating the SQL test.
            `config`: The PyDough configuration to use for the test, if any.
            `mask_server`: The mask server to use for the test, if any.
            `max_rows`: The maximum number of rows to return from the query.
            `table_name_prefix`: Prefix to prepend to table names in to_table calls.
                Used for Snowflake cross-database writes (e.g., "E2E_TESTS_DB.PUBLIC.").
        """
        # Skip if indicated.
        if self.skip_sql:
            pytest.skip(f"Skipping SQL text test for {self.test_name}")

        if (
            self.skipped_dialects is not None
            and database.dialect.name in self.skipped_dialects
        ):
            pytest.skip(
                f"Skipping SQL text test for {self.test_name} on {database.dialect.name} dialect"
            )

        # Obtain the graph and the unqualified node
        graph: GraphMetadata = fetcher(self.graph_name)

        # Apply table name prefix if provided (for cross-database writes like Snowflake)
        pydough_func = self.pydough_function
        if table_name_prefix and isinstance(pydough_func, str):
            pydough_func = apply_table_name_prefix(pydough_func, table_name_prefix)

        if "to_table" in file_path:
            # For to_table tests, we need to create a session and execute the
            # PyDough code to get the resulting table name, since the SQL text
            # generation needs to know the table name to generate the correct SQL.
            session = PyDoughSession()
            session.metadata = graph
            session.database = database
            if config is not None:
                session.config = config
            if mask_server is not None:
                session.mask_server = mask_server
            # Build kwargs with session without mutating self.kwargs (which is
            # shared across test runs via the fixture parameter object).
            exec_kwargs = {**(self.kwargs or {}), "session": session}
        else:
            exec_kwargs = self.kwargs or {}

        root: UnqualifiedNode = transform_and_exec_pydough(
            pydough_func, graph, exec_kwargs
        )

        # Convert the PyDough code to SQL text
        call_kwargs: dict = {
            "metadata": graph,
            "database": database,
            "max_rows": max_rows,
        }
        if config is not None:
            call_kwargs["config"] = config
        if self.columns is not None:
            call_kwargs["columns"] = self.columns
        if mask_server is not None:
            call_kwargs["mask_server"] = mask_server
        sql_text: str = to_sql(root, **call_kwargs)

        # Normalize the Python-version-specific Databricks schema name
        # (e.g. `to_table_py313`) to a fixed placeholder, so reference files
        # are not tied to the Python version used to generate them.
        sql_text = re.sub(r"to_table_py3\d\d", "to_table_pyXXX", sql_text)

        # Either update the reference solution, or compare the generated sql
        # text against it.
        if update:
            with open(file_path, "w") as f:
                f.write(sql_text + "\n")
        else:
            with open(file_path) as f:
                expected_sql_text: str = f.read()
            assert sql_text == expected_sql_text.strip(), (
                "Mismatch between SQL text produced expected SQL text"
            )

    def run_e2e_test(
        self,
        fetcher: graph_fetcher,
        database: DatabaseContext,
        config: PyDoughConfigs | None = None,
        display_sql: bool = False,
        coerce_types: bool = False,
        mask_server: MaskServerInfo | None = None,
        max_rows: int | None = None,
        rtol: float = 1.0e-5,
        atol: float = 1.0e-5,
        table_name_prefix: str = "",
    ):
        """
        Runs an end-to-end test using the data in the SQL comparison test,
        comparing the result of the PyDough code against the reference solution
        stored in pd_function.

        Args:
            `fetcher`: The function that takes in the name of the graph used
            by the test and fetches the graph metadata.
            `database`: The database context to use for executing SQL.
            `config`: The PyDough configuration to use for the test, if any.
            `display_sql`: If True, displays the SQL generated by PyDough.
            `coerce_types`: If True, coerces the types of the result and reference
            solution DataFrames to ensure compatibility.
            `max_rows`: The maximum number of rows to return from the query.
            `rtol`: The relative tolerance for numerical comparisons.
            `atol`: The absolute tolerance for numerical comparisons.
            `table_name_prefix`: Prefix to prepend to table names in to_table calls.
                Used for Snowflake cross-database writes (e.g., "E2E_TESTS_DB.PUBLIC.").
        """
        if (
            self.skipped_dialects is not None
            and database.dialect.name in self.skipped_dialects
        ):
            pytest.skip(
                f"Skipping E2E test for {self.test_name} on {database.dialect.name} dialect"
            )

        # Obtain the graph and the unqualified node
        graph: GraphMetadata = fetcher(self.graph_name)

        # Apply table name prefix if provided (for cross-database writes like Snowflake)
        pydough_func = self.pydough_function
        if table_name_prefix and isinstance(pydough_func, str):
            pydough_func = apply_table_name_prefix(pydough_func, table_name_prefix)

        # Create a session with the database so that functions like pydough.to_table
        # can access it when called within string code
        session = PyDoughSession()
        session.metadata = graph
        session.database = database
        if config is not None:
            session.config = config
        if mask_server is not None:
            session.mask_server = mask_server
        root: UnqualifiedNode = transform_and_exec_pydough(
            pydough_func, graph, self.kwargs, session=session
        )
        # Obtain the DataFrame result from the PyDough code
        call_kwargs: dict = {
            "metadata": graph,
            "database": database,
            "display_sql": display_sql,
            "max_rows": max_rows,
        }
        if config is not None:
            call_kwargs["config"] = config
        if self.columns is not None:
            call_kwargs["columns"] = self.columns
        if mask_server is not None:
            call_kwargs["mask_server"] = mask_server
        result: pd.DataFrame = to_df(root, **call_kwargs)
        # Extract the reference solution from the function
        refsol: pd.DataFrame = self.pd_function()

        # If the query does not care about column names, update the answer to use
        # the column names in the refsol.
        if self.fix_column_names:
            assert len(result.columns) == len(refsol.columns)
            result.columns = refsol.columns

        # FIXME:
        if self.fix_output_dialect == "snowflake":
            # Update column "q"
            # Start of Week in Snowflake is Monday
            if self.test_name == "smoke_b":
                refsol["q"] = [
                    "1994-06-06",
                    "1994-05-23",
                    "1998-02-16",
                    "1993-06-07",
                    "1992-10-19",
                ]

        # If the query is not order-sensitive, sort the DataFrames before
        # comparison.
        if not self.order_sensitive and len(result) > 1 and len(refsol) > 1:
            result = result.sort_values(by=list(result.columns)).reset_index(drop=True)
            refsol = refsol.sort_values(by=list(refsol.columns)).reset_index(drop=True)

        if coerce_types:
            for col_name in result.columns:
                result[col_name], refsol[col_name] = harmonize_types(
                    result[col_name], refsol[col_name]
                )

        # Internally sort any array columns so there is no ambiguity in ordering
        # within arrays caused by how different dialects group array values.
        if self.ignore_array_order and len(result) > 1 and len(refsol) > 1:
            for col in result.columns:
                result[col] = result[col].apply(
                    lambda x: (
                        sorted(x)
                        if isinstance(x, (list, np.ndarray))
                        or (hasattr(x, "__iter__") and not isinstance(x, str))
                        else x
                    )
                )
                refsol[col] = refsol[col].apply(
                    lambda x: (
                        sorted(x)
                        if isinstance(x, (list, np.ndarray))
                        or (hasattr(x, "__iter__") and not isinstance(x, str))
                        else x
                    )
                )

        # Perform the comparison between the result and the reference solution
        pd.testing.assert_frame_equal(
            result,
            refsol,
            check_dtype=(not coerce_types),
            check_exact=False,
            rtol=rtol,
            atol=atol,
        )

    def run_e2e_test_to_table(
        self,
        fetcher: graph_fetcher,
        database: DatabaseContext,
        as_view: bool = False,
        replace: bool = False,
        temp: bool = False,
        config: PyDoughConfigs | None = None,
        table_name_prefix: str = "",
    ) -> None:
        """
        Runs an end-to-end test using `to_table` to ensure DDL is generated correctly,
        comparing the result of the PyDough code against the reference solution.

        Args:
            `fetcher`: The function that takes in the name of the graph used
            by the test and fetches the graph metadata.
            `database`: The database context to use for executing SQL.
            `config`: The PyDough configuration to use for the test, if any.
            `table_name_prefix`: Prefix to prepend to table names.
                Used for Snowflake cross-database writes (e.g., "E2E_TESTS_DB.PUBLIC.").
        """
        # Obtain the graph and the unqualified node
        graph: GraphMetadata = fetcher(self.graph_name)
        root: UnqualifiedNode = transform_and_exec_pydough(
            self.pydough_function, graph, self.kwargs
        )
        # Include view, replace, temp options and Python version as part
        # of the table name to ensure uniqueness and avoid conflicts when
        # running tests in parallel (problem more likely to arise in CI)
        py_ver = f"py{sys.version_info.major}{sys.version_info.minor}"
        v = 1 if as_view else 0
        r = 1 if replace else 0
        t = 1 if temp else 0
        base_table_name = f"{self.test_name}_V{v}_R{r}_T{t}_{py_ver}"
        # Apply prefix for cross-database writes (e.g., Snowflake writing to DEFOG)
        table_name = f"{table_name_prefix}{base_table_name}"
        # Drop the created table/view from transform_and_exec_pydough
        # to be able to check to_table DDL generation logging.
        table_or_view = "VIEW" if as_view else "TABLE"
        cleanup_statement = f"DROP {table_or_view} IF EXISTS {table_name}"
        database.connection.execute_ddl(cleanup_statement)

        call_kwargs: dict = {"metadata": graph, "database": database}
        if config is not None:
            call_kwargs["config"] = config
        collection = to_table(
            root,
            name=table_name,
            as_view=as_view,
            replace=replace,
            temp=temp,
            display_sql=True,
            **call_kwargs,
        )
        # to_table returns an UnqualifiedGeneratedCollection wrapping a ViewGeneratedCollection
        from pydough.unqualified.unqualified_node import UnqualifiedGeneratedCollection
        from pydough.user_collections.view_collection import ViewGeneratedCollection

        assert isinstance(collection, UnqualifiedGeneratedCollection), (
            "to_table did not return an UnqualifiedGeneratedCollection as expected"
        )
        # Access the inner PyDoughUserGeneratedCollection to get columns
        inner_collection = collection._parcel[0]
        assert isinstance(inner_collection, ViewGeneratedCollection), (
            "to_table did not return a ViewGeneratedCollection as expected"
        )
        # Use sql_name (the actual created path) rather than table_name,
        # since dialects like Databricks may unqualify temp view names.
        verify_table_created_correctly(
            database, inner_collection.sql_name, inner_collection.columns
        )


@dataclass
class PyDoughMatchOutputTest:
    """
    Simplified variant of PyDoughPandasTest that takes in two PyDough
    queries and simply checks that their outputs are identical when using
    to_df.
    """

    pydough_function_a: Callable[..., UnqualifiedNode] | str
    """
    Function that returns the PyDough code evaluated by the unit test, or a
    string representing the PyDough code. This is the first PyDough code whose
    output will be compared.
    """

    pydough_function_b: Callable[..., UnqualifiedNode] | str
    """
    Function that returns the PyDough code evaluated by the unit test, or a
    string representing the PyDough code. This is the second PyDough code whose
    output will be compared.
    """

    graph_name: str
    """
    The graph that both snippets of PyDough code will use.
    """

    order_sensitive: bool = False
    """
    If False, the resulting data frames will be sorted so the order
    of the results is not taken into account
    """

    fix_column_names: bool = True
    """
    If True, ignore whatever column names are in the output and just use the
    same column names as in the reference solution.
    """

    def run_matching_output_test(
        self,
        fetcher: graph_fetcher,
        database: DatabaseContext,
        config: PyDoughConfigs | None = None,
        display_sql: bool = False,
        coerce_types: bool = False,
        max_rows: int | None = None,
        rtol: float = 1.0e-5,
        atol: float = 1.0e-5,
    ):
        """
        Runs an end-to-end test using the data in the matching output test,
        comparing the result of both PyDough code snippets against each other.

        Args:
            `fetcher`: The function that takes in the name of the graph used
            by the test and fetches the graph metadata.
            `database`: The database context to use for executing SQL.
            `config`: The PyDough configuration to use for the test, if any.
            `display_sql`: If True, displays the SQL generated by PyDough.
            `coerce_types`: If True, coerces the types of the result and
            reference solution DataFrames to ensure compatibility.
            `max_rows`: The maximum number of rows to return from the queries.
            `rtol`: The relative tolerance for numerical comparisons.
            `atol`: The absolute tolerance for numerical comparisons.
        """

        # Obtain the graph and the unqualified node
        graph: GraphMetadata = fetcher(self.graph_name)

        # Create a session with the database so that functions like pydough.to_table
        # can access it when called within string code
        session = PyDoughSession()
        session.metadata = graph
        session.database = database
        if config is not None:
            session.config = config

        call_kwargs: dict = {
            "metadata": graph,
            "database": database,
            "display_sql": display_sql,
            "max_rows": max_rows,
        }
        if config is not None:
            call_kwargs["config"] = config

        # Obtain the DataFrame result from both PyDough codes
        root_a: UnqualifiedNode = transform_and_exec_pydough(
            self.pydough_function_a, graph, None, session=session
        )
        result_a: pd.DataFrame = to_df(root_a, **call_kwargs)

        root_b: UnqualifiedNode = transform_and_exec_pydough(
            self.pydough_function_b, graph, None, session=session
        )
        result_b: pd.DataFrame = to_df(root_b, **call_kwargs)

        # If the query does not care about column names, update the answer to use
        # the column names in the refsol.
        if self.fix_column_names:
            assert len(result_a.columns) == len(result_b.columns)
            result_b.columns = result_a.columns

        # If the query is not order-sensitive, sort the DataFrames before
        # comparison.
        if not self.order_sensitive and len(result_a) > 1 and len(result_b) > 1:
            result_a = result_a.sort_values(by=list(result_a.columns)).reset_index(
                drop=True
            )
            result_b = result_b.sort_values(by=list(result_b.columns)).reset_index(
                drop=True
            )

        if coerce_types:
            for col_name in result_a.columns:
                result_a[col_name], result_b[col_name] = harmonize_types(
                    result_a[col_name], result_b[col_name]
                )

        # Perform the comparison between the result and the reference solution
        pd.testing.assert_frame_equal(
            result_a,
            result_b,
            check_dtype=(not coerce_types),
            check_exact=False,
            rtol=rtol,
            atol=atol,
        )


def verify_table_created_correctly(
    database: DatabaseContext,
    table_name: str,
    expected_columns: list[str] | None = None,
) -> None:
    """
    Verifies that a table was created correctly in the database by comparing the actual schema of the table against the expected schema.

    Args:
        `database`: The database context to use for executing SQL.
        `table_name`: The name of the table to verify.
        `expected_schema`: A dictionary mapping column names to expected data types.
    """
    # Query the database for the schema of the created table
    actual_table_columns = database.connection.get_table_columns(table_name)
    # Compare the actual columns against the expected columns
    # For Snowflake and Oracle, column names are returned as uppercase,
    # so compare case-insensitively
    if database.dialect in {DatabaseDialect.SNOWFLAKE, DatabaseDialect.ORACLE}:
        actual_lower = [c.lower() for c in actual_table_columns]
        expected_lower = (
            [c.lower() for c in expected_columns] if expected_columns else None
        )
        assert actual_lower == expected_lower, (
            f"Columns of table {table_name} do not match expected columns. Actual: {actual_table_columns}, Expected: {expected_columns}"
        )
    else:
        assert actual_table_columns == expected_columns, (
            f"Columns of table {table_name} do not match expected columns. Actual: {actual_table_columns}, Expected: {expected_columns}"
        )
    # Anything else to verify about the created table can be added here,
    # such as checking if it's a view or a temp table, etc.?
    # I didn't add datatype verification because that needs changes to the way
    # DDL is generated in PyDough to ensure we have the expected data types
    # available in the test, which is a larger change that I wanted to avoid
    # for now. Plus will vary across dialects.


def harmonize_types(column_a, column_b):
    """
    Harmonizes data types between two Pandas columns to ensure compatibility
    for comparison equality check operations.

    The function performs type conversions based on common mismatches, including:
    - None to ' ' for string and NoneType columns
    - Decimal to integer conversion
    - Decimal to float conversion
    - String to datetime or date conversion
    - Date to string or datetime conversion

    If no known mismatch pattern is found, the original columns are returned unchanged.

    Parameters:
        `column_a`: The first column to harmonize.
        `column_b`: The second column to harmonize.

    Returns:
        A tuple of the two harmonized columns.
    """
    # String Sanitization: Convert "\x00" to "" and handle None/NaN for strings
    # Address issues where CHR(0) vs '' caused a mismatch.
    if pd.api.types.is_object_dtype(column_a) or pd.api.types.is_object_dtype(column_b):

        def sanitize_string(val):
            if isinstance(val, str):
                return val.replace("\x00", "")
            return val

        # Apply sanitization to both columns if they are object/string types
        column_a = column_a.map(sanitize_string)
        column_b = column_b.map(sanitize_string)

    # Different integer types
    if pd.api.types.is_integer_dtype(column_a) and pd.api.types.is_integer_dtype(
        column_b
    ):
        # cast both to the largest integer type among the two
        max_bits = max(column_a.dtype.itemsize, column_b.dtype.itemsize) * 8
        target_type = getattr(pd, f"Int{max_bits}") if max_bits != 64 else "int64"
        return column_a.astype(target_type), column_b.astype(target_type)

    # bool vs int, convert bool to int.
    if any(isinstance(elem, bool) for elem in column_a) and any(
        isinstance(elem, int) for elem in column_b
    ):
        return column_a.astype(int), column_b
    if any(isinstance(elem, int) for elem in column_a) and any(
        isinstance(elem, bool) for elem in column_b
    ):
        return column_a, column_b.astype(int)

    # int vs float
    if any(isinstance(elem, int) for elem in column_a) and any(
        isinstance(elem, float) for elem in column_b
    ):
        return column_a.astype(float), column_b

    # float vs int
    if any(isinstance(elem, float) for elem in column_a) and any(
        isinstance(elem, int) for elem in column_b
    ):
        return column_a, column_b.astype(float)

    # Decimal vs float
    if any(isinstance(elem, Decimal) for elem in column_a) and any(
        isinstance(elem, float) for elem in column_b
    ):
        return column_a.apply(
            lambda x: pd.NA if pd.isna(x) else float(x)
        ), column_b.apply(lambda x: pd.NA if pd.isna(x) else x)

    # float vs Decimal
    if any(isinstance(elem, float) for elem in column_a) and any(
        isinstance(elem, Decimal) for elem in column_b
    ):
        return column_a.apply(lambda x: pd.NA if pd.isna(x) else x), column_b.apply(
            lambda x: pd.NA if pd.isna(x) else float(x)
        )

    # float vs None. Convert to nullable floats
    if (
        all(isinstance(elem, (float, NoneType)) for elem in column_a)
        and all(isinstance(elem, (float, NoneType)) for elem in column_b)
        and len(column_a) > 0
        and len(column_b) > 0
    ):
        return column_a.astype("Float64"), column_b.astype("Float64")

    # Decimal vs int. Convert Decimal to int, coercing NaNs to pd.NA.
    if any(isinstance(elem, Decimal) for elem in column_a) and any(
        isinstance(elem, int) for elem in column_b
    ):
        return column_a.apply(lambda x: pd.NA if pd.isna(x) else int(x)), column_b
    if any(isinstance(elem, int) for elem in column_a) and any(
        isinstance(elem, Decimal) for elem in column_b
    ):
        return column_a, column_b.apply(lambda x: pd.NA if pd.isna(x) else int(x))

    # Decimal vs float. Convert Decimal to float, coercing NaNs to pd.NA.
    if any(isinstance(elem, Decimal) for elem in column_a) and any(
        isinstance(elem, float) for elem in column_b
    ):
        return column_a.apply(lambda x: pd.NA if pd.isna(x) else float(x)), column_b
    if any(isinstance(elem, float) for elem in column_a) and any(
        isinstance(elem, Decimal) for elem in column_b
    ):
        return column_a, column_b.apply(lambda x: pd.NA if pd.isna(x) else float(x))
    # String vs datetime. Convert string to datetime, coercing NaNs to pd.NA.
    if any(isinstance(elem, pd.Timestamp) for elem in column_a) and any(
        isinstance(elem, str) for elem in column_b
    ):
        return column_a, column_b.apply(
            lambda x: pd.NA if pd.isna(x) else pd.Timestamp(x)
        )
    if any(isinstance(elem, str) for elem in column_a) and any(
        isinstance(elem, pd.Timestamp) for elem in column_b
    ):
        return column_a.apply(
            lambda x: pd.NA if pd.isna(x) else pd.Timestamp(x)
        ), column_b

    # String vs date. Convert string to date, coercing NaNs to pd.NA.
    if any(isinstance(elem, datetime.date) for elem in column_a) and any(
        isinstance(elem, str) for elem in column_b
    ):
        return column_a, column_b.apply(lambda x: pd.NA if pd.isna(x) else x).apply(
            lambda x: parser.parse(x).date() if isinstance(x, str) else x
        )
    if any(isinstance(elem, str) for elem in column_a) and any(
        isinstance(elem, datetime.date) for elem in column_b
    ):
        return column_a.apply(lambda x: pd.NA if pd.isna(x) else x).apply(
            lambda x: parser.parse(x).date() if isinstance(x, str) else x
        ), column_b

    # Timestamp vs date. Oracle returns DATE columns as datetime64[ns] (Timestamp).
    # Convert Timestamps to date objects for comparison.
    # Guard with explicit dtype checks: pd.Timestamp is a subclass of datetime.date,
    # so we must ensure exactly one side is datetime64 to avoid false matches.
    if (
        pd.api.types.is_datetime64_any_dtype(column_a)
        and not pd.api.types.is_datetime64_any_dtype(column_b)
        and any(isinstance(elem, datetime.date) for elem in column_b)
    ):
        return column_a.apply(lambda x: pd.NA if pd.isna(x) else x.date()), column_b
    if (
        not pd.api.types.is_datetime64_any_dtype(column_a)
        and pd.api.types.is_datetime64_any_dtype(column_b)
        and any(isinstance(elem, datetime.date) for elem in column_a)
    ):
        return column_a, column_b.apply(lambda x: pd.NA if pd.isna(x) else x.date())

    # For array types, harmonize the inner arrays
    if (
        pd.api.types.is_object_dtype(column_a)
        and pd.api.types.is_object_dtype(column_b)
        and any(isinstance(col, (list, np.ndarray)) for col in column_a)
        and any(isinstance(col, (list, np.ndarray)) for col in column_b)
    ):
        for i in range(len(column_a)):
            if isinstance(column_a[i], (list, np.ndarray)) and isinstance(
                column_b[i], (list, np.ndarray)
            ):
                column_a[i], column_b[i] = harmonize_types(
                    pd.Series(column_a[i]), pd.Series(column_b[i])
                )
                # After harmonizing types, convert back to list for comparison,
                # but ensure that NAT is converted to None.
                column_a[i] = [None if pd.isna(x) else x for x in column_a[i].tolist()]
                column_b[i] = [None if pd.isna(x) else x for x in column_b[i].tolist()]

    # datetime64 with different resolutions or timezone awareness.
    # e.g. DuckDB returns us, Databricks returns tz-aware UTC,
    # Pandas defaults to ns.
    # Normalize column_a to match the expected dtype (column_b).
    if pd.api.types.is_datetime64_any_dtype(
        column_a
    ) and pd.api.types.is_datetime64_any_dtype(column_b):
        if column_a.dtype != column_b.dtype:
            # Strip tz from column_a when column_b is tz-naive, then cast
            # to the target resolution in one chained step.
            if (
                getattr(column_a.dtype, "tz", None) is not None
                and getattr(column_b.dtype, "tz", None) is None
            ):
                column_a = column_a.dt.tz_convert("UTC").dt.tz_localize(None)
            column_a = column_a.astype(column_b.dtype)
        return column_a, column_b

    return column_a, column_b


def run_e2e_error_test(
    pydough_impl: Callable[[], UnqualifiedNode] | str,
    error_message: str,
    graph: GraphMetadata,
    columns: dict[str, str] | list[str] | None = None,
    database: DatabaseContext | None = None,
    config: PyDoughConfigs | None = None,
) -> None:
    """
    Runs an end-to-end test that expects an error to be raised when
    executing the PyDough code. The error message is checked against the
    provided `error_message`.

    Args:
        `pydough_impl`: The PyDough function to be tested, or the string that
        should be evaluated to obtain the PyDough code.
        `error_message`: The error message that is expected to be raised.
        `graph`: The metadata graph to use for the test.
        `columns`: The columns argument to use for the test, if any.
        `database`: The database context to use for the test, if any.
        `config`: The PyDough configuration to use for the test, if any.
    """
    with pytest.raises(Exception, match=error_message):
        root: UnqualifiedNode = transform_and_exec_pydough(pydough_impl, graph, None)
        call_kwargs: dict = {}
        if graph is not None:
            call_kwargs["metadata"] = graph
        if config is not None:
            call_kwargs["config"] = config
        if database is not None:
            call_kwargs["database"] = database
        if columns is not None:
            call_kwargs["columns"] = columns
        to_df(root, **call_kwargs)


def extract_batch_requests_from_logs(log_str: str) -> list[set[str]]:
    """
    Extracts the batch requests made to a mask server from the provided log
    string. Each batch request will have a corresponding sequence of log lines
    in the following format (the phrase "Batch request" sometimes followed by
    the text "(dry run)" if the mask server is in dry run mode):

    ```
    INFO     pydough.mask_server.mask_server:mask_server.py:149 Batch request to Mask Server (2 items):
    INFO     pydough.mask_server.mask_server:mask_server.py:151 (1) CRBNK/CUSTOMERS/c_lname: ['EQUAL', 2, '__col__', 'lee']
    INFO     pydough.mask_server.mask_server:mask_server.py:151 (2) CRBNK/CUSTOMERS/c_birthday: ['EQUAL', 2, 'YEAR', 1, '__col__', 1980]
    ```

    A log message string with those lines would return the following list of
    sets (if doing a dry run, then "DRY_RUN" is also included in the set):

    ```
    [
        {
            "CRBNK/CUSTOMERS/c_lname: ['EQUAL', 2, '__col__', 'lee']",
            "CRBNK/CUSTOMERS/c_birthday: ['EQUAL', 2, 'YEAR', 1, '__col__', 1980]",
        }
    ]
    ```

    Args:
        `log_str`: The log string to extract batch requests from.

    Returns:
        A list of sets, each set indicating one of the batch requests made to
        the mask server during the conversion process and logged in the logger
        that was dumped into the log string. The format for each set entry is
        `db_name.table_name.column_name: [expression_list]`.
    """
    header_pattern: re.Pattern = re.compile(
        r"Batch request( \(dry run\))? to Mask Server \((\d+) items?\):"
    )
    entry_pattern: re.Pattern = re.compile(r"\(\d+\) (.+)")
    result: list[set[str]] = []
    current_set: set[str] = set()
    lines_remaining: int = 0
    for line in log_str.splitlines():
        header_match = re.findall(header_pattern, line)
        if header_match:
            assert lines_remaining == 0, (
                "Malformed log: new batch request started before previous one ended."
            )
            current_set = set()
            if bool(header_match[0][0]):
                current_set.add("DRY_RUN")
            lines_remaining = int(header_match[0][1])
            result.append(current_set)
        elif lines_remaining > 0:
            entry_match = re.findall(entry_pattern, line)
            assert entry_match, "Malformed log: expected batch request entry line."
            current_set.add(entry_match[0])
            lines_remaining -= 1
    assert lines_remaining == 0, (
        "Malformed log: batch request did not have expected number of entries."
    )
    return result


# Helper functions for week calculations
def get_start_of_week(dt: pd.Timestamp | str, start_of_week: DayOfWeek):
    """
    Calculate the start of week date for a given datetime
    Args:
        dt : The datetime to find the start of week for
        start_of_week: Enum value representing which day is considered
                        the start of the week (e.g., DayOfWeek.MONDAY)

    Returns:
        The start of the week for the given datetime
    """
    # Convert to pandas datetime if not already
    dt_ts: pd.Timestamp = pd.to_datetime(dt)
    # Get the day of week (0-6, where 0 is Monday)
    weekday: int = dt_ts.weekday()
    # Calculate days to subtract to get to start of week
    days_to_subtract: int = (weekday - start_of_week.pandas_dow) % 7
    # Get start of week and set to midnight
    sow: pd.Timestamp = dt_ts - pd.Timedelta(days=days_to_subtract)
    # Return only year, month, day
    return pd.Timestamp(sow.year, sow.month, sow.day)


def get_day_of_week(
    dt: pd.Timestamp, start_of_week: DayOfWeek, start_week_as_zero: bool
):
    """
    Calculate day of week (0-based or 1-based depending on configuration)
    Args:
        dt: The datetime to get the day of week for
        start_of_week: Enum value representing which day is considered
                        the start of the week (e.g., DayOfWeek.MONDAY)
        start_week_as_zero: Whether to start counting from 0 or 1
    """
    # Get days since start of week
    start_of_week_date: pd.Timestamp = get_start_of_week(dt, start_of_week)
    days_since_start: int = (dt - start_of_week_date).days
    # Adjust based on whether we start counting from 0 or 1
    return days_since_start if start_week_as_zero else days_since_start + 1
