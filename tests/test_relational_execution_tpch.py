"""
Simple tests to run TPC-H queries on SQLite.
"""

import pandas as pd
import pytest

from pydough.configs import PyDoughSession
from pydough.conversion.relational_converter import optimize_relational_tree
from pydough.pydough_operators import AVG, COUNT, EQU, JOIN_STRINGS, MAX, MIN, SUM
from pydough.relational import (
    Aggregate,
    CallExpression,
    ExpressionSortInfo,
    Join,
    JoinCardinality,
    JoinType,
    RelationalRoot,
    Scan,
)
from pydough.sqlglot import execute_df
from pydough.types import BooleanType, NumericType, StringType
from tests.test_pydough_functions.tpch_outputs import (
    tpch_q1_output,
    tpch_q3_output,
    tpch_q6_output,
)
from tests.test_pydough_functions.tpch_relational_plans import (
    tpch_query_1_plan,
    tpch_query_3_plan,
    tpch_query_6_plan,
)
from tests.testing_utilities import (
    make_relational_column_reference,
    make_relational_literal,
)

pytestmark = [pytest.mark.execute]


@pytest.mark.parametrize(
    "root, output",
    [
        pytest.param(
            tpch_query_1_plan(),
            tpch_q1_output(),
            id="tpch_q1",
        ),
        pytest.param(
            tpch_query_3_plan(),
            tpch_q3_output(),
            id="tpch_q3",
        ),
        pytest.param(
            tpch_query_6_plan(),
            tpch_q6_output(),
            id="tpch_q6",
        ),
    ],
)
def test_tpch(
    root: RelationalRoot,
    output: pd.DataFrame,
    sqlite_tpch_session: PyDoughSession,
) -> None:
    """
    Test the example TPC-H relational trees executed on a
    SQLite database.
    """
    result = execute_df(root, sqlite_tpch_session)
    pd.testing.assert_frame_equal(result, output)


@pytest.fixture(
    params=[
        pytest.param((COUNT, None, [1202, 1172, 1168, 1166, 1214]), id="count"),
        pytest.param(
            (
                SUM,
                "c_acctbal",
                [5442226.72, 5345057.27, 5158829.37, 5336740.74, 5287941.12],
            ),
            id="sum_left",
        ),
        pytest.param((SUM, "n_regionkey", [0, 1172, 1168, 1166, 2428]), id="sum_right"),
        pytest.param(
            (
                AVG,
                "c_acctbal",
                [
                    4527.642861896838,
                    4560.62906996587,
                    4416.805967465753,
                    4576.96461406518,
                    4355.799934102141,
                ],
            ),
            id="avg_left",
        ),
        pytest.param((AVG, "n_regionkey", [0.0, 1.0, 1.0, 1.0, 2.0]), id="avg_right"),
        pytest.param(
            (MIN, "c_acctbal", [-992.42, -987.04, -981.30, -990.68, -998.76]),
            id="min_left",
        ),
        pytest.param((MAX, "n_regionkey", [0, 1, 1, 1, 2]), id="max_right"),
    ],
)
def aggregate_join_grouping_key_case(
    request: pytest.FixtureRequest,
) -> tuple[RelationalRoot, pd.DataFrame]:
    """
    Construct the affected Aggregate(Join(...)) shape for GH-653.

    Building the relational plan directly is necessary here because the
    projection introduced by CALCULATE can prevent this shape from reaching
    aggregate transposition in the PyDough pipeline. The root selects the first
    five groups in label order so the expected results can be kept compact.
    """
    operator, column, values = request.param
    join = Join(
        inputs=[
            Scan(
                "tpch.CUSTOMER",
                {
                    "c_nationkey": make_relational_column_reference(
                        "c_nationkey", NumericType()
                    ),
                    "c_mktsegment": make_relational_column_reference(
                        "c_mktsegment", StringType()
                    ),
                    "c_acctbal": make_relational_column_reference(
                        "c_acctbal", NumericType()
                    ),
                },
            ),
            Scan(
                "tpch.NATION",
                {
                    "n_nationkey": make_relational_column_reference(
                        "n_nationkey", NumericType()
                    ),
                    "n_name": make_relational_column_reference("n_name", StringType()),
                    "n_regionkey": make_relational_column_reference(
                        "n_regionkey", NumericType()
                    ),
                },
            ),
        ],
        condition=CallExpression(
            EQU,
            BooleanType(),
            [
                make_relational_column_reference("c_nationkey", NumericType(), "t0"),
                make_relational_column_reference("n_nationkey", NumericType(), "t1"),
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
            "n_name": make_relational_column_reference("n_name", StringType(), "t1"),
            "n_regionkey": make_relational_column_reference(
                "n_regionkey", NumericType(), "t1"
            ),
        },
        cardinality=JoinCardinality.SINGULAR_ACCESS,
        reverse_cardinality=JoinCardinality.PLURAL_ACCESS,
    )
    aggregate = Aggregate(
        input=join,
        keys={
            "label": CallExpression(
                JOIN_STRINGS,
                StringType(),
                [
                    make_relational_literal(" - ", StringType()),
                    make_relational_column_reference("c_mktsegment", StringType()),
                    make_relational_column_reference("n_name", StringType()),
                ],
            )
        },
        aggregations={
            "value": CallExpression(
                operator,
                NumericType(),
                []
                if column is None
                else [make_relational_column_reference(column, NumericType())],
            )
        },
    )
    root = RelationalRoot(
        input=aggregate,
        ordered_columns=[
            ("label", make_relational_column_reference("label", StringType())),
            ("value", make_relational_column_reference("value", NumericType())),
        ],
        orderings=[
            ExpressionSortInfo(
                make_relational_column_reference("label", StringType()), True, True
            )
        ],
        limit=make_relational_literal(5, NumericType()),
    )
    expected = pd.DataFrame(
        {
            "label": [
                "AUTOMOBILE - ALGERIA",
                "AUTOMOBILE - ARGENTINA",
                "AUTOMOBILE - BRAZIL",
                "AUTOMOBILE - CANADA",
                "AUTOMOBILE - CHINA",
            ],
            "value": values,
        }
    )
    return root, expected


def test_optimized_aggregate_join_grouping_key(
    aggregate_join_grouping_key_case: tuple[RelationalRoot, pd.DataFrame],
    sqlite_tpch_session: PyDoughSession,
) -> None:
    """
    Run the normal relational optimizer and execute the optimized plan.
    Pushing aggregates below the join must not drop columns used in a
    two-sided grouping key (GH-653).
    """
    root, expected = aggregate_join_grouping_key_case
    optimized = optimize_relational_tree(root, sqlite_tpch_session, [])
    actual = execute_df(optimized, sqlite_tpch_session)
    pd.testing.assert_frame_equal(actual, expected, check_dtype=False)
