"""
Tests for relational optimization rewrites in PyDough. Adding a new test is
done by adding a new PyDoughRelOptTest to the main fixture,
`tpch_relational_rewrite_tests`. Each test defines a starting relational plan
and a sequence of optimizations to run. The final relational plan is compared
against a generated reference plan file.
"""

from collections.abc import Callable

import pytest

from tests.relational_testing_utilities import PyDoughRelOptTest, parse_relational_plan


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({n:n_name,c:c_count})
 AGGREGATE({n_name},{c_count:COUNT()})
  JOIN(n_nationkey==c_nationkey,INNER,PA,SA)
   SCAN(NATION,{n_nationkey, n_name})
   SCAN(CUSTOMER,{c_nationkey})
            """,
                ["Agg Split"],
                "simple_aggregate_join-split",
            ),
            id="simple_aggregate_join-split",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({n:n_name,c:c_count})
 AGGREGATE({n_name},{c_count:COUNT()})
  JOIN(n_nationkey==c_nationkey,INNER,PA,SA)
   SCAN(NATION,{n_nationkey, n_name})
   SCAN(CUSTOMER,{c_nationkey})
            """,
                None,
                "simple_aggregate_join-all",
            ),
            id="simple_aggregate_join-all",
        ),
        pytest.param(
            PyDoughRelOptTest(
                r"""
ROOT[]
 PROJECT({text:'a,b:[x]\'s',n:-2.5e2,ok:TRUE,missing:NULL,d:1995-01-02,dt:1995-01-02 03:04:05,a:[1,NULL,-2],empty:[],calc:DEFAULT_TO(ABS(-2),0)+3*4,pred:(1<2)&NOT(False),logical:(not (False)) and (1<2)})
  EMPTYSINGLETON[]
                """,
                None,
                "literal_expressions-all",
            ),
            id="literal_expressions-all",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({result:x,status:status,date:date,s:s,r:r,p:p},[status DESC NULLS FIRST],5)
 LIMIT[10,[status]]
  FILTER(x>0)
   PROJECT({x:o_orderkey+1,status:o_orderstatus,date:o_orderdate,s:RELSUM(o_orderkey,by=[o_custkey],order_by=[o_orderdate DESC NULLS FIRST],cumulative=True,frame=('ROWS',(-2,0))),r:RANKING(order_by=[o_orderdate]),p:PREV(o_orderkey,order_by=[o_orderdate],n=2)})
    SCAN[ORDERS]
                """,
                None,
                "ordered_window_projection-all",
            ),
            id="ordered_window_projection-all",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,part:value,index:idx,element:element,position:pos})
 EXPLODE([1,2],element,pos,'array',True,False)
  EXPLODE(n_name,value,idx,'string',',',False,True,{n_name:n_name})
   SCAN(NATION,{n_name})
                """,
                None,
                "string_array_explode-all",
            ),
            id="string_array_explode-all",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 JOIN(t0.n_nationkey==t1.n_nationkey,ANTI,SU,UF,{key:t0.n_nationkey,name:t0.name,other:t0.other})
  JOIN(t0.n_nationkey==t1.n_nationkey,SEMI,SU,UF)
   JOIN(t0.n_nationkey==t1.n_nationkey,LEFT,SF,PU,{n_nationkey:t0.n_nationkey,name:t0.name,other:t1.n_name})
    JOIN(t0.n_nationkey==t1.n_nationkey,INNER,SF,PU,{n_nationkey:t0.n_nationkey,name:t1.n_name})
     SCAN(NATION,{n_nationkey})
     SCAN(NATION,{n_nationkey,n_name})
    SCAN(NATION,{n_nationkey,n_name})
   SCAN(NATION,{n_nationkey})
  SCAN(NATION,{n_nationkey})
                """,
                None,
                "join_aliases-all",
            ),
            id="join_aliases-all",
        ),
    ]
)
def tpch_relational_rewrite_tests(request: pytest.FixtureRequest) -> PyDoughRelOptTest:
    """
    Supply compact plans and their optimization/reference configurations.

    Args:
        `request`: the parametrized pytest fixture request.

    Returns:
        The relational rewrite test for the current case.
    """
    return request.param


def test_relational_rewrites(
    tpch_relational_rewrite_tests: PyDoughRelOptTest,
    get_plan_test_filename: Callable[[str], str],
    update_tests: bool,
) -> None:
    """
    Compare an optimized compact plan with its relational reference.

    Args:
        `tpch_relational_rewrite_tests`: the input plan and optimizations.
        `get_plan_test_filename`: the reference path resolver.
        `update_tests`: whether to update references instead of comparing them.
    """
    # Share the reference workflow between individual rewrites and full pipelines.
    file_path: str = get_plan_test_filename(tpch_relational_rewrite_tests.test_name)
    tpch_relational_rewrite_tests.run_test(file_path, update_tests)


@pytest.mark.parametrize(
    "plan,message",
    [
        pytest.param(
            """
""",
            "empty",
            id="empty_plan",
        ),
        pytest.param(
            """
SCAN(NATION,{n_name}})
""",
            "Line 2.*Mismatched",
            id="mismatched_delimiter",
        ),
        pytest.param(
            """
SCAN(NATION,{n_name})
SCAN(NATION,{n_name})
""",
            "extra root",
            id="multiple_roots",
        ),
        pytest.param(
            """
ROOT({})
""",
            "requires 1 inputs",
            id="missing_input",
        ),
        pytest.param(
            """
SCAN(NATION)
 SCAN(NATION)
""",
            "requires 0 inputs",
            id="unexpected_scan_input",
        ),
        pytest.param(
            """
ROOT({})
	SCAN(NATION)
""",
            "indentation",
            id="tab_indentation",
        ),
        pytest.param(
            """
SCAN(UNKNOWN)
""",
            "Unknown TPC-H table",
            id="unknown_table",
        ),
        pytest.param(
            """
SCAN(NATION,{missing})
""",
            "Invalid or duplicate SCAN",
            id="unknown_scan_column",
        ),
        pytest.param(
            """
SCAN(NATION,{n_name,n_name})
""",
            "Invalid or duplicate SCAN",
            id="duplicate_scan_column",
        ),
        pytest.param(
            """
ROOT({x:missing})
 SCAN(NATION)
""",
            "Unknown column",
            id="unknown_reference",
        ),
        pytest.param(
            """
ROOT({x:1,x:2})
 EMPTYSINGLETON()
""",
            "Duplicate output",
            id="duplicate_output_name",
        ),
        pytest.param(
            """
AGGREGATE({},{x:LOWER(n_name)})
 SCAN(NATION)
""",
            "aggregation call",
            id="non_aggregate_call",
        ),
        pytest.param(
            """
FILTER(n_name)
 SCAN(NATION)
""",
            "must be boolean",
            id="non_boolean_filter",
        ),
        pytest.param(
            """
LIMIT(-1)
 SCAN(NATION)
""",
            "nonnegative integer",
            id="negative_limit",
        ),
        pytest.param(
            """
PROJECT({x:ABS()})
 SCAN(NATION)
""",
            "Line 2.*Invalid operator",
            id="invalid_function_arity",
        ),
        pytest.param(
            """
PROJECT({x:RANKING()})
 SCAN(NATION)
""",
            "requires order_by",
            id="missing_window_order",
        ),
        pytest.param(
            """
PROJECT({x:[n_name]})
 SCAN(NATION)
""",
            "only contain literals",
            id="non_literal_array_element",
        ),
        pytest.param(
            """
PROJECT({x:n_name[0]})
 SCAN(NATION)
""",
            "Unsupported expression",
            id="unsupported_subscript",
        ),
        pytest.param(
            """
PROJECT({x:[1,'a']})
 EMPTYSINGLETON()
""",
            "consistent element type",
            id="mixed_array_types",
        ),
        pytest.param(
            """
PROJECT({x:UNKNOWN()})
 EMPTYSINGLETON()
""",
            "Unknown expression operator",
            id="unknown_function",
        ),
        pytest.param(
            """
JOIN(n_name==n_name,INNER,PA,SA,{n:t0.n_name})
 SCAN(NATION)
 SCAN(NATION)
""",
            "Ambiguous column",
            id="ambiguous_join_reference",
        ),
        pytest.param(
            """
JOIN(t0.n_name==t1.n_name,INNER,PA,SA)
 SCAN(NATION)
 SCAN(NATION)
""",
            "specify an output mapping",
            id="colliding_join_outputs",
        ),
        pytest.param(
            """
JOIN(True,SEMI,SA,PA,{n:t1.n_name})
 SCAN(NATION)
 SCAN(NATION)
""",
            "only output left",
            id="semi_join_right_output",
        ),
    ],
)
def test_parse_relational_invalid(plan: str, message: str) -> None:
    """
    Verify that invalid compact plans report the expected parsing error.

    Args:
        `plan`: the invalid multiline compact plan.
        `message`: the expected error message pattern.
    """
    # Match the diagnostic as well as the exception type.
    with pytest.raises(ValueError, match=message):
        parse_relational_plan(plan)
