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
ROOT({result:x,status:status,date:date,s:s,r:r,p:p,previous:previous,following:following,running:running},[status DESC NULLS FIRST],5)
 LIMIT[10,[status]]
  FILTER(x>0)
   PROJECT({x:o_orderkey+1,status:o_orderstatus,date:o_orderdate,s:RELSUM(o_orderkey,by=[o_custkey],order_by=[o_orderdate DESC NULLS FIRST],frame=(-2,0)),r:RANKING(order_by=[o_orderdate]),p:PREV(o_orderkey,order_by=[o_orderdate],n=2),previous:RELSUM(o_orderkey,order_by=[o_orderdate],frame=(None,-1)),following:RELSUM(o_orderkey,order_by=[o_orderdate],frame=(1,None)),running:RELSUM(o_orderkey,order_by=[o_orderdate],cumulative=True)})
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
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({lower:LOWER('MiXeD'),upper:UPPER('small'),length:LENGTH('abc'),matches:STARTSWITH('ALGERIA','ALG')&ENDSWITH('ALGERIA','IA'),fallback:DEFAULT_TO(LOWER(n_name),NULL,'missing','unused')})
 SCAN(NATION,{n_name})
                """,
                ["Simplify"],
                "simplify_strings",
            ),
            id="simplify_strings",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({year:YEAR(1996-02-29),quarter:QUARTER(1996-05-01),hour:HOUR(1996-02-29 12:34:56),rolled:DATETIME(DATETIME(o_orderdate,'start of month'),'+1 month'),literal:DATETIME(1996-02-29,'+1 year','start of month'),quarter_match:QUARTER(o_orderdate)==2,impossible:MONTH(o_orderdate)>12})
 SCAN(ORDERS,{o_orderdate})
                """,
                ["Simplify"],
                "simplify_datetimes",
            ),
            id="simplify_datetimes",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({rows:n,nonnegative:ABS(n),non_null:DEFAULT_TO(n,0),empty_possible:n>0,conditional:s,total:DEFAULT_TO(total,0)})
 AGGREGATE({},{n:COUNT(1),s:SUM(IFF(o_totalprice>0,1,0)),total:SUM(o_totalprice)})
  SCAN(ORDERS,{o_totalprice})
                """,
                ["Simplify"],
                "simplify_aggregate_predicates",
            ),
            id="simplify_aggregate_predicates",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({label:label,scaled:scaled},[key])
 LIMIT(5,[key])
  FILTER(key>0)
   PROJECT({key:o_orderkey,label:LOWER(o_orderstatus),scaled:o_totalprice*2})
    SCAN(ORDERS,{o_orderkey,o_orderstatus,o_totalprice})
                """,
                ["Projection Pullup", "Prune Columns Strict"],
                "pullup_projects_past_filter_limit",
            ),
            id="pullup_projects_past_filter_limit",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({c_mktsegment},{mean:AVG(o_totalprice),total:SUM(o_totalprice),nonnull:COUNT(o_totalprice)})
  JOIN(c_custkey==o_custkey,INNER,PF,SA)
   SCAN(CUSTOMER,{c_custkey,c_mktsegment})
   SCAN(ORDERS,{o_custkey,o_totalprice})
                """,
                ["Agg Split", "Prune Columns Strict"],
                "agg_split_average_reuses_sum_count",
            ),
            id="agg_split_average_reuses_sum_count",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({},{customers:COUNT(c_custkey),minimum:MIN(c_custkey),matched:COUNT(o_totalprice)})
  JOIN(c_custkey==o_custkey,LEFT,PU,SA)
   SCAN(CUSTOMER,{c_custkey})
   SCAN(ORDERS,{o_custkey,o_totalprice})
                """,
                ["Agg Split"],
                "agg_split_global_left_join_count",
            ),
            id="agg_split_global_left_join_count",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({},{customers:COUNT(c_custkey),minimum:MIN(c_custkey),matched:COUNT(o_totalprice)})
  JOIN(c_custkey==o_custkey,LEFT,PU,SA)
   SCAN(CUSTOMER,{c_custkey})
   SCAN(ORDERS,{o_custkey,o_totalprice})
                """,
                ["Agg Split", "Agg Removal"],
                "agg_split_and_removal_global_left_join_count",
            ),
            id="agg_split_and_removal_global_left_join_count",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({n_name},{tsbal:SUM(s_acctbal),tsqty:SUM(ps_availqty),tlqty:SUM(l_quantity)})
  JOIN(s_suppkey==ps_suppkey,INNER,PA,SA)
   JOIN(n_nationkey==s_nationkey,INNER,PA,SA)
    SCAN(NATION)
    SCAN(SUPPLIER)
   JOIN((ps_partkey==l_partkey)&(ps_suppkey==l_suppkey),INNER,SA,PA)
    SCAN(PARTSUPP)
    SCAN(LINEITEM)
                """,
                ["Agg Split", "Agg Removal", "Prune Columns"],
                "agg_split_and_removal_nested_a",
            ),
            id="agg_split_and_removal_nested_a",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({n_name},{tsbal:SUM(s_acctbal),tsqty:SUM(ps_availqty),tlqty:SUM(l_quantity)})
  JOIN((ps_partkey==l_partkey)&(ps_suppkey==l_suppkey),INNER,SA,PA)
   JOIN(s_suppkey==ps_suppkey,INNER,SA,PA)
    JOIN(n_nationkey==s_nationkey,INNER,SA,PA)
     SCAN(NATION)
     SCAN(SUPPLIER)
    SCAN(PARTSUPP)
   SCAN(LINEITEM)
                """,
                ["Agg Split", "Agg Removal", "Prune Columns"],
                "agg_split_and_removal_nested_b",
            ),
            id="agg_split_and_removal_nested_b",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({n_name},{tsbal:SUM(s_acctbal),tsqty:SUM(ps_availqty),tlqty:SUM(l_quantity)})
  JOIN(n_nationkey==s_nationkey,INNER,SA,PA)
   SCAN(NATION)
   JOIN(s_suppkey==ps_suppkey,INNER,SA,PA)
    SCAN(SUPPLIER)
    JOIN((ps_partkey==l_partkey)&(ps_suppkey==l_suppkey),INNER,SA,PA)
     SCAN(PARTSUPP)
     SCAN(LINEITEM)
                """,
                ["Agg Split", "Agg Removal", "Prune Columns"],
                "agg_split_and_removal_nested_c",
            ),
            id="agg_split_and_removal_nested_c",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({c_mktsegment},{mixed:SUM(c_acctbal+o_totalprice),minimum:MIN(c_acctbal)})
  JOIN(c_custkey==o_custkey,INNER,PF,SA)
   SCAN(CUSTOMER,{c_custkey,c_mktsegment,c_acctbal})
   SCAN(ORDERS,{o_custkey,o_totalprice})
                """,
                ["Agg Split"],
                "agg_split_preserves_mixed_input_expression",
            ),
            id="agg_split_preserves_mixed_input_expression",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 FILTER((segment=='AUTOMOBILE')&(nation=='FRANCE')&(total>1000))
  AGGREGATE({segment,nation},{total:SUM(balance)})
   PROJECT({segment:c_mktsegment,nation:n_name,balance:c_acctbal})
    JOIN(c_nationkey==n_nationkey,INNER,SA,PA)
     SCAN(CUSTOMER,{c_nationkey,c_mktsegment,c_acctbal})
     SCAN(NATION,{n_nationkey,n_name})
                """,
                ["Filter Pushdown"],
                "push_filters_through_groups_project_join",
            ),
            id="push_filters_through_groups_project_join",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({l_orderkey,l_linenumber},{total:SUM(l_extendedprice),mean:AVG(l_quantity),nonnull:COUNT(l_comment),rows:COUNT()})
  SCAN(LINEITEM,{l_orderkey,l_linenumber,l_extendedprice,l_quantity,l_comment})
                """,
                ["Agg Removal"],
                "agg_removal_composite_unique_key",
            ),
            id="agg_removal_composite_unique_key",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({l_orderkey},{total:SUM(l_extendedprice),rows:COUNT()})
  SCAN(LINEITEM,{l_orderkey,l_linenumber,l_extendedprice})
                """,
                ["Agg Removal"],
                "agg_removal_preserves_partial_unique_key",
            ),
            id="agg_removal_preserves_partial_unique_key",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({customer:o_custkey,total:total,segment:c_mktsegment})
 JOIN(o_custkey==c_custkey,INNER,SF,PU)
  AGGREGATE({o_custkey},{total:SUM(o_totalprice)})
   SCAN(ORDERS,{o_custkey,o_totalprice})
  FILTER(c_mktsegment=='AUTOMOBILE')
   SCAN(CUSTOMER,{c_custkey,c_mktsegment})
                """,
                ["Transpose Join Aggregates"],
                "transpose_aggregate_before_filtering_join",
            ),
            id="transpose_aggregate_before_filtering_join",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,customers:n,named:named,balance:balance})
 JOIN(n_nationkey==c_nationkey,LEFT,SA,SF)
  FILTER(n_regionkey==1)
   SCAN(NATION,{n_nationkey,n_regionkey,n_name})
  AGGREGATE({c_nationkey},{n:COUNT(),named:COUNT(c_name),balance:SUM(c_acctbal)})
   SCAN(CUSTOMER,{c_nationkey,c_name,c_acctbal})
                """,
                ["Transpose Join Aggregates"],
                "transpose_left_join_count_null_sentinel",
            ),
            id="transpose_left_join_count_null_sentinel",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,segment:c_mktsegment,customers:n})
 JOIN(n_nationkey==c_nationkey,LEFT,PA,SF)
  FILTER(n_regionkey==1)
   SCAN(NATION,{n_nationkey,n_regionkey,n_name})
  AGGREGATE({c_nationkey,c_mktsegment},{n:COUNT()})
   SCAN(CUSTOMER,{c_nationkey,c_mktsegment})
                """,
                ["Transpose Join Aggregates"],
                "transpose_preserves_count_with_extra_group_key",
            ),
            id="transpose_preserves_count_with_extra_group_key",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,customer:c_name})
 JOIN(n_nationkey==c_nationkey,INNER,PA,SA)
  SCAN(NATION,{n_nationkey,n_name,n_comment})
  SCAN(CUSTOMER,{c_nationkey,c_name,c_comment})
                """,
                ["Prune Columns"],
                "prune_columns_keeps_join_keys",
            ),
            id="prune_columns_keeps_join_keys",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,customer:c_name})
 JOIN(n_nationkey==c_nationkey,INNER,PA,SA)
  SCAN(NATION,{n_nationkey,n_name,n_comment})
  SCAN(CUSTOMER,{c_nationkey,c_name,c_comment})
                """,
                ["Prune Columns Strict"],
                "prune_columns_strict_drops_join_outputs",
            ),
            id="prune_columns_strict_drops_join_outputs",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({ps_partkey},{agg_0:COUNT(),agg_1:MAX(agg_1)})
  JOIN((ps_partkey==l_partkey)&(ps_suppkey==l_suppkey),INNER,PU,SA,{ps_partkey:t0.ps_partkey,ps_suppkey:t0.ps_suppkey,l_partkey:t1.l_partkey,l_suppkey:t1.l_suppkey,agg_1:t1.l_quantity})
   SCAN(PARTSUPP,{ps_partkey,ps_suppkey})
   SCAN(LINEITEM,{l_partkey,l_suppkey,l_quantity})
                """,
                ["Agg Split", "Agg Removal", "Prune Columns Strict"],
                "edge_split_composite_count_name_collisions",
            ),
            id="edge_split_composite_count_name_collisions",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({ps_partkey},{rows:COUNT(),maximum:MAX(l_quantity)})
  JOIN((ps_partkey==l_partkey)&(ps_suppkey==l_suppkey)&(ps_availqty>l_quantity),INNER,PU,SU)
   SCAN(PARTSUPP,{ps_partkey,ps_suppkey,ps_availqty})
   SCAN(LINEITEM,{l_partkey,l_suppkey,l_quantity})
                """,
                ["Agg Split", "Prune Columns Strict"],
                "edge_split_preserves_residual_join_predicate",
            ),
            id="edge_split_preserves_residual_join_predicate",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({order:key,rank:rank,scaled:scaled})
 FILTER(key>100)
  PROJECT({key:o_orderkey,scaled:o_totalprice*2,rank:RANKING(order_by=[o_orderdate,o_orderkey])})
   SCAN(ORDERS,{o_orderkey,o_orderdate,o_totalprice})
                """,
                ["Projection Pullup", "Prune Columns Strict"],
                "edge_pullup_keeps_window_below_filter",
            ),
            id="edge_pullup_keeps_window_below_filter",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,tag:tag})
 JOIN(n_nationkey==c_nationkey,LEFT,PA,SA)
  PROJECT({n_nationkey,n_name:LOWER(n_name)})
   SCAN(NATION,{n_nationkey,n_name})
  PROJECT({c_nationkey,tag:DEFAULT_TO(c_name,'missing')})
   FILTER(c_nationkey==0)
    SCAN(CUSTOMER,{c_nationkey,c_name})
                """,
                ["Projection Pullup", "Prune Columns Strict"],
                "edge_pullup_preserves_left_join_null_extension",
            ),
            id="edge_pullup_preserves_left_join_null_extension",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({n_nationkey,pos},{rows:COUNT()})
  EXPLODE([1,1],value,pos,'array',False,False)
   SCAN(NATION,{n_nationkey})
                """,
                ["Agg Removal", "Prune Columns Strict"],
                "edge_removal_explode_index_restores_uniqueness",
            ),
            id="edge_removal_explode_index_restores_uniqueness",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 AGGREGATE({n_nationkey,value},{rows:COUNT()})
  EXPLODE([1,5],value,pos,'array',False,False)
   SCAN(NATION,{n_nationkey})
                """,
                ["Agg Removal", "Prune Columns Strict"],
                "edge_removal_preserves_duplicate_exploded_values",
            ),
            id="edge_removal_preserves_duplicate_exploded_values",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,customer:c_name})
 FILTER((n_regionkey==1)&(c_acctbal>0))
  JOIN(n_nationkey==c_nationkey,LEFT,PA,SA)
   SCAN(NATION,{n_nationkey,n_regionkey,n_name})
   SCAN(CUSTOMER,{c_nationkey,c_name,c_acctbal})
                """,
                ["Filter Pushdown", "Prune Columns Strict"],
                "edge_pushdown_null_rejection_makes_inner_join",
            ),
            id="edge_pushdown_null_rejection_makes_inner_join",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({nation:n_name,customer:c_name})
 FILTER((n_regionkey==1)&((c_acctbal>0)|ABSENT(c_acctbal)))
  JOIN(n_nationkey==c_nationkey,LEFT,PA,SA)
   SCAN(NATION,{n_nationkey,n_regionkey,n_name})
   SCAN(CUSTOMER,{c_nationkey,c_name,c_acctbal})
                """,
                ["Filter Pushdown", "Prune Columns Strict"],
                "edge_pushdown_null_acceptance_keeps_outer_filter",
            ),
            id="edge_pushdown_null_acceptance_keeps_outer_filter",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({order:o_orderkey,date:o_orderdate})
 FILTER((o_custkey==7)&(RANKING(by=[o_custkey],order_by=[o_orderdate,o_orderkey])<=3))
  SCAN(ORDERS,{o_orderkey,o_custkey,o_orderdate})
                """,
                ["Filter Pushdown", "Prune Columns Strict"],
                "edge_pushdown_window_partition_predicate",
            ),
            id="edge_pushdown_window_partition_predicate",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({customer:customer,orders:orders,balance:balance})
 JOIN(t0.o_custkey==t1.o_custkey,INNER,SF,PU,{customer:t0.o_custkey,orders:t0.total,balance:t1.total})
  AGGREGATE({o_custkey},{total:SUM(o_totalprice)})
   SCAN(ORDERS,{o_custkey,o_totalprice})
  PROJECT({o_custkey:c_custkey,total:c_acctbal})
   FILTER(c_acctbal>0)
    SCAN(CUSTOMER,{c_custkey,c_acctbal})
                """,
                ["Transpose Join Aggregates", "Prune Columns Strict"],
                "edge_transpose_resolves_aggregate_name_collisions",
            ),
            id="edge_transpose_resolves_aggregate_name_collisions",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({customer:o_custkey,total:total})
 JOIN((o_custkey==c_custkey)&(total>c_acctbal),INNER,SF,PU)
  AGGREGATE({o_custkey},{total:SUM(o_totalprice)})
   SCAN(ORDERS,{o_custkey,o_totalprice})
  SCAN(CUSTOMER,{c_custkey,c_acctbal})
                """,
                ["Transpose Join Aggregates", "Prune Columns Strict"],
                "edge_transpose_preserves_aggregate_output_predicate",
            ),
            id="edge_transpose_preserves_aggregate_output_predicate",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({part:ps_partkey,supplier:ps_suppkey,quantity:l_quantity})
 JOIN((l_partkey==ps_partkey)&(l_suppkey==ps_suppkey),INNER,SA,PF)
  SCAN(LINEITEM,{l_partkey,l_suppkey,l_quantity})
  SCAN(PARTSUPP,{ps_partkey,ps_suppkey})
                """,
                ["Substitute Join Keys", "Prune Columns Strict"],
                "edge_substitution_removes_composite_lookup",
            ),
            id="edge_substitution_removes_composite_lookup",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({part:ps_partkey,supplier:ps_suppkey,quantity:l_quantity})
 JOIN((l_partkey==ps_partkey)&(l_suppkey==ps_suppkey),INNER,SF,PF,{ps_partkey:t1.ps_partkey,ps_suppkey:t1.ps_suppkey,l_quantity:t0.l_quantity})
  SCAN(LINEITEM,{l_partkey,l_suppkey,l_quantity})
  FILTER(ps_availqty>0)
   SCAN(PARTSUPP,{ps_partkey,ps_suppkey,ps_availqty})
                """,
                ["Substitute Join Keys", "Prune Columns Strict"],
                "edge_substitution_preserves_filtering_lookup",
            ),
            id="edge_substitution_preserves_filtering_lookup",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT[]
 PROJECT({c_custkey:o_totalprice*2,order:o_orderkey,balance:c_acctbal})
  JOIN(o_custkey==c_custkey,INNER,SA,PF)
   SCAN(ORDERS,{o_orderkey,o_custkey,o_totalprice})
   SCAN(CUSTOMER,{c_custkey,c_acctbal})
                """,
                ["Merge Projects Deep", "Prune Columns Strict"],
                "edge_merge_preserves_output_named_like_join_key",
            ),
            id="edge_merge_preserves_output_named_like_join_key",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({first:n_name,second:alias,third:duplicate})
 PROJECT({n_name:LOWER(n_comment),alias:n_name,duplicate:LOWER(n_comment)})
  SCAN(NATION,{n_name,n_comment})
                """,
                ["Bubble Column Names", "Prune Columns Strict"],
                "edge_bubbling_deduplicates_without_alias_capture",
            ),
            id="edge_bubbling_deduplicates_without_alias_capture",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({positive:rows>0,zero:rows==0,present:PRESENT(rows),nonnegative:ABS(distinct),sum_abs:ABS(total),fallback:DEFAULT_TO(total,0)})
 AGGREGATE({o_custkey},{rows:COUNT(),distinct:NDISTINCT(o_orderstatus),total:SUM(o_totalprice)})
  SCAN(ORDERS,{o_custkey,o_orderstatus,o_totalprice})
                """,
                ["Simplify", "Prune Columns Strict"],
                "edge_simplify_grouped_count_bounds",
            ),
            id="edge_simplify_grouped_count_bounds",
        ),
        pytest.param(
            PyDoughRelOptTest(
                """
ROOT({order:o_orderkey})
 JOIN(o_custkey==c_custkey,INNER,SF,PU)
  SCAN(ORDERS,{o_orderkey,o_custkey,o_totalprice})
  FILTER(c_acctbal>0)
   JOIN(c_nationkey==n_nationkey,INNER,SA,PA)
    SCAN(CUSTOMER,{c_custkey,c_nationkey,c_acctbal})
    SCAN(NATION,{n_nationkey,n_name})
                """,
                ["Prune Columns Strict"],
                "edge_pruning_removes_lookup_but_keeps_filtering_join",
            ),
            id="edge_pruning_removes_lookup_but_keeps_filtering_join",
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
PROJECT({x:RELSUM(n_nationkey,order_by=[n_nationkey],frame=('ROWS',(-2,0)))})
 SCAN(NATION)
""",
            "frame must be a tuple of two integers or None",
            id="invalid_window_frame_format",
        ),
        pytest.param(
            """
PROJECT({x:RELSUM(n_nationkey,order_by=[n_nationkey],frame=(-1.5,0))})
 SCAN(NATION)
""",
            "frame must be a tuple of two integers or None",
            id="invalid_window_frame_bound",
        ),
        pytest.param(
            """
PROJECT({x:RELSUM(n_nationkey,order_by=[n_nationkey],frame=(False,0))})
 SCAN(NATION)
""",
            "frame must be a tuple of two integers or None",
            id="boolean_window_frame_bound",
        ),
        pytest.param(
            """
PROJECT({x:RELSUM(n_nationkey,order_by=[n_nationkey],frame=(1,-1))})
 SCAN(NATION)
""",
            "frame lower bound must be less than the upper bound",
            id="reversed_window_frame",
        ),
        pytest.param(
            """
PROJECT({x:RELSUM(n_nationkey,order_by=[n_nationkey],cumulative=True,frame=(None,0))})
 SCAN(NATION)
""",
            "cumulative and frame cannot be used together",
            id="cumulative_and_frame",
        ),
        pytest.param(
            """
PROJECT({x:RELSUM(n_nationkey,order_by=[n_nationkey],cumulative=False,frame=(-1,0))})
 SCAN(NATION)
""",
            "cumulative and frame cannot be used together",
            id="cumulative_false_and_frame",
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
