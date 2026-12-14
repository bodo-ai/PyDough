"""
TODO
"""

__all__ = ["PyDoughRelOptTest"]

from dataclasses import dataclass

from pydough.configs import PyDoughSession
from pydough.conversion import optimize_relational_tree, split_partial_aggregates
from pydough.relational import RelationalNode, RelationalRoot


@dataclass
class PyDoughRelOptTest:
    test_plan: str
    """
    The test plan for the relational optimization test.
    """

    optimizations: list[str] | None
    """
    The list of optimizations to apply. If None, all optimizations from the
    optimization pipeline are applied. The valid strings are:

    * "Agg Split": performs aggregation splitting
    """

    test_name: str
    """
    The name of the test, which should be used to generate the reference
    solution file name.
    """

    def run_test(self, file_path: str, update: bool) -> None:
        """
        TODO
        """
        rel: RelationalNode = parse_relational_plan(self.test_plan)
        assert isinstance(rel, RelationalRoot)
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
    # TODO: Implement the parsing logic
    """
    raise NotImplementedError()


def run_specified_optimizations(
    rel: RelationalNode, optimizations: list[str], session
) -> RelationalNode:
    for optimization in optimizations:
        match optimization:
            case "Agg Split":
                rel = split_partial_aggregates(rel, session)
            case _:
                raise ValueError(f"Unknown optimization: {optimization}")
    return rel
