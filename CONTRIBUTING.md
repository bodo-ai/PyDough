# Contributing to Bodo

:+1::tada: First off, thanks for taking the time to contribute! :tada::+1:

The following is a set of guidelines for contributing to PyDough, which is hosted in the [Bodo Organization](https://github.com/bodo-ai) on GitHub. These are mostly guidelines, not rules. Use your best judgment, and feel free to propose changes to this document in a pull request.

#### Table Of Contents

- [Code of Conduct](#code-of-conduct)
- [How Can I Contribute?](#how-can-i-contribute)
    - [Reporting Bugs](#reporting-bugs)
    - [Your First Code Contribution](#your-first-code-contribution)
    - [Testing](#testing)
    - [Pull Requests](#pull-requests)
- [Community Support](#community-support)

## Code of Conduct

This project and everyone participating in it is governed by the [PyDough Code of Conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code. Please report unacceptable behavior to [contact@bodo.ai](mailto:contact@bodo.ai).

## How Can I Contribute?

### Reporting Bugs

If you encounter a bug, please:
1. Search the [issue tracker](https://github.com/bodo-ai/PyDough/issues) to see if it has already been reported.
2. If not, [open a new issue](https://github.com/bodo-ai/PyDough/issues/new) with details about:
    - Steps to reproduce the issue
    - Expected behavior
    - Actual behavior
    - Any relevant logs or screenshots

### Your First Code Contribution

We welcome contributions from everyone! To get started:
1. Fork the repository and clone it to your local machine.
2. Follow the instructions in the repository's README to set up the project.
3. Check the [good first issue label](https://github.com/bodo-ai/pydough/labels/good%20first%20issue) for beginner-friendly tasks.
4. Create a branch, make your changes, and open a pull request!

### Testing

- Most PRs should include end-to-end tests: we almost always prefer them over low-level/unit tests, i.e., testing the full workflow rather than individual components. Add a new case to the relevant fixture (e.g. `tpch_custom_pipeline_test_data` in `tests/test_pipeline_tpch_custom.py`) instead of hand-building low-level structures. See this [PR](https://github.com/bodo-ai/PyDough/pull/656) for an example:
  - The `PyDoughPandasTest` entry checks the relational plan, SQL plan, and output together, against every dialect by default unless specified otherwise.
  - The SQL/relational plans are compared against generated reference files, regenerate them with `PYDOUGH_UPDATE_TESTS=1` rather than writing them by hand.
  - The test name in the entry (matching its `pytest.param` id) is used to name the generated reference files, so it must not reuse an existing name.
  - This generates new SQL/relational reference files alongside the test, check those in too.
  Also, see `AGENTS.md` for details.

- To run a single test locally:
  ```bash
  uv run pytest tests/test_pipeline_tpch_custom.py -k "test_name"
  ```
- To run only the non-execution tests (fast, no DB needed):
  ```bash
  uv run pytest tests -m "not execute"
  ```
- To run a single test against one dialect only (e.g. SQLite):
  ```bash
  uv run pytest tests/test_pipeline_tpch_custom.py -k "test_name-sqlite"
  ```
- To run the core suite locally without installing dialect-specific extras (Snowflake, BodoSQL, etc.):
  ```bash
  uv run pytest tests/ -m "not (snowflake or mysql or postgres or sf_masked or s3 or bodosql or oracle or trino or databricks or duckdb)" -rs
  ```
- In specific situations where a unit test for relational rewrite logic is highly prudent, then in addition to e2e testing as described above, relational rewrite unit tests can be added in `test_relopt.py`. Adding a new test entails adding a new instance of the `PyDoughRelOptTest` dataclass to the fixture `tpch_relational_rewrite_tests`, which parses an input plan from a shorthand string, runs some or all of the relational optimization pipeline, and compares the output against a reference solution file (generated with the same `PYDOUGH_UPDATE_TESTS` environment variable). The format for how the `PyDoughRelOptTest` is to be written can be found in `relational_testing_utilities.py`.
- After an intentional change to generated SQL/relational output, regenerate the reference files with `PYDOUGH_UPDATE_TESTS=1 uv run pytest -svvW ignore tests`, then actually review that the changes are correct. A green run after regeneration doesn't by itself confirm the new output is correct (see `AGENTS.md` for the verification steps).

### Pull Requests

To submit a pull request:
1. Ensure your changes align with the project's style and conventions.
   - AI tools are fine to use, but you're responsible for every line: understand it, test it, and be able to explain it in review. PRs that are clearly AI-generated without that understanding (can't answer review questions, untested, doesn't match the repo's patterns) will be closed without review.
2. Write clear commit messages and provide context for your changes in the pull request description.
   - Commit messages must include `[run ci]` to trigger CI on your PR, without it GitHub Actions won't run the tests.
     - If your PR is from a fork, the credential-requiring dialect tests won't run automatically, a maintainer will trigger those manually as needed once the PR is reviewed.
3. Reference any related issues (e.g., "Closes #123").
4. Be responsive to feedback during the review process.
   - If a PR has requested changes and gets no response from the author for a week, a maintainer may take over the PR or open a new one to get the fix in.

## Community Support

We believe in fostering a collaborative and welcoming community! If you have questions or need help:
- Join our Slack workspace: [Slack Invite Link](https://bodocommunity.slack.com/join/shared_invite/zt-qwdc8fad-6rZ8a1RmkkJ6eOX1X__knA#/shared-invite/email)
- Send an email directly to [contact@bodo.ai](mailto:contact@bodo.ai)
Feel free to ask questions, share ideas, or discuss potential contributions. We're here to support you!

---

Thanks again for your interest in contributing to PyDough! :rocket:
