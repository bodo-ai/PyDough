# AGENTS.md

This file provides guidance to AI coding agents (Claude Code, Codex, Cursor, etc.) when working with code in this repository.

## Commands

```bash
# Install (requires uv)
uv sync --all-extras

# Set up local test databases (required for e2e tests; gitignored, not in a fresh clone)
# tpch.db goes in the repo root (see demos/README.md); defog.db is generated locally:
(cd tests && bash gen_data/setup_defog.sh)

# Lint & format
ruff check .
ruff format .

# Run all non-execution tests (fast, no DB required)
uv run pytest -svvW ignore tests -m "not execute"

# Run a single test file
uv run pytest -svvW ignore tests/test_pipeline_tpch_custom.py -k "test_name"

# Run execution tests (requires live DB connections)
uv run pytest -svvW ignore tests -m "execute and snowflake and duckdb"

# Update SQL/relational reference files after intentional changes
PYDOUGH_UPDATE_TESTS=1 uv run pytest -svvW ignore tests 
```

### Test markers
(registered in `pytest.ini`)
- `execute` — requires a live DB connection (SQLite at minimum)
- `snowflake` / `sf_masked` / `trino` / `mysql` / `postgres` / `oracle` / `databricks` — require those credentials
- `duckdb` — uses DuckDB as a backend
- `bodosql` — uses BodoSQL
- `s3` — requires custom S3 datasets
- `custom_datasets` — uses custom datasets (e.g. the keywords dataset)
- `server` — requires the mock mask server

## Architecture

```
User PyDough Code → UnqualifiedNode → QDAG → HybridTree → Relational → SQLGlot → SQL
```

**`pydough/unqualified/`** — User-facing DSL. `UnqualifiedNode` subclasses represent unevaluated operations (CALCULATE, WHERE, PARTITION, etc.). `unqualified_transform.py` contains `from_string()` which parses and executes PyDough code strings, and `call_template()` which invokes a named template. `qualification.py` converts unqualified nodes into QDAG nodes.

**`pydough/qdag/`** — Qualified DAG. Each node knows its type, ancestor context, and available terms. `collections/` holds collection nodes (table accesses, child accesses, user-generated collections). `expressions/` holds expression nodes (references, operators, window functions).

**`pydough/conversion/`** — QDAG → HybridTree → Relational. `hybrid_translator.py` drives ~7 passes that flatten the DAG into a tree of hybrid nodes, then `relational_converter.py` produces relational algebra nodes (~15 passes).

**`pydough/sqlglot/`** — Relational → SQL. `execute_relational.py` runs ~13 SQLGlot optimizer passes and generates dialect-specific SQL.

**`pydough/metadata/`** — Graph schema. JSON files in `tests/test_metadata/` define graphs (collections, properties, relationships). `GraphMetadata` is the runtime object.

**`pydough/user_collections/`** — Collections created at runtime: `range_collection`, `dataframe_collection`, `view_collection` (result of `to_table()`).

**`pydough/evaluation/`** — Top-level entry points: `to_sql()`, `to_df()`, `to_table()`.

**`pydough/database_connectors/`** — Dialect abstraction. `DatabaseContext` wraps a connection + dialect. `DatabaseDialect` enum covers SQLite, Snowflake, Trino, MySQL, Postgres, Oracle, BodoSQL, Databricks, DuckDB. Dialect-specific behavior (e.g. DDL capabilities) should be added as properties/methods on `DatabaseDialect` itself using a `match self` block — not as external dicts or checks scattered in other files. This makes it easy to add new dialects in one place.

**`pydough/relational/`** — Relational algebra IR produced by `relational_converter.py`. `relational_nodes/` and `relational_expressions/` define the node/expression classes consumed by `pydough/sqlglot/`.

**`pydough/exploration/`** — Interactive graph/metadata exploration helpers, including the `explain_llm` API for LLM-oriented explanations of collections/terms.

## Key Files

- `pydough/evaluation/evaluate_unqualified.py` — entry points: `to_sql`, `to_df`
- `pydough/unqualified/qualification.py` — qualification pipeline
  - `extract_window_per_args()` resolves `per='name'` against `context.get_ancestral_names()`
  - For `ViewGeneratedCollection`: `name` = table name passed to `to_table()`
- `pydough/qdag/collections/user_collection_qdag.py` — `PyDoughUserGeneratedCollectionQDag`
  - `.name` → `collection.name` (the `to_table` table name)
  - `.unique_terms` → `collection.unique_column_names[0]` (default: all columns)
- `pydough/conversion/relational_converter.py` — QDAG → relational
- `pydough/sqlglot/execute_relational.py` — SQL generation + optimizer
- `pydough/database_connectors/database_connector.py` — DB execution

## Tests

Most tests compare generated SQL or relational plans against reference files stored alongside the test files (e.g. `tests/test_sql_generation/`). Set `PYDOUGH_UPDATE_TESTS=1` to regenerate them after intentional changes.

`tests/testing_utilities.py` contains key helpers:
- `PyDoughPandasTest` — e2e test comparing PyDough output against a pandas DataFrame
- `PyDoughSQLComparisonTest` — test comparing generated SQL against a reference file
- `transform_and_exec_pydough()` — executes a PyDough string or function
- `apply_table_name_prefix()` — inserts a `write_path=` argument (prefix + table name) into each `to_table(...)` call for Snowflake cross-DB writes; `name=` is left unchanged so `per='name'` references still resolve

`tests/conftest.py` provides fixtures for DB connections, graph loading, and session reset.

**Do not create a new test file, test class, or custom test helper for a single bugfix.** Instead:
- New test case → new `PyDoughPandasTest`/`PyDoughSQLComparisonTest` entry in the relevant `test_pipeline_*.py` fixture (most often `tpch_custom_pipeline_test_data` in `test_pipeline_tpch_custom.py`)
- New query implementation → new function in `tests/test_pydough_functions/simple_pydough_functions.py`, unless the feature area already has its own file there (e.g. `user_collections.py`, `correlated_pydough_functions.py`)
- Direct low-level/unit tests (hand-built relational-IR trees, monkeypatching) only when the behavior is structural and unreachable via e2e (e.g. `__hash__`/`__eq__` contracts) — build trees the way `test_relational_to_sql.py` does, don't invent ad hoc ones
- Before adding to `extra_test_data`, check `PyDoughPandasTest`'s docstring for an existing typed field (`skipped_dialects`, `skip_sql`, `skip_relational`, `fix_column_names`, etc.) — it's an untyped, unvalidated escape hatch, easy to reinvent something that already exists

Test data notes:
- Derive the expected DataFrame independently (e.g. manual SQL against SQLite/DuckDB) — never by running the PyDough code under test.
- Run against every dialect by default. If a dialect genuinely can't support the test (e.g. an array-based operation it doesn't implement), set `skipped_dialects` on the `PyDoughPandasTest` entry and add a comment explaining why — don't silently exclude it
- Dialect-neutral tests (no possible difference across SQL engines) can run SQLite-only.

**Worked example** (from PR #625, "Fix PARTITION dropping parent filters when counting nested subcollections"): `PARTITION`-ing a filtered collection, then counting a subcollection nested two levels below it (`orders.lines`), was incorrectly dropping the filter. The fix added a new function to `simple_pydough_functions.py`:
```python
def partition_filtered_nested_subcollection_count():
    """
    Test for fixing the problem with PARTITION on a filtered collection
    dropping the filter when aggregating over a subcollection nested two
    levels below the partitioned collection (e.g. `orders.lines`), used to
    give a different, incorrect result than aggregating the partitioned
    collection itself (`orders`).
    """
    return (
        orders.CALCULATE(k="x")
        .WHERE(total_price > 100000)
        .PARTITION(name="g", by=k)
        .CALCULATE(
            k,
            n_orders=COUNT(orders),
            n_lines=COUNT(orders.lines),
        )
    )
```
and a matching entry to `tpch_custom_pipeline_test_data`:
```python
(
    pytest.param(
        PyDoughPandasTest(
            partition_filtered_nested_subcollection_count,
            "TPCH",
            lambda: pd.DataFrame(
                {
                    "k": ["x"],
                    "n_orders": [999334],
                    "n_lines": [5040415],
                }
            ),
            "partition_filtered_nested_subcollection_count",
        ),
        id="partition_filtered_nested_subcollection_count",
    ),
)
```
The expected counts were derived independently with plain SQL against `tpch.db`, not by running the (possibly buggy) PyDough code:
```sql
SELECT COUNT(*) FROM orders WHERE o_totalprice > 100000;  -- 999334
SELECT COUNT(*) FROM lineitem l JOIN orders o ON l.l_orderkey = o.o_orderkey
  WHERE o.o_totalprice > 100000;  -- 5040415
```
If the filter were dropped (the bug), `n_lines` would come out as the total line count across *all* orders instead of just the ones with `total_price > 100000`.

**After a bulk regeneration of `tests/test_sql_refsols/*.sql`** (e.g. via `PYDOUGH_UPDATE_TESTS=1`), diff-reading the regenerated files plus a green `-m "not execute"` run is *not* sufficient — the regeneration overwrites the reference files with whatever the current code produces, so a consistently-wrong output can get silently baked in as the new "expected" baseline. Also run the execute suite so the generated SQL actually runs against a real engine:
```bash
uv run pytest -svvW ignore tests -m "execute and duckdb and snowflake"
```
and grep the regenerated files for known invalid-SQL shapes (e.g. `grep -rn 'COALESCE([^,()]*)' tests/test_sql_refsols/` for single-arg `COALESCE`) before calling the diffs clean.

### `to_table` test patterns

- `PyDoughPandasTest(pydough_str, "TPCH", lambda: pd.DataFrame({...}), "test_name", kwargs={...})`
- Snowflake uses `SNOWFLAKE_TABLE_PREFIX = "E2E_TESTS_DB.PUBLIC."` via `apply_table_name_prefix`
- Tests use `replace=True` (not temp) for portability across dialects
- Use `view_tmp.CALCULATE(...)` or `view_tmp.CROSS(other)` directly — never `CROSS(view_tmp)` standalone (raises `PyDoughSQLException`)
- `tests/test_pipeline_tpch_custom.py` holds `to_table` tests (tests 1-25) in the `tpch_custom_pipeline_to_table_test_data` fixture

## Code style

- Line length: 80 characters (enforced by ruff)
- All public functions require type hints and docstrings
- `ruff check --fix` handles import sorting and common upgrades automatically
- `mypy --check-untyped-defs --ignore-missing-imports` runs via pre-commit — type errors block commits, not just ruff issues
- `__all__` lists must be sorted (enforced by the `sort-all` pre-commit hook)
- `pydough/sqlglot/override_*.py` are vendored/modified copies of sqlglot internals — mark each divergence with a `PyDough Change:` comment; type hints aren't enforced there since the code mirrors sqlglot's own style

## PyDough DSL patterns to avoid

- **Never use `CROSS(var)` without a left-hand side** (e.g. `result = CROSS(my_table)` or `CROSS(my_table).CALCULATE(...)`). This is a no-op semantically and raises a `PyDoughSQLException`. Use `my_table.CALCULATE(...)` or `some_collection.CROSS(my_table)` directly. Valid uses of `CROSS` inside correlated subqueries (e.g. `COUNT(CROSS(t).WHERE(...))`) are fine.
