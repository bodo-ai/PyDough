"""
Definitions of various fixtures used in PyDough tests that are automatically
available.
"""

import json
import logging
import os
import sqlite3
import subprocess
import time
from collections.abc import Callable
from functools import cache
from typing import Any

import boto3
import httpx
import pandas as pd
import pytest
from botocore.exceptions import ClientError

import pydough
import pydough.pydough_operators as pydop
from pydough.configs import (
    DayOfWeek,
    DivisionByZeroBehavior,
    PyDoughConfigs,
    PyDoughSession,
)
from pydough.database_connectors import (
    DatabaseConnection,
    DatabaseContext,
    DatabaseDialect,
    empty_connection,
    load_database_context,
)
from pydough.errors import PyDoughTestingException
from pydough.mask_server import MaskServerInfo
from pydough.metadata.graphs import GraphMetadata
from pydough.qdag import AstNodeBuilder
from tests.test_pydough_functions.simple_pydough_functions import (
    simple_int_float_string_cast,
    string_format_specifiers_bodosql,
    string_format_specifiers_databricks,
    string_format_specifiers_mysql,
    string_format_specifiers_oracle,
    string_format_specifiers_postgres,
    string_format_specifiers_snowflake,
)
from tests.test_pydough_functions.tpch_outputs import (
    tpch_q1_output,
    tpch_q2_output,
    tpch_q3_output,
    tpch_q4_output,
    tpch_q5_output,
    tpch_q6_output,
    tpch_q7_output,
    tpch_q8_output,
    tpch_q9_output,
    tpch_q10_output,
    tpch_q11_output,
    tpch_q12_output,
    tpch_q13_output,
    tpch_q14_output,
    tpch_q15_output,
    tpch_q16_output,
    tpch_q17_output,
    tpch_q18_output,
    tpch_q19_output,
    tpch_q20_output,
    tpch_q21_output,
    tpch_q22_output,
)
from tests.test_pydough_functions.tpch_test_functions import (
    impl_tpch_q1,
    impl_tpch_q2,
    impl_tpch_q3,
    impl_tpch_q4,
    impl_tpch_q5,
    impl_tpch_q6,
    impl_tpch_q7,
    impl_tpch_q8,
    impl_tpch_q9,
    impl_tpch_q10,
    impl_tpch_q11,
    impl_tpch_q12,
    impl_tpch_q13,
    impl_tpch_q14,
    impl_tpch_q15,
    impl_tpch_q16,
    impl_tpch_q17,
    impl_tpch_q18,
    impl_tpch_q19,
    impl_tpch_q20,
    impl_tpch_q21,
    impl_tpch_q22,
)
from tests.test_pydough_functions.user_collections import (
    simple_dataframe_collection_3_oracle,
)
from tests.testing_utilities import PyDoughPandasTest, graph_fetcher

from .gen_data.gen_pagerank import gen_pagerank_records, pagerank_configs
from .gen_data.gen_technograph import gen_technograph_records


@pytest.fixture(autouse=True)
def reset_active_session():
    """
    Automatically reset the global active_session after each test to ensure
    test isolation. This prevents state from leaking between tests.
    """
    yield
    # Reset the active session to a fresh state after each test
    pydough.active_session.metadata = None
    pydough.active_session.config = PyDoughConfigs()
    pydough.active_session.database = DatabaseContext(
        empty_connection, DatabaseDialect.ANSI
    )
    pydough.active_session.mask_server = None


@pytest.fixture
def default_config() -> PyDoughConfigs:
    """
    The de-facto configuration of PyDoughConfigs used in testing. This is
    re-created with each request since a test function can mutate this.
    """
    config: PyDoughConfigs = PyDoughConfigs()
    # Set the defaults manually, in case they ever change.
    config.sum_default_zero = True
    config.avg_default_zero = False
    config.start_of_week = DayOfWeek.SUNDAY
    config.start_week_as_zero = True
    config.division_by_zero = DivisionByZeroBehavior.DATABASE
    return config


@pytest.fixture
def defog_config() -> PyDoughConfigs:
    """
    The configuration of PyDoughConfigs used in testing defog.ai standard
    queries. This is re-created with each request since a test function can
    mutate this.
    """
    config: PyDoughConfigs = PyDoughConfigs()
    # Set the config values to match the defog.ai queries.
    config.sum_default_zero = True
    config.avg_default_zero = False
    config.start_of_week = DayOfWeek.MONDAY
    config.start_week_as_zero = True
    config.division_by_zero = DivisionByZeroBehavior.NULL
    return config


@pytest.fixture
def empty_sqlite_tpch_session(
    sample_graph_path: str, default_config: PyDoughConfigs
) -> PyDoughSession:
    """
    A PyDough session with an empty SQLite TPCH database connection and
    the TPCH graph loaded.
    """
    session: PyDoughSession = PyDoughSession()
    session.load_metadata_graph(sample_graph_path, "TPCH")
    session.config = default_config
    session.database = DatabaseContext(empty_connection, DatabaseDialect.SQLITE)
    return session


@pytest.fixture
def empty_sqlite_udf_session(
    udf_graph_path: str, default_config: PyDoughConfigs
) -> PyDoughSession:
    """
    A PyDough session with an empty SQLite database connection and the
    TPCH_SQLITE_UDFS graph loaded.
    """
    session: PyDoughSession = PyDoughSession()
    session.load_metadata_graph(udf_graph_path, "TPCH_SQLITE_UDFS")
    session.config = default_config
    session.database = DatabaseContext(empty_connection, DatabaseDialect.SQLITE)
    return session


@pytest.fixture(
    params=[
        pytest.param((sow, swaz), id=f"{sow.name.lower()}-{'zero' if swaz else 'one'}")
        for sow in list(DayOfWeek)
        for swaz in (True, False)
    ]
)
def week_handling_config(request):
    """
    Fixture which sets the start of week and start week as zero configuration.
    """
    config: PyDoughConfigs = PyDoughConfigs()
    start_of_week_config, start_week_as_zero_config = request.param
    config.start_of_week = start_of_week_config
    config.start_week_as_zero = start_week_as_zero_config
    return config


@pytest.fixture(scope="session")
def sample_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the sample graphs.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/sample_graphs.json"


@pytest.fixture(scope="session")
def sf_sample_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the Snowflake sample graphs.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/snowflake_sample_graphs.json"


@pytest.fixture(scope="session")
def databricks_sample_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the Databricks sample graphs.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/databricks_sample_graphs.json"


@pytest.fixture(scope="session")
def trino_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the Trino sample graphs.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/trino_graphs.json"


@pytest.fixture(scope="session")
def udf_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the UDF graphs.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/udf_sample_graphs.json"


@pytest.fixture(scope="session")
def invalid_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the invalid graphs.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/invalid_graphs.json"


@pytest.fixture(scope="session")
def invalid_templates_graph_path() -> str:
    """
    Tuple of the path to the JSON file containing the invalid templates.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/invalid_templates.json"


@pytest.fixture(scope="session")
def valid_sample_graph_names() -> set[str]:
    """
    Set of valid names to use to access a sample graph.
    """
    return {"TPCH", "Empty", "Epoch", "TechnoGraph"}


@pytest.fixture(scope="session")
def valid_udf_graph_names() -> set[str]:
    """
    Set of valid names to use to access a UDF graph.
    """
    return {"TPCH_SQLITE_UDFS"}


@pytest.fixture(params=["TPCH", "Empty", "Epoch"])
def sample_graph_names(request) -> str:
    """
    Fixture for the names that each of the sample graphs can be accessed.
    """
    return request.param


@pytest.fixture(scope="session")
def get_custom_datasets_graph() -> graph_fetcher:
    """
    Returns the graph for the given custom dataset name.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = (
            f"{os.path.dirname(__file__)}/test_metadata/custom_datasets_graphs.json"
        )
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_oracle_custom_datasets_graph() -> graph_fetcher:
    """
    Returns the graph for the given custom dataset name for oracle.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/oracle_custom_datasets_graphs.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_mysql_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in MySQL.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/mysql_defog_graphs.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_postgres_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in Postgres.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = (
            f"{os.path.dirname(__file__)}/test_metadata/postgres_defog_graphs.json"
        )
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_oracle_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in Oracle.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = (
            f"{os.path.dirname(__file__)}/test_metadata/oracle_defog_graphs.json"
        )
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_sample_graph(
    sample_graph_path: str,
    valid_sample_graph_names: set[str],
) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported sample
    graph names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        if name not in valid_sample_graph_names:
            raise PyDoughTestingException(f"Unrecognized graph name '{name}'")
        return pydough.parse_json_metadata_from_file(
            file_path=sample_graph_path, graph_name=name
        )

    return impl


@pytest.fixture(scope="session")
def tpch_graph(get_sample_graph: graph_fetcher) -> GraphMetadata:
    """The TPCH graph metadata, loaded once per test session."""
    return get_sample_graph("TPCH")


@pytest.fixture(scope="session")
def tpch_session(tpch_graph: GraphMetadata) -> PyDoughSession:
    """A PyDoughSession loaded with the TPCH graph (no DB connection needed)."""
    session = PyDoughSession()
    session.metadata = tpch_graph
    return session


@pytest.fixture(scope="session")
def get_sf_sample_graph(
    sf_sample_graph_path: str,
    valid_sample_graph_names: set[str],
) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported sample
    Snowflake graph names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        if name not in valid_sample_graph_names:
            raise Exception(f"Unrecognized graph name '{name}'")
        return pydough.parse_json_metadata_from_file(
            file_path=sf_sample_graph_path, graph_name=name
        )

    return impl


@pytest.fixture(scope="session")
def get_sf_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in Snowflake.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = (
            f"{os.path.dirname(__file__)}/test_metadata/snowflake_defog_graphs.json"
        )
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_databricks_sample_graph(
    databricks_sample_graph_path: str,
    valid_sample_graph_names: set[str],
) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported sample
    Databricks graph names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        if name not in valid_sample_graph_names:
            raise Exception(f"Unrecognized graph name '{name}'")
        return pydough.parse_json_metadata_from_file(
            file_path=databricks_sample_graph_path, graph_name=name
        )

    return impl


@pytest.fixture(scope="session")
def get_databricks_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in Databricks.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = (
            f"{os.path.dirname(__file__)}/test_metadata/databricks_defog_graphs.json"
        )
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_udf_graph(
    udf_graph_path: str, valid_udf_graph_names: set[str]
) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported UDF
    graph names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        if name not in valid_udf_graph_names:
            raise Exception(f"Unrecognized graph name '{name}'")
        return pydough.parse_json_metadata_from_file(
            file_path=udf_graph_path, graph_name=name
        )

    return impl


@pytest.fixture
def sample_graphs(
    sample_graph_names: str, get_sample_graph: graph_fetcher
) -> GraphMetadata:
    """
    Retrieves the PyDough metadata for each graph in the `sample_graphs` JSON
    file.
    """
    return get_sample_graph(sample_graph_names)


@pytest.fixture(scope="session")
def get_empty_tpch_graph() -> graph_fetcher:
    """
    Returns an empty TPCH graph with defined template
    """

    @cache
    def impl() -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/empty_attributes_tpch_graph.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name="TPCH")

    return impl


@pytest.fixture(scope="session")
def tpch_node_builder(get_sample_graph) -> AstNodeBuilder:
    """
    Builds a QDAG node builder using the TPCH graph.
    """
    return AstNodeBuilder(get_sample_graph("TPCH"))


@pytest.fixture(scope="session")
def get_plan_test_filename() -> Callable[[str], str]:
    """
    A function that takes in a file name and returns the path to that file
    from within the directory of plan testing refsol files.
    """

    def impl(file_name: str) -> str:
        return f"{os.path.dirname(__file__)}/test_plan_refsols/{file_name}.txt"

    return impl


@pytest.fixture(scope="session")
def get_sql_test_filename() -> Callable[[str, DatabaseDialect], str]:
    """
    A function that takes in a file name and returns the path to that file
    from within the directory of SQL text testing refsol files.
    """

    def impl(file_name: str, dialect: DatabaseDialect) -> str:
        return f"{os.path.dirname(__file__)}/test_sql_refsols/{file_name}_{dialect.value.lower()}.sql"

    return impl


@pytest.fixture
def update_tests() -> bool:
    """
    If True, planner/sql tests should update the refsol file instead of
    verifying that the test matches the file. If False, the refsol file is used
    to check the answer.

    This is controlled by an environment variable `PYDOUGH_UPDATE_TESTS`.
    """
    return os.getenv("PYDOUGH_UPDATE_TESTS", "0") == "1"


@pytest.fixture(
    params=[
        pytest.param(operator, id=operator.binop.name)
        for operator in pydop.builtin_registered_operators().values()
        if isinstance(operator, pydop.BinaryOperator)
    ]
)
def binary_operators(request) -> pydop.BinaryOperator:
    """
    Returns every PyDough expression operator for a BinOp.
    """
    return request.param


@pytest.fixture(
    params=[
        pytest.param(DatabaseDialect.ANSI, id="ansi"),
        pytest.param(DatabaseDialect.SQLITE, id="sqlite"),
    ]
)
def sqlite_dialects(request) -> DatabaseDialect:
    """
    Returns the SQLite dialect.
    """
    return request.param


@pytest.fixture(
    params=[
        pytest.param(DatabaseDialect.ANSI, id="ansi"),
        pytest.param(DatabaseDialect.SQLITE, id="sqlite"),
        pytest.param(DatabaseDialect.SNOWFLAKE, id="snowflake"),
        pytest.param(DatabaseDialect.TRINO, id="trino"),
        pytest.param(DatabaseDialect.MYSQL, id="mysql"),
        pytest.param(DatabaseDialect.POSTGRES, id="postgres"),
        pytest.param(DatabaseDialect.ORACLE, id="oracle"),
        pytest.param(DatabaseDialect.DATABRICKS, id="databricks"),
        pytest.param(DatabaseDialect.DUCKDB, id="duckdb"),
    ]
)
def empty_context_database(request) -> DatabaseContext:
    """
    Returns a database context with an empty connection for each supported
    PyDough SQL dialect.
    """
    return DatabaseContext(empty_connection, request.param)


@pytest.fixture(scope="session")
def sqlite_people_jobs() -> DatabaseConnection:
    """
    Return a SQLite database connection a new in memory database that
    is pre-loaded with the PEOPLE and JOBS tables with the following properties:
     - People:
        - person_id: BIGINT PRIMARY KEY
        - name: TEXT
    - Jobs:
        - job_id: BIGINT PRIMARY KEY
        - person_id: BIGINT (Foreign key to PEOPLE.person_id)
        - title: TEXT
        - salary: FLOAT

    Returns:
        sqlite3.Connection: A connection to an in-memory SQLite database.
    """
    create_table_1: str = """
        CREATE TABLE PEOPLE (
            person_id BIGINT PRIMARY KEY,
            name TEXT
        )
    """
    create_table_2: str = """
        CREATE TABLE JOBS (
            job_id BIGINT PRIMARY KEY,
            person_id BIGINT,
            title TEXT,
            salary FLOAT
        )
    """
    sqlite3_empty_connection: DatabaseConnection = DatabaseConnection(
        sqlite3.connect(":memory:"), DatabaseDialect.SQLITE
    )
    cursor: sqlite3.Cursor = sqlite3_empty_connection.connection.cursor()
    cursor.execute(create_table_1)
    cursor.execute(create_table_2)
    for i in range(10):
        cursor.execute(f"""
            INSERT INTO PEOPLE (person_id, name)
            VALUES ({i}, 'Person {i}')
        """)
        for j in range(2):
            cursor.execute(f"""
                INSERT INTO JOBS (job_id, person_id, title, salary)
                VALUES ({(2 * i) + j}, {i}, 'Job {i}', {(i + j + 5.7) * 1000})
            """)
    sqlite3_empty_connection.connection.commit()
    cursor.close()
    return sqlite3_empty_connection


@pytest.fixture
def sqlite_people_jobs_session(
    sqlite_people_jobs: DatabaseConnection, sqlite_dialects: DatabaseDialect
) -> PyDoughSession:
    """
    Returns a DatabaseContext for the SQLite PEOPLE and JOBS tables
    with the given dialect.
    """
    session: PyDoughSession = PyDoughSession()
    session.database = DatabaseContext(sqlite_people_jobs, sqlite_dialects)
    return session


@pytest.fixture(scope="session")
def sqlite_tpch_db_path() -> str:
    """
    Return the path to the TPCH database. We setup testing
    to always be in the base module at the same location with
    the name tpch.db.
    """
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))
    return os.path.join(base_dir, "tpch.db")


@pytest.fixture(scope="module")
def sqlite_tpch_db(sqlite_tpch_db_path: str) -> sqlite3.Connection:
    """
    Download the TPCH data and return a connection to the SQLite database.
    """
    # Ensure that the database is attached as 'tpch` instead of `main`
    connection: sqlite3.Connection = sqlite3.connect(":memory:")
    connection.execute(f"attach database '{sqlite_tpch_db_path}' as tpch")
    return connection


@pytest.fixture
def sqlite_tpch_db_context(sqlite_tpch_db) -> DatabaseContext:
    """
    Return a DatabaseContext for the SQLite TPCH database.
    """
    return DatabaseContext(
        DatabaseConnection(sqlite_tpch_db, DatabaseDialect.SQLITE),
        DatabaseDialect.SQLITE,
    )


@pytest.fixture
def sqlite_tpch_session(
    empty_sqlite_tpch_session: PyDoughSession, sqlite_tpch_db_context: DatabaseContext
) -> PyDoughSession:
    """
    Returns a variant of the `empty_sqlite_tpch_session` fixture, but with the
    database context set to the actual TPCH database connection.
    """
    empty_sqlite_tpch_session.database = sqlite_tpch_db_context
    return empty_sqlite_tpch_session


@pytest.fixture(scope="session")
def mysql_sample_graph_path() -> str:
    """
    Return the path to the MySQL sample graph JSON file.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/mysql_sample_graphs.json"


@pytest.fixture(scope="session")
def get_mysql_sample_graph(mysql_sample_graph_path: str) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported MySQL graph
    names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        return pydough.parse_json_metadata_from_file(
            file_path=mysql_sample_graph_path, graph_name=name
        )

    return impl


@pytest.fixture(scope="session")
def postgres_sample_graph_path() -> str:
    """
    Return the path to the PostGres sample graph JSON file.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/postgres_sample_graphs.json"


@pytest.fixture(scope="session")
def get_postgres_sample_graph(postgres_sample_graph_path: str) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported Postgres graph
    names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        return pydough.parse_json_metadata_from_file(
            file_path=postgres_sample_graph_path, graph_name=name
        )

    return impl


@pytest.fixture(scope="session")
def oracle_sample_graph_path() -> str:
    """
    Return the path to the Oracle sample graph JSON file.
    """
    return f"{os.path.dirname(__file__)}/test_metadata/oracle_sample_graphs.json"


@pytest.fixture(scope="session")
def get_oracle_sample_graph(oracle_sample_graph_path: str) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported Oracle graph
    names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        return pydough.parse_json_metadata_from_file(
            file_path=oracle_sample_graph_path, graph_name=name
        )

    return impl


_DIALECT_PARAMS = [
    pytest.param("snowflake", id="snowflake", marks=[pytest.mark.snowflake]),
    pytest.param("trino", id="trino", marks=[pytest.mark.trino]),
    pytest.param("mysql", id="mysql", marks=[pytest.mark.mysql]),
    pytest.param("postgres", id="postgres", marks=[pytest.mark.postgres]),
    pytest.param("oracle", id="oracle", marks=[pytest.mark.oracle]),
    pytest.param("databricks", id="databricks", marks=[pytest.mark.databricks]),
    pytest.param("duckdb", id="duckdb", marks=[pytest.mark.duckdb]),
]
"""
A list of supported database dialects for the TPCH test suite that are 
available for testing both with pre-built connection objects and 
with keyword argument-based connection parameters. 
Hence, why sqlite is not included in this list. As it doesn't have 
a params-based connection fixture.
Each dialect is represented as a pytest parameter with an associated ID and 
optional marks for test selection.
"""


@pytest.fixture(
    params=[pytest.param("sqlite", id="sqlite")] + _DIALECT_PARAMS,
)
def all_dialects_tpch_db_context(
    request,
    get_sample_graph: graph_fetcher,
    get_sf_sample_graph: graph_fetcher,
    get_databricks_sample_graph: graph_fetcher,
    get_trino_graphs: graph_fetcher,
    get_duckdb_sample_graph: graph_fetcher,
    get_mysql_sample_graph: graph_fetcher,
    get_oracle_sample_graph: graph_fetcher,
    get_postgres_sample_graph: graph_fetcher,
) -> tuple[DatabaseContext, GraphMetadata]:
    """
    General fixture providing TPCH database context and graph metadata
    for each supported database dialect. Uses lazy fixture loading to
    avoid triggering setup for unused databases.

    Returns:
        A tuple of (DatabaseContext, GraphMetadata) for the TPCH graph.
    """
    match request.param:
        case "sqlite":
            db_context = request.getfixturevalue("sqlite_tpch_db_context")
            return db_context, get_sample_graph("TPCH")
        case "snowflake":
            sf_conn = request.getfixturevalue("sf_conn_db_context")
            return (
                sf_conn("SNOWFLAKE_SAMPLE_DATA", "TPCH_SF1"),
                get_sf_sample_graph("TPCH"),
            )
        case "trino":
            trino_conn = request.getfixturevalue("trino_conn_db_context")
            return trino_conn, get_trino_graphs("TPCH")
        case "mysql":
            mysql_conn = request.getfixturevalue("mysql_conn_db_context")
            return mysql_conn("tpch"), get_mysql_sample_graph("TPCH")
        case "postgres":
            db_context = request.getfixturevalue("postgres_conn_db_context")
            return db_context, get_postgres_sample_graph("TPCH")
        case "oracle":
            db_context = request.getfixturevalue("oracle_conn_db_context")
            return db_context("tpch"), get_oracle_sample_graph("TPCH")
        case "databricks":
            db_context = request.getfixturevalue("databricks_conn_db_context")
            return (
                db_context("tpch_s3_pq", "TPCH_SF1"),
                get_databricks_sample_graph("TPCH"),
            )
        case "duckdb":
            db_context = request.getfixturevalue("duckdb_tpch_db_context")
            return db_context, get_duckdb_sample_graph("TPCH")

        # TODO: Add bodosql later

    # Default fallback
    db_context = request.getfixturevalue("sqlite_tpch_db_context")
    return db_context, get_sample_graph("TPCH")


@pytest.fixture
def all_dialects_empty_sample_context(
    empty_context_database: DatabaseContext,
    get_sample_graph: graph_fetcher,
    get_sf_sample_graph: graph_fetcher,
    get_databricks_sample_graph: graph_fetcher,
    get_trino_graphs: graph_fetcher,
    get_duckdb_sample_graph: graph_fetcher,
    get_mysql_sample_graph: graph_fetcher,
    get_oracle_sample_graph: graph_fetcher,
    get_postgres_sample_graph: graph_fetcher,
) -> tuple[DatabaseContext, GraphMetadata]:
    """
    Same idea as all_dialects_sample_graphs, but for empty database contexts.
    """
    match empty_context_database.dialect.value:
        case "sqlite":
            return empty_context_database, get_sample_graph("TPCH")
        case "snowflake":
            return (empty_context_database, get_sf_sample_graph("TPCH"))
        case "trino":
            return empty_context_database, get_trino_graphs("TPCH")
        case "mysql":
            return empty_context_database, get_mysql_sample_graph("TPCH")
        case "postgres":
            return empty_context_database, get_postgres_sample_graph("TPCH")
        case "oracle":
            return empty_context_database, get_oracle_sample_graph("TPCH")
        case "databricks":
            return (
                empty_context_database,
                get_databricks_sample_graph("TPCH"),
            )
        case "duckdb":
            return empty_context_database, get_duckdb_sample_graph("TPCH")

        # TODO: Add bodosql later
    return empty_context_database, get_sample_graph("TPCH")


@pytest.fixture(params=_DIALECT_PARAMS)
def all_dialects_params_tpch_db_context(
    request,
    get_sample_graph: graph_fetcher,
    get_sf_sample_graph: graph_fetcher,
    get_databricks_sample_graph: graph_fetcher,
    get_trino_graphs: graph_fetcher,
) -> tuple[DatabaseContext, GraphMetadata]:
    """
    Fixture providing a params-based TPCH database context and graph metadata
    for each supported dialect. Each dialect connects via keyword arguments
    (e.g. host, port, user, password) rather than a pre-built connection object.

    Returns:
        A tuple of (DatabaseContext, GraphMetadata) for the TPCH graph.
    """
    match request.param:
        case "snowflake":
            db_context = request.getfixturevalue("sf_params_tpch_db_context")
            return db_context, get_sf_sample_graph("TPCH")
        case "trino":
            db_context = request.getfixturevalue("trino_params_tpch_db_context")
            return db_context, get_trino_graphs("TPCH")
        case "mysql":
            db_context = request.getfixturevalue("mysql_params_tpch_db_context")
            return db_context, get_sample_graph("TPCH")
        case "postgres":
            db_context = request.getfixturevalue("postgres_params_tpch_db_context")
            return db_context, get_sample_graph("TPCH")
        case "oracle":
            db_context = request.getfixturevalue("oracle_params_tpch_db_context")
            return db_context, get_sample_graph("TPCH")
        case "databricks":
            db_context = request.getfixturevalue("databricks_params_tpch_db_context")
            return db_context, get_databricks_sample_graph("TPCH")
        case "duckdb":
            pytest.skip("DuckDB does not have data available for this test.")
    raise AssertionError(f"Unhandled dialect: {request.param!r}")


@pytest.fixture(scope="session")
def defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database.
    """
    # Setup the directory to be the main PyDough directory.

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/defog_graphs.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def get_dialect_defog_graphs(
    defog_graphs: graph_fetcher,
    get_mysql_defog_graphs: graph_fetcher,
    get_sf_defog_graphs: graph_fetcher,
    get_trino_graphs: graph_fetcher,
    get_postgres_defog_graphs: graph_fetcher,
    get_databricks_defog_graphs: graph_fetcher,
    get_duckdb_defog_graphs: graph_fetcher,
) -> Callable[[DatabaseDialect, str], GraphMetadata]:
    """
    Returns the graphs for the defog database based on the dialect
    """
    # Setup the directory to be the main PyDough directory.

    def impl(dialect: DatabaseDialect, name: str) -> GraphMetadata:
        match dialect:
            case DatabaseDialect.MYSQL:
                return get_mysql_defog_graphs(name)
            case DatabaseDialect.SNOWFLAKE:
                return get_sf_defog_graphs(name)
            case DatabaseDialect.TRINO:
                return get_trino_graphs(name)
            case DatabaseDialect.POSTGRES:
                return get_postgres_defog_graphs(name)
            case DatabaseDialect.DATABRICKS:
                return get_databricks_defog_graphs(name)
            case DatabaseDialect.DUCKDB:
                return get_duckdb_defog_graphs(name)
            case _:
                # Use the base graph
                return defog_graphs(name)

    return impl


@pytest.fixture(scope="session")
def masked_graphs() -> graph_fetcher:
    """
    Returns the graphs for the masked databases.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/masked_graphs.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def sqlite_defog_connection() -> DatabaseContext:
    """
    Returns the SQLITE database connection for the defog database.
    """
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))
    # Setup the defog database.
    subprocess.run("cd tests/gen_data; bash setup_defog.sh", shell=True)
    path: str = os.path.join(base_dir, "tests/gen_data/defog.db")
    connection: sqlite3.Connection = sqlite3.connect(path)
    return DatabaseContext(
        DatabaseConnection(connection, DatabaseDialect.SQLITE), DatabaseDialect.SQLITE
    )


@pytest.fixture(scope="session")
def sqlite_epoch_connection() -> DatabaseContext:
    """
    Returns the SQLITE database connection for the epoch database.
    """
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))
    # Setup the epoch database.
    subprocess.run(
        "cd tests; rm -fv gen_data/epoch.db; sqlite3 gen_data/epoch.db < gen_data/init_epoch.sql",
        shell=True,
    )
    path: str = os.path.join(base_dir, "tests/gen_data/epoch.db")
    connection: sqlite3.Connection = sqlite3.connect(path)
    return DatabaseContext(
        DatabaseConnection(connection, DatabaseDialect.SQLITE), DatabaseDialect.SQLITE
    )


@pytest.fixture(scope="session")
def sqlite_technograph_connection() -> DatabaseContext:
    """
    Returns the SQLITE database connection for the technograph database.
    """
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))
    path: str = os.path.join(base_dir, "tests/gen_data/technograph.db")

    # Delete the existing database.
    subprocess.run(
        "cd tests; rm -fv gen_data/technograph.db; sqlite3 gen_data/technograph.db < gen_data/init_technograph.sql",
        shell=True,
    )

    # Setup the database
    connection: sqlite3.Connection = sqlite3.connect(path)
    cursor: sqlite3.Cursor = connection.cursor()
    gen_technograph_records(cursor)

    # Return the database context.
    return DatabaseContext(
        DatabaseConnection(connection, DatabaseDialect.SQLITE), DatabaseDialect.SQLITE
    )


@pytest.fixture(
    params=[
        pytest.param(("0", "raw"), id="raw"),
        pytest.param(("1", "rewrite"), id="rewrite"),
    ]
)
def enable_mask_rewrites(request):
    """
    Temporarily enable the mask rewrites by setting the environment variable to
    the specified value, returning the name that should be used to identify
    the situation ("raw" for disabled, "rewrite" for enabled).
    """
    old_value: str = os.environ.get("PYDOUGH_ENABLE_MASK_REWRITES", "0")
    os.environ["PYDOUGH_ENABLE_MASK_REWRITES"] = request.param[0]
    yield request.param[1]
    os.environ["PYDOUGH_ENABLE_MASK_REWRITES"] = old_value


@pytest.fixture(scope="session")
def sqlite_cryptbank_connection() -> DatabaseContext:
    """
    Returns the SQLITE database connection for the CRYPTBANK database.
    """
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))
    # Setup the cryptbank database.
    subprocess.run(
        "cd tests; rm -fv gen_data/cryptbank.db; sqlite3 gen_data/cryptbank.db < gen_data/init_cryptbank.sql",
        shell=True,
    )
    path: str = os.path.join(base_dir, "tests/gen_data/cryptbank.db")
    connection: sqlite3.Connection = sqlite3.connect(":memory:")
    connection.execute(f"attach database '{path}' as CRBNK")
    return DatabaseContext(
        DatabaseConnection(connection, DatabaseDialect.SQLITE), DatabaseDialect.SQLITE
    )


@pytest.fixture(scope="session")
def sqlite_custom_datasets_connection() -> Callable[[str], DatabaseContext]:
    """
    This fixture is used to connect to the sqlite database of the custom datasets.
    Returns a DatabaseContext for the given custom database name.
    """
    custom_datasets_dir: str = "tests/gen_data"
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))

    # Construct the full path to the datasets directory
    full_dir_path: str = os.path.join(base_dir, custom_datasets_dir)

    @cache
    def _impl(database_name: str) -> DatabaseContext:
        connection: sqlite3.Connection

        file_path: str = os.path.join(full_dir_path, f"{database_name}.db")

        if not os.path.exists(file_path):
            init_sql: str = f"{full_dir_path}/init_{database_name}_sqlite.sql"

            if not os.path.exists(init_sql):
                raise PyDoughTestingException(
                    f"Cannot find database file '{file_path}' or "
                    f"initialization script '{init_sql}'"
                )

            subprocess.run(f"sqlite3 {file_path} < {init_sql}", shell=True, check=True)

        connection = sqlite3.connect(":memory:")
        connection.execute(f"ATTACH DATABASE '{file_path}' AS {database_name}")

        return DatabaseContext(
            DatabaseConnection(connection, DatabaseDialect.SQLITE),
            DatabaseDialect.SQLITE,
        )

    return _impl


S3_DATASETS = [
    "synthea",
    "world_development_indicators",
    "menu",
    "donor",
    "movielens",
    "california_schools",
    "chinook",
]
"""
    Contains the name of all the custom datasets that will be used for testing.
    This includes the datasets from S3 and initialized with a .sql file.
"""
S3_DATASETS_SCRIPTS = {
    "world_development_indicators": "init_world_indicators_sqlite",
    "chinook": "init_chinook_sqlite",
}
"""
    Maps the datasets that need to be built with a sql script, with the name of
    the script file. These datasets are NOT downloaded from S3.
"""


def get_s3_client() -> boto3.Session.client:
    """
    Generates an S3 client with the stablished credentials. For CI assumes OIDC
    credentials provided by Github Actions

    Returns:
        The client of the created boto3 session
    """
    session: boto3.Session
    if is_ci():
        # Running in GitHub Actions CI — OIDC role will be assumed automatically
        # Assuming in CI has aws-actions/configure-aws-credentials
        session = boto3.Session()
    else:
        # Local development — use credentials stored in environment
        # variables or ~/.aws/credentials
        session = boto3.Session(
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            region_name="us-east-2",
        )

    return session.client("s3")


def get_s3_datasets(
    s3_client: boto3.Session.client,
    data_folder: str,
    metadata_folder: str,
    datasets: list[str],
    scripts: dict[str, str],
) -> None:
    """
    Sets up the data and metadata for s3 datasets testing. This includes
    downloading the data (.db file) and metadata (.json file) from llm-fixtures
    bucket and place them in data_folder and metadata_folder respectvely. Also,
    includes executing the init script avaliable in S3_DATASETS_SCRIPTS,
    when the script is executed the metadata must be created manually for testing
    """

    bucket: str = "llm-fixtures"

    for dataset in datasets:
        db_file: str = f"{data_folder}/{dataset}.db"
        exists_db_file: bool = os.path.exists(db_file)

        # Database setup
        if not exists_db_file:
            if dataset in scripts:
                # setting up with script
                # assuming the metadata is already available in the metadata folder
                init_sql = f"{data_folder}/{scripts[dataset]}.sql"
                subprocess.run(
                    f"sqlite3 {db_file} < {init_sql}", shell=True, check=True
                )

            else:
                # Download from s3

                key_data: str = f"data/{dataset}.db"

                try:
                    s3_client.download_file(bucket, key_data, db_file)
                except ClientError as e:
                    if e.response["Error"]["Code"] == "404":
                        print(f"The file {key_data} does not exist in bucket {bucket}.")
                    else:
                        raise

        # Download metadata from S3
        if dataset not in scripts:
            local_metadata_path: str = f"{metadata_folder}/{dataset}_graph.json"
            key_metadata: str = f"metadata/{dataset}.json"
            try:
                s3_client.download_file(bucket, key_metadata, local_metadata_path)
            except ClientError as e:
                if e.response["Error"]["Code"] == "404":
                    print(f"The file {key_metadata} does not exist in bucket {bucket}.")
                else:
                    raise


def remove_s3_custom_metadata(
    metadata_folder: str, datasets: list[str], scripts: dict[str, str]
) -> None:
    """
    Removes the metadata file of s3 datasets
    """
    metadata_path: str

    for dataset in datasets:
        if dataset not in scripts:
            # delete the metadata only for datasets from s3
            metadata_path = f"{metadata_folder}/{dataset}_graph.json"
            try:
                os.remove(metadata_path)
            except FileNotFoundError:
                print(f"Error: File '{metadata_path}' not found.")
            except Exception as e:
                print(f"An error occurred: {e}")


@pytest.fixture(scope="session")
def s3_datasets_setup():
    """
    Sets up all s3 datasets for testing downloading or running the init
    script. After the test are done it removes the metadata files.
    """
    data_folder: str = "./tests/gen_data"
    metadata_folder: str = "./tests/test_metadata"

    # Create the client
    s3_client: boto3.Session.client = get_s3_client()

    get_s3_datasets(
        s3_client,
        data_folder,
        metadata_folder,
        S3_DATASETS,
        S3_DATASETS_SCRIPTS,
    )

    yield

    remove_s3_custom_metadata(metadata_folder, S3_DATASETS, S3_DATASETS_SCRIPTS)


@pytest.fixture(scope="session")
def get_s3_datasets_graph(s3_datasets_setup) -> graph_fetcher:
    """
    Returns the graph for the given s3 dataset name.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/{name}_graph.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


@pytest.fixture(scope="session")
def sqlite_s3_datasets_connection(
    s3_datasets_setup,
) -> Callable[[str], DatabaseContext]:
    """
    This fixture is used to connect the sqlite database of the s3 datasets.
    Returns a DatabaseContext for the given S3 database_name.
    """
    s3_datasets_dir: str = "tests/gen_data"
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))

    # Construct the full path to the datasets directory
    full_dir_path: str = os.path.join(base_dir, s3_datasets_dir)

    @cache
    def _impl(database_name: str) -> DatabaseContext:
        connection: sqlite3.Connection

        file_path: str = os.path.join(full_dir_path, f"{database_name}.db")
        connection = sqlite3.connect(file_path)

        return DatabaseContext(
            DatabaseConnection(connection, DatabaseDialect.SQLITE),
            DatabaseDialect.SQLITE,
        )

    return _impl


SF_ENVS = [
    "SF_USERNAME",
    "SF_ACCOUNT",
    "SF_PRIVATE_KEY_FILE",
    "SF_PRIVATE_KEY_FILE_PWD",
]
"""
    Snowflake environment variables required for connection.
    SF_USERNAME: The username for the Snowflake account.
    SF_ACCOUNT: The account identifier for the Snowflake account.
    Password authentication is no longer supported for Bodo's account.
    Instead we need:
        - SF_PRIVATE_KEY_FILE: Path to the private key file for key pair (JWT)
            authentication. 
        - SF_PRIVATE_KEY_FILE_PWD: is also required because in our case the key
            is encrypted. 
"""


def is_snowflake_env_set() -> bool:
    """
    Check if the Snowflake environment variables are set.

    Returns:
        bool: True if all required Snowflake environment variables are set, False otherwise.
    """
    return all(os.getenv(env) for env in SF_ENVS)


def get_snowflake_auth_kwargs() -> dict[str, str]:
    """
    Build the authentication keyword arguments for connecting to Snowflake
    using key pair (JWT) authentication.

    Returns:
        dict[str, str]: Keyword arguments to merge into the Snowflake
        connection parameters (`authenticator` + `private_key_file` [+
        `private_key_file_pwd` if the key is encrypted]).
    """
    auth_kwargs = {
        "authenticator": "snowflake_jwt",
        "private_key_file": os.environ["SF_PRIVATE_KEY_FILE"],
    }
    if passphrase := os.getenv("SF_PRIVATE_KEY_FILE_PWD"):
        auth_kwargs["private_key_file_pwd"] = passphrase
    return auth_kwargs


@pytest.fixture(scope="session")
def sf_conn_db_context() -> Callable[[str, str], DatabaseContext]:
    """
    This fixture is used to connect to the Snowflake database using
    a connection object.
    Return a DatabaseContext for the Snowflake database.
    """

    @cache
    def _impl(database_name: str, schema_name: str) -> DatabaseContext:
        if not is_snowflake_env_set():
            pytest.skip("Skipping Snowflake tests: environment variables not set.")
        import snowflake.connector as sf_connector

        warehouse = "DEMO_WH"
        username = os.getenv("SF_USERNAME")
        account = os.getenv("SF_ACCOUNT")
        connection: sf_connector.connection.SnowflakeConnection = sf_connector.connect(
            user=username,
            account=account,
            warehouse=warehouse,
            database=database_name,
            schema=schema_name,
            **get_snowflake_auth_kwargs(),
        )

        with connection.cursor() as cur:
            # Sqlite's datetime functions operate in UTC,
            # while Snowflake's default timezone is Pacific Time.
            # Setting the session timezone to match SQLite's behavior
            # to ensure the date comparison is accurate.
            cur.execute("ALTER SESSION SET TIMEZONE = 'UTC'")

            # Run DEFOG_DAILY_UPDATE() only if data is older than 1 day ('UTC').
            # This runs regardless of CI to handle the case where the scheduled
            # procedure ran before UTC midnight but tests start after midnight.
            cur.execute("""
                DECLARE last_mod DATE;

            BEGIN
                -- Get table last modified date
                SELECT DATE(LAST_ALTERED) INTO last_mod
                FROM INFORMATION_SCHEMA.TABLES
                WHERE table_catalog='DEFOG'
                    AND table_schema = 'BROKER'
                    AND table_name = 'SBDAILYPRICE';

                -- If last modified is before today, call the procedure
                IF (last_mod < CURRENT_DATE()) THEN
                    CALL DEFOG.BROKER.DEFOG_DAILY_UPDATE();
                END IF;
            END;
            """)

        return load_database_context("snowflake", connection=connection)

    return _impl


@pytest.fixture
def sf_params_tpch_db_context() -> DatabaseContext:
    """
    This fixture is used to connect to the Snowflake TPCH database using
    parameters instead of a connection object.
    Return a DatabaseContext for the Snowflake TPCH database.
    """
    if not is_snowflake_env_set():
        pytest.skip("Skipping Snowflake tests: environment variables not set.")
    sf_tpch_db = "SNOWFLAKE_SAMPLE_DATA"
    sf_tpch_schema = "TPCH_SF1"
    warehouse = "DEMO_WH"
    username = os.getenv("SF_USERNAME")
    account = os.getenv("SF_ACCOUNT")
    return load_database_context(
        "snowflake",
        user=username,
        account=account,
        warehouse=warehouse,
        database=sf_tpch_db,
        schema=sf_tpch_schema,
        **get_snowflake_auth_kwargs(),
    )


DATABRICK_ENVS = ["DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN"]
"""
    Databricks environment variables required for connection.
    DATABRICKS_HOST: The host for the Databricks cluster.
    DATABRICKS_HTTP_PATH: The HTTP path for the Databricks cluster.
    DATABRICKS_TOKEN: The authentication token for the Databricks cluster.
"""


def is_databricks_env_set() -> bool:
    """
    Check if the Databricks environment variables are set.

    Returns:
        bool: True if all required Databricks environment variables are set, False otherwise.
    """
    return all(os.getenv(env) for env in DATABRICK_ENVS)


@pytest.fixture(scope="session")
def databricks_conn_db_context() -> Callable[[str, str], DatabaseContext]:
    """
    Connects to a Databricks catalog/schema and returns a DatabaseContext.

    Before returning, runs the DEFOG daily data refresh if the data is stale
    (no lock row for today in defog.broker.daily_update_lock), mirroring the
    inline refresh check in sf_conn_db_context for Snowflake. The lock table
    uses a fully-qualified name so the check works regardless of which catalog
    the connection targets.

    The DEFOG setup/refresh is run at most once per session (cached via
    `_ensure_defog_refreshed`), separately from opening per-(catalog, schema)
    connections, so requesting multiple defog graphs (e.g. Broker, Ewallet,
    Dealership, ...) doesn't re-run `setup_tables` for every schema.
    """

    def _connect(catalog_name: str | None = None, schema_name: str | None = None):
        from databricks import sql

        kwargs: dict[str, str | None] = {}
        if catalog_name is not None:
            kwargs["catalog"] = catalog_name
            kwargs["schema"] = schema_name
        return sql.connect(
            server_hostname=os.getenv("DATABRICKS_HOST"),
            http_path=os.getenv("DATABRICKS_HTTP_PATH"),
            access_token=os.getenv("DATABRICKS_TOKEN"),
            **kwargs,
        )

    @cache
    def _ensure_defog_refreshed() -> None:
        from pathlib import Path

        from tests.gen_data.databricks_task import run_with_cursor

        # No catalog and schema specified since this is for refreshing
        # different tables that rely on current date.
        connection = _connect()
        sf_task_path = Path(__file__).parent / "gen_data" / "sf_task.sql"
        with connection.cursor() as cur:
            run_with_cursor(cur, sf_task_path=sf_task_path)
        connection.close()

    @cache
    def _impl(catalog_name: str, schema_name: str) -> DatabaseContext:
        if not is_databricks_env_set():
            pytest.skip("Skipping Databricks tests: environment variables not set.")

        if catalog_name == "defog":
            _ensure_defog_refreshed()

        connection = _connect(catalog_name, schema_name)
        return load_database_context("databricks", connection=connection)

    return _impl


@pytest.fixture
def databricks_params_tpch_db_context() -> DatabaseContext:
    """
    This fixture is used to connect to the Databricks TPCH database using
    parameters instead of a connection object.
    Return a DatabaseContext for the Databricks TPCH database.
    """
    if not is_databricks_env_set():
        pytest.skip("Skipping Databricks tests: environment variables not set.")
    databricks_tpch_catalog = "tpch_s3_pq"
    databricks_tpch_schema = "TPCH_SF1"
    host = os.getenv("DATABRICKS_HOST")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    token = os.getenv("DATABRICKS_TOKEN")
    return load_database_context(
        "databricks",
        server_hostname=host,
        http_path=http_path,
        access_token=token,
        catalog=databricks_tpch_catalog,
        schema=databricks_tpch_schema,
    )


@pytest.fixture(scope="session")
def duckdb_sample_graph_path() -> str:
    return f"{os.path.dirname(__file__)}/test_metadata/duckdb_sample_graphs.json"


@pytest.fixture(scope="session")
def get_duckdb_sample_graph(
    duckdb_sample_graph_path: str,
    valid_sample_graph_names: set[str],
) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported sample
    DuckDB graph names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        if name not in valid_sample_graph_names:
            raise Exception(f"Unrecognized graph name '{name}'")
        return pydough.parse_json_metadata_from_file(
            file_path=duckdb_sample_graph_path, graph_name=name
        )

    return impl


# Full per-table SELECT column lists for loading TPC-H data from SQLite into DuckDB.
# tpch.db stores table and column names in uppercase; DuckDB is case-insensitive
# so PyDough metadata using lowercase names still works.
# Explicit CASTs are needed because tpch.db declares decimal columns (e.g. C_ACCTBAL)
# as INTEGER in its SQLite schema — valid under SQLite's dynamic typing, but
# rejected by DuckDB's strict scanner when it finds a float in an INTEGER column.
_DUCKDB_TPCH_TABLE_SELECTS: dict[str, str] = {
    "NATION": (
        "CAST(N_NATIONKEY AS BIGINT) AS N_NATIONKEY, N_NAME, "
        "CAST(N_REGIONKEY AS BIGINT) AS N_REGIONKEY, N_COMMENT"
    ),
    "REGION": ("CAST(R_REGIONKEY AS BIGINT) AS R_REGIONKEY, R_NAME, R_COMMENT"),
    "PART": (
        "CAST(P_PARTKEY AS BIGINT) AS P_PARTKEY, P_NAME, P_MFGR, "
        "P_BRAND, P_TYPE, CAST(P_SIZE AS BIGINT) AS P_SIZE, "
        "P_CONTAINER, CAST(P_RETAILPRICE AS DOUBLE) AS P_RETAILPRICE, "
        "P_COMMENT"
    ),
    "SUPPLIER": (
        "CAST(S_SUPPKEY AS BIGINT) AS S_SUPPKEY, S_NAME, S_ADDRESS, "
        "CAST(S_NATIONKEY AS BIGINT) AS S_NATIONKEY, S_PHONE, "
        "CAST(S_ACCTBAL AS DOUBLE) AS S_ACCTBAL, S_COMMENT"
    ),
    "CUSTOMER": (
        "CAST(C_CUSTKEY AS BIGINT) AS C_CUSTKEY, C_NAME, C_ADDRESS, "
        "CAST(C_NATIONKEY AS BIGINT) AS C_NATIONKEY, C_PHONE, "
        "CAST(C_ACCTBAL AS DOUBLE) AS C_ACCTBAL, "
        "C_MKTSEGMENT, C_COMMENT"
    ),
    "ORDERS": (
        "CAST(O_ORDERKEY AS BIGINT) AS O_ORDERKEY, "
        "CAST(O_CUSTKEY AS BIGINT) AS O_CUSTKEY, O_ORDERSTATUS, "
        "CAST(O_TOTALPRICE AS DOUBLE) AS O_TOTALPRICE, "
        "CAST(O_ORDERDATE AS DATE) AS O_ORDERDATE, "
        "O_ORDERPRIORITY, O_CLERK, "
        "CAST(O_SHIPPRIORITY AS BIGINT) AS O_SHIPPRIORITY, O_COMMENT"
    ),
    "PARTSUPP": (
        "CAST(PS_PARTKEY AS BIGINT) AS PS_PARTKEY, "
        "CAST(PS_SUPPKEY AS BIGINT) AS PS_SUPPKEY, "
        "CAST(PS_AVAILQTY AS BIGINT) AS PS_AVAILQTY, "
        "CAST(PS_SUPPLYCOST AS DOUBLE) AS PS_SUPPLYCOST, PS_COMMENT"
    ),
    "LINEITEM": (
        "CAST(L_ORDERKEY AS BIGINT) AS L_ORDERKEY, "
        "CAST(L_PARTKEY AS BIGINT) AS L_PARTKEY, "
        "CAST(L_SUPPKEY AS BIGINT) AS L_SUPPKEY, "
        "CAST(L_LINENUMBER AS BIGINT) AS L_LINENUMBER, "
        "CAST(L_QUANTITY AS DOUBLE) AS L_QUANTITY, "
        "CAST(L_EXTENDEDPRICE AS DOUBLE) AS L_EXTENDEDPRICE, "
        "CAST(L_DISCOUNT AS DOUBLE) AS L_DISCOUNT, "
        "CAST(L_TAX AS DOUBLE) AS L_TAX, "
        "L_RETURNFLAG, L_LINESTATUS, "
        "CAST(L_SHIPDATE AS DATE) AS L_SHIPDATE, "
        "CAST(L_COMMITDATE AS DATE) AS L_COMMITDATE, "
        "CAST(L_RECEIPTDATE AS DATE) AS L_RECEIPTDATE, "
        "L_SHIPINSTRUCT, L_SHIPMODE, L_COMMENT"
    ),
}


@pytest.fixture(scope="session")
def duckdb_tpch_db(sqlite_tpch_db_path: str):
    """
    Create a DuckDB in-memory database loaded with the same TPC-H data as the
    SQLite fixture (tpch.db).

    NOTE: We intentionally load from the shared SQLite tpch.db rather than
    using DuckDB's built-in ``dbgen(sf=1)``.  DuckDB's embedded dbgen
    generates different random-text fields (``address``, ``comment``) than the
    standard TPC-H dbgen used to produce tpch.db and the cloud datasets
    (Snowflake, Postgres, MySQL).  Loading from tpch.db keeps the data
    identical across all dialects so that no test needs dialect-specific
    expected values solely because of random-text differences.

    We use DuckDB's SQLite scanner (``sqlite_all_varchar=true``) so all
    columns arrive as VARCHAR, then explicitly CAST every column to its
    correct DuckDB type.  See ``_DUCKDB_TPCH_TABLE_SELECTS`` for the casts.
    """
    import duckdb

    conn = duckdb.connect(database=":memory:")
    conn.execute("INSTALL sqlite; LOAD sqlite;")
    # Read all SQLite columns as VARCHAR so the scanner never hits a
    # type-mismatch on the misdeclared decimal columns.
    conn.execute("SET sqlite_all_varchar=true;")
    conn.execute(f"ATTACH '{sqlite_tpch_db_path}' AS _tpch_src (TYPE sqlite);")
    for tbl, cols in _DUCKDB_TPCH_TABLE_SELECTS.items():
        conn.execute(f"CREATE TABLE {tbl} AS SELECT {cols} FROM _tpch_src.{tbl};")
    conn.execute("DETACH _tpch_src;")
    # TPC-H Q15 recomputes the same SUM in two separate CTEs and compares
    # them with equality.  DuckDB's parallel aggregation can produce slightly
    # different floating-point results depending on thread ordering, causing
    # non-deterministic failures.  Single-threaded mode keeps results
    # deterministic for all tests.
    conn.execute("SET threads=1;")
    return conn


@pytest.fixture(scope="session")
def duckdb_tpch_db_context(duckdb_tpch_db) -> DatabaseContext:
    """This fixture is used to connect to the DuckDB TPCH database.

    Returns:
        DatabaseContext: The DuckDB TPCH database context.
    """
    return DatabaseContext(
        DatabaseConnection(duckdb_tpch_db, DatabaseDialect.DUCKDB),
        DatabaseDialect.DUCKDB,
    )


@pytest.fixture(scope="session")
def duckdb_defog_connection(sqlite_defog_connection: DatabaseContext):
    """
    Fixture used to connect to the DuckDB defog database.

    All six defog graphs (Broker, Dealership, DermTreatment, Ewallet,
    Academic, Restaurants) share the same in-memory connection

    We build the SQLite defog.db first (via setup_defog.sh), then read all
    tables from it using DuckDB's SQLite scanner.  Unlike the TPC-H fixture,
    no explicit CAST overrides are needed: the defog schema uses proper
    REAL/NUMERIC/DATE/TIMESTAMP declarations that the scanner maps correctly
    to DuckDB types without any type-mismatch errors.

    Depending on ``sqlite_defog_connection`` (rather than re-running
    ``setup_defog.sh`` here) ensures defog.db is built exactly once and
    guarantees this fixture runs after it.
    """
    import duckdb

    base_dir: str = os.path.dirname(os.path.dirname(__file__))
    defog_db_path: str = os.path.join(base_dir, "tests/gen_data/defog.db")
    conn: duckdb.DuckDBPyConnection = duckdb.connect(":memory:")
    conn.execute("INSTALL sqlite; LOAD sqlite;")
    conn.execute(f"ATTACH '{defog_db_path}' AS _defog_src (TYPE sqlite);")
    tables = conn.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_catalog = '_defog_src';"
    ).fetchall()
    for (table,) in tables:
        conn.execute(f"CREATE TABLE {table} AS SELECT * FROM _defog_src.{table};")
    conn.execute("DETACH _defog_src;")
    return DatabaseContext(
        DatabaseConnection(conn, DatabaseDialect.DUCKDB), DatabaseDialect.DUCKDB
    )


@pytest.fixture(scope="session")
def get_duckdb_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in DuckDB.

    DuckDB's in-memory default schema is ``main``, which matches the table
    paths already defined in ``duckdb_defog_graphs.json``. The DuckDB-specific
    file overrides dialect-incompatible macros (e.g. ADD_MONTHS) from the
    base SQLite ``defog_graphs.json``.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = (
            f"{os.path.dirname(__file__)}/test_metadata/duckdb_defog_graphs.json"
        )
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


def is_ci():
    """
    Detect if running inside CI (GitHub Actions sets this env var).
    """
    return os.getenv("GITHUB_ACTIONS", "false").lower() == "true"


def container_exists(name: str) -> bool:
    """
    Check if a Docker container with the given name exists.
    """
    result = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{.Names}}"],
        stdout=subprocess.PIPE,
        text=True,
    )
    return name in result.stdout.splitlines()


def container_is_running(name: str) -> bool:
    """
    Check if a Docker container with the given name is currently running.
    """
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"], stdout=subprocess.PIPE, text=True
    )
    return name in result.stdout.splitlines()


@pytest.fixture(scope="session")
def get_trino_graphs(trino_graph_path: str) -> graph_fetcher:
    """
    A function that takes in the name of a graph from the supported Trino graph
    names and returns the metadata for that PyDough graph.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        return pydough.parse_json_metadata_from_file(
            file_path=trino_graph_path, graph_name=name
        )

    return impl


@pytest.fixture(scope="session")
def get_trino_defog_graphs() -> graph_fetcher:
    """
    Returns the graphs for the defog database in Trino.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        path: str = f"{os.path.dirname(__file__)}/test_metadata/trino_defog_graphs.json"
        return pydough.parse_json_metadata_from_file(file_path=path, graph_name=name)

    return impl


MONGO_DOCKER_CONTAINER = "mongo_tpch_test"
MONGO_DOCKER_IMAGE = "bodoai1/pydough-mongo-tpch:latest"
MONGO_HOST = "127.0.0.1"
MONGO_PORT = 27017
MONGO_DB = "tpch"


@pytest.fixture(scope="session")
def mongo_docker_setup() -> None:
    """Set up the MongoDB Docker container for testing."""
    try:
        if not is_ci():
            if container_exists(MONGO_DOCKER_CONTAINER):
                if not container_is_running(MONGO_DOCKER_CONTAINER):
                    subprocess.run(
                        ["docker", "start", MONGO_DOCKER_CONTAINER], check=True
                    )
            else:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        MONGO_DOCKER_CONTAINER,
                        "-e",
                        f"MONGO_USER={os.getenv('MONGO_USER')}",
                        "-e",
                        f"MONGO_PASSWORD={os.getenv('MONGO_PASSWORD')}",
                        "-e",
                        "FILTER_TABLES=true",
                        "-e",
                        "TPCH_TABLES=region,supplier",
                        "-e",
                        "DEFOG_TABLES=sbCustomer,salespersons,payments_received,doctors,diagnoses,concomitant_meds,merchants,wallet_user_balance_daily,user_sessions,cite,domain_author,domain_keyword,keyword,publication_keyword,location",
                        "-p",
                        f"{MONGO_PORT}:27017",
                        MONGO_DOCKER_IMAGE,
                    ],
                    check=True,
                )
    except subprocess.CalledProcessError as e:
        pytest.fail(f"Failed to set up MongoDB Docker container: {e}")

    # Check import
    try:
        from pymongo import MongoClient
    except ImportError as e:
        raise RuntimeError("pymongo is not installed") from e

    # Wait for Mongo to be ready
    for _ in range(300):
        try:
            client = MongoClient(
                host=MONGO_HOST,
                port=MONGO_PORT,
                username=os.getenv("MONGO_USER"),
                password=os.getenv("MONGO_PASSWORD"),
                serverSelectionTimeoutMS=1000,
            )
            client.admin.command("ping")

            if MONGO_DB in client.list_database_names():
                client.close()
                break

        except Exception as e:
            print("Error connecting to MongoDB:", e)
            print(f"Waiting {_ + 1}/300 seconds for MongoDB...")
            time.sleep(1)
    else:
        subprocess.run(["docker", "rm", "-f", MONGO_DOCKER_CONTAINER])
        pytest.fail("MongoDB container did not become ready in time.")


CASSANDRA_DOCKER_CONTAINER = "cassandra_tpch_test"
CASSANDRA_DOCKER_IMAGE = "bodoai1/pydough-cassandra-tpch:latest"
CASSANDRA_HOST = "127.0.0.1"
CASSANDRA_PORT = 9042
CASSANDRA_KEYSPACE = "tpch"


@pytest.fixture(scope="session")
def cassandra_docker_setup() -> None:
    """Set up the Cassandra Docker container for testing."""
    try:
        if not is_ci():
            if container_exists(CASSANDRA_DOCKER_CONTAINER):
                if not container_is_running(CASSANDRA_DOCKER_CONTAINER):
                    subprocess.run(
                        ["docker", "start", CASSANDRA_DOCKER_CONTAINER], check=True
                    )
            else:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        CASSANDRA_DOCKER_CONTAINER,
                        "--memory=4g",
                        "--memory-swap=6g",
                        "-e",
                        "MAX_HEAP_SIZE=2G",
                        "-e",
                        "HEAP_NEWSIZE=512M",
                        "-e",
                        "CASSANDRA_CLUSTER_NAME=test",
                        "-e",
                        "CASSANDRA_DC=datacenter1",
                        "-e",
                        "CASSANDRA_RACK=rack1",
                        "-e",
                        "FILTER_TABLES=true",
                        "-e",
                        "TPCH_TABLES=partsupp,nation",
                        "-e",
                        "DEFOG_TABLES=sbDailyPrice,customers,sales,patients,treatments,adverse_events,coupons,wallet_merchant_balance_daily,user_setting_snapshot,conference,domain_conference,domain_publication,organization,writes,restaurant",
                        "-p",
                        f"{CASSANDRA_PORT}:9042",
                        CASSANDRA_DOCKER_IMAGE,
                    ],
                    check=True,
                )
    except subprocess.CalledProcessError as e:
        pytest.fail(f"Failed to set up Cassandra Docker container: {e}")

    # Check driver
    try:
        from cassandra.cluster import Cluster
    except ImportError as e:
        raise RuntimeError("cassandra-driver is not installed") from e

    # Wait for Cassandra to be ready
    for i in range(600):
        try:
            cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
            session = cluster.connect()

            rows = session.execute("SELECT keyspace_name FROM system_schema.keyspaces")

            keyspaces = [row.keyspace_name for row in rows]

            if CASSANDRA_KEYSPACE in keyspaces:
                session.shutdown()
                cluster.shutdown()
                break

            session.shutdown()
            cluster.shutdown()

        except Exception as e:
            print("Error connecting to Cassandra:", e)
            print(f"Waiting {i + 1}/600 seconds for Cassandra...")
            time.sleep(1)

    else:
        subprocess.run(["docker", "rm", "-f", CASSANDRA_DOCKER_CONTAINER])
        pytest.fail("Cassandra container did not become ready in time.")


TRINO_DOCKER_CONTAINER = "trino_tpch_test"
TRINO_DOCKER_IMAGE = "bodoai1/pydough-trino:latest"
TRINO_HOST = "127.0.0.1"
TRINO_PORT = "8080"
TRINO_USER = "root"
DOCKER_HOST = "host.docker.internal"
"""
    CONSTANTS for the Trino Docker container setup.
    - DOCKER_CONTAINER: The name of the Docker container.
    - DOCKER_IMAGE: The Docker image to use for the Trino container.
    - TRINO_HOST: The host address for Trino.
    - TRINO_PORT: The port on which Trino is exposed.
    - TRINO_USER: The username for accessing the Trino container.
    - DOCKER_HOST: The host address to use when connecting to other containers
      from within the Trino container.
"""


@pytest.fixture(scope="session")
def trino_docker_setup(
    mysql_docker_setup,
    postgres_docker_setup,
    mongo_docker_setup,
    cassandra_docker_setup,
) -> None:
    """
    Set up the Trino Docker container for testing. The Trino container
    depends on several other containers to be set up first, since it connects
    to them as data sources.
    """
    try:
        if not is_ci():
            if container_exists(TRINO_DOCKER_CONTAINER):
                if not container_is_running(TRINO_DOCKER_CONTAINER):
                    subprocess.run(
                        ["docker", "start", TRINO_DOCKER_CONTAINER], check=True
                    )
            else:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        TRINO_DOCKER_CONTAINER,
                        "-e",
                        f"MYSQL_HOST={DOCKER_HOST}",
                        "-e",
                        f"MYSQL_PORT={MYSQL_PORT}",
                        "-e",
                        f"MYSQL_USER={os.getenv('MYSQL_USERNAME')}",
                        "-e",
                        f"MYSQL_PASSWORD={os.getenv('MYSQL_PASSWORD')}",
                        "-e",
                        f"POSTGRES_HOST={DOCKER_HOST}",
                        "-e",
                        f"POSTGRES_PORT={POSTGRES_PORT}",
                        "-e",
                        f"POSTGRES_USER={os.getenv('POSTGRES_USER')}",
                        "-e",
                        f"POSTGRES_PASSWORD={os.getenv('POSTGRES_PASSWORD')}",
                        "-e",
                        f"POSTGRES_DB={POSTGRES_DB}",
                        "-e",
                        f"MONGO_HOST={DOCKER_HOST}",
                        "-e",
                        f"MONGO_PORT={MONGO_PORT}",
                        "-e",
                        f"MONGO_USER={os.getenv('MONGO_USER')}",
                        "-e",
                        f"MONGO_PASSWORD={os.getenv('MONGO_PASSWORD')}",
                        "-e",
                        f"CASSANDRA_HOST={DOCKER_HOST}",
                        "-e",
                        f"CASSANDRA_PORT={CASSANDRA_PORT}",
                        "-e",
                        "CASSANDRA_DC=datacenter1",
                        "-p",
                        f"{TRINO_PORT}:8080",
                        TRINO_DOCKER_IMAGE,
                    ],
                    check=True,
                )
    except subprocess.CalledProcessError as e:
        pytest.fail(f"Failed to set up Trino Docker container: {e}")

    # Check import is successful
    try:
        import trino
    except ImportError as e:
        raise RuntimeError("trino is not installed") from e

    # Wait for Trino to be ready for 3 minutes max
    for i in range(180):
        try:
            conn = trino.dbapi.connect(
                host=TRINO_HOST,
                port=TRINO_PORT,
                user=TRINO_USER,
            )
            cur = conn.cursor()
            cur.execute("SHOW CATALOGS")
            cur.fetchone()
            conn.close()
            break
        except Exception as e:
            print("Error occurred while connecting to Trino:", e)
            print(f"Waiting {i + 1}/180 seconds for Trino to be ready...")
            time.sleep(1)
    else:
        subprocess.run(["docker", "rm", "-f", POSTGRES_DOCKER_CONTAINER])
        pytest.fail("Postgres container did not become ready in time.")


@pytest.fixture(scope="session")
def trino_conn_db_context(trino_docker_setup) -> DatabaseContext:
    """
    This fixture is used to connect to the Trino TPCH database using
    a connection object.
    Returns a DatabaseContext for the Trino TPCH database.
    """
    import trino

    connection: trino.dbapi.Connection = trino.dbapi.connect(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        timezone="UTC",
    )

    return load_database_context("trino", connection=connection)


@pytest.fixture(scope="session")
def trino_params_tpch_db_context(trino_docker_setup) -> DatabaseContext:
    """
    This fixture is used to connect to the Trino TPCH database using
    parameters instead of a connection object.
    Return a DatabaseContext for the Trino TPCH database.
    """
    return load_database_context(
        "trino",
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        timezone="UTC",
    )


MYSQL_ENVS = ["MYSQL_USERNAME", "MYSQL_PASSWORD"]
"""
The MySQL environment variables required for connection.
- `MYSQL_USERNAME`: The username for MySQL.
- `MYSQL_PASSWORD`: The password for MySQL.
"""


@pytest.fixture(scope="session")
def require_mysql_env() -> None:
    """
    Checks whether all required MySQL environment variables are set.
    """
    if not all(os.getenv(var) is not None for var in MYSQL_ENVS):
        pytest.skip("Skipping MySQL tests: environment variables not set.")


MYSQL_DOCKER_CONTAINER = "mysql_tpch_test"
MYSQL_DOCKER_IMAGE = "bodoai1/pydough-mysql-tpch:latest"
MYSQL_HOST = "127.0.0.1"
MYSQL_PORT = "3306"
MYSQL_DB = "tpch"
"""
    CONSTANTS for the MySQL Docker container setup.
    - DOCKER_CONTAINER: The name of the Docker container.
    - DOCKER_IMAGE: The Docker image to use for the MySQL container.
    - MYSQL_HOST: The host address for MySQL.
    - MYSQL_PORT: The port on which MySQL is exposed.
    - MYSQL_DB: The name of the TPCH database in MySQL.
"""


@pytest.fixture(scope="session")
def mysql_docker_setup() -> None:
    """Set up the MySQL Docker container for testing."""
    try:
        if not is_ci():
            if container_exists(MYSQL_DOCKER_CONTAINER):
                if not container_is_running(MYSQL_DOCKER_CONTAINER):
                    subprocess.run(
                        ["docker", "start", MYSQL_DOCKER_CONTAINER], check=True
                    )
            else:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        MYSQL_DOCKER_CONTAINER,
                        "-e",
                        f"MYSQL_ROOT_PASSWORD={os.getenv('MYSQL_PASSWORD')}",
                        "-p",
                        f"{MYSQL_PORT}:3306",
                        MYSQL_DOCKER_IMAGE,
                    ],
                    check=True,
                )
    except subprocess.CalledProcessError as e:
        pytest.fail(f"Failed to set up MySQL Docker container: {e}")

    # Check import is successful
    try:
        import mysql.connector as mysql_connector
    except ImportError as e:
        raise RuntimeError("mysql-connector-python is not installed") from e

    # Wait for MySQL to be ready for 3 minutes
    for _ in range(180):
        try:
            conn = mysql_connector.connect(
                host=MYSQL_HOST,
                port=MYSQL_PORT,
                user=os.getenv("MYSQL_USERNAME"),
                password=os.getenv("MYSQL_PASSWORD"),
                database=MYSQL_DB,
            )
            conn.close()
            break
        except mysql_connector.Error as e:
            print("Error occurred while connecting to MySQL:", e)
            print(f"Waiting {_ + 1}/180 seconds for MySQL to be ready...")
            time.sleep(1)
    else:
        subprocess.run(["docker", "rm", "-f", MYSQL_DOCKER_CONTAINER])
        pytest.fail("MySQL container did not become ready in time.")


@pytest.fixture(scope="session")
def mysql_conn_db_context(
    require_mysql_env, mysql_docker_setup
) -> Callable[[str], DatabaseContext]:
    """
    This fixture is used to connect to the MySQL TPCH database using
    a connection object.
    Returns a DatabaseContext for the MySQL TPCH database.
    """
    # The first time, set up the defog data
    import mysql.connector as mysql_connector

    @cache
    def _impl(database_name: str) -> DatabaseContext:
        mysql_username = os.getenv("MYSQL_USERNAME")
        mysql_password = os.getenv("MYSQL_PASSWORD")
        mysql_db = database_name
        mysql_host = MYSQL_HOST

        connection: mysql_connector.connection.MySQLConnection = (
            mysql_connector.connect(
                user=mysql_username,
                password=mysql_password,
                host=mysql_host,
                database=mysql_db,
            )
        )
        return load_database_context(
            "mysql",
            connection=connection,
        )

    return _impl


@pytest.fixture(scope="session")
def mysql_params_tpch_db_context(
    require_mysql_env, mysql_docker_setup
) -> DatabaseContext:
    """
    This fixture is used to connect to the MySQL TPCH database using
    parameters instead of a connection object.
    Returns a DatabaseContext for the MySQL TPCH database.
    """

    mysql_username = os.getenv("MYSQL_USERNAME")
    mysql_password = os.getenv("MYSQL_PASSWORD")
    mysql_db = MYSQL_DB
    mysql_host = MYSQL_HOST

    return load_database_context(
        "mysql",
        user=mysql_username,
        password=mysql_password,
        host=mysql_host,
        database=mysql_db,
    )


POSTGRES_ENVS = ["POSTGRES_USER", "POSTGRES_PASSWORD"]
"""
    Postgres environment variables required for connection.
    `POSTGRES_USER`: The username for Postgres.
    `POSTGRES_PASSWORD`: The password for Postgres.
"""


@pytest.fixture(scope="session")
def require_postgres_env() -> None:
    """
    Check if the Postgres environment variables are set. Allowing empty strings.
    Returns:
        bool: True if all required Postgres environment variables are set, False otherwise.
    """
    if not all(os.getenv(var) is not None for var in POSTGRES_ENVS):
        pytest.skip("Skipping Postgres tests: environment variables not set.")


POSTGRES_DOCKER_CONTAINER = "postgres_tpch_test"
POSTGRES_DOCKER_IMAGE = "bodoai1/pydough-postgres-tpch:latest"
POSTGRES_HOST = "127.0.0.1"
POSTGRES_PORT = 5432
POSTGRES_DB = "pydough_test"
"""
    CONSTANTS for the Postgres Docker container setup.
    - DOCKER_CONTAINER: The name of the Docker container.
    - DOCKER_IMAGE: The Docker image to use for the Postgres container.
    - POSTGRES_HOST: The host address for Postgres.
    - POSTGRES_PORT: The port on which Postgres is exposed.
    - POSTGRES_DB: The name of the TPCH database in Postgres.
"""


@pytest.fixture(scope="session")
def postgres_docker_setup() -> None:
    """Set up the Postgres Docker container for testing."""
    try:
        if not is_ci():
            if container_exists(POSTGRES_DOCKER_CONTAINER):
                if not container_is_running(POSTGRES_DOCKER_CONTAINER):
                    subprocess.run(
                        ["docker", "start", POSTGRES_DOCKER_CONTAINER], check=True
                    )
            else:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        POSTGRES_DOCKER_CONTAINER,
                        "-e",
                        f"POSTGRES_PASSWORD={os.getenv('POSTGRES_PASSWORD')}",
                        "-p",
                        f"{POSTGRES_PORT}:5432",
                        POSTGRES_DOCKER_IMAGE,
                    ],
                    check=True,
                )
    except subprocess.CalledProcessError as e:
        pytest.fail(f"Failed to set up Postgres Docker container: {e}")

    # Check import is successful
    try:
        import psycopg2
    except ImportError as e:
        raise RuntimeError("psycopg2 is not installed") from e

    # Wait for Postgres to be ready for 3 minutes max
    for _ in range(180):
        try:
            conn = psycopg2.connect(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                user=os.getenv("POSTGRES_USER"),
                password=os.getenv("POSTGRES_PASSWORD"),
                database=POSTGRES_DB,
            )
            conn.close()
            break
        except psycopg2.Error as e:
            print("Error occurred while connecting to Postgres:", e)
            print(f"Waiting {_ + 1}/180 seconds for Postgres to be ready...")
            time.sleep(1)
    else:
        subprocess.run(["docker", "rm", "-f", POSTGRES_DOCKER_CONTAINER])
        pytest.fail("Postgres container did not become ready in time.")


@pytest.fixture
def postgres_conn_db_context(
    require_postgres_env,
    postgres_docker_setup,
) -> DatabaseContext:
    """
    This fixture is used to connect to the Postgres TPCH database using
    a connection object.
    Returns a DatabaseContext for the Postgres TPCH database.
    """
    import psycopg2

    postgres_user: str | None = os.getenv("POSTGRES_USER")
    postgres_password: str | None = os.getenv("POSTGRES_PASSWORD")
    postgres_db: str = POSTGRES_DB
    postgres_host: str = POSTGRES_HOST
    postgres_port: int = POSTGRES_PORT
    connection: psycopg2.extensions.connection = psycopg2.connect(
        dbname=postgres_db,
        user=postgres_user,
        password=postgres_password,
        host=postgres_host,
        port=postgres_port,
    )
    # Enable autocommit to avoid transaction conflicts with DDL operations
    # like CREATE TEMPORARY TABLE. Without this, psycopg2 starts an implicit
    # transaction that can hold locks and block DDL.
    connection.autocommit = True

    return load_database_context(
        "postgres",
        connection=connection,
    )


@pytest.fixture
def postgres_params_tpch_db_context(
    require_postgres_env, postgres_docker_setup
) -> DatabaseContext:
    """
    This fixture is used to connect to the Postgres TPCH database using
    parameters instead of a connection object.
    Returns a DatabaseContext for the Postgres TPCH database.
    """

    postgres_user: str | None = os.getenv("POSTGRES_USER")
    postgres_password: str | None = os.getenv("POSTGRES_PASSWORD")
    postgres_tpch_db: str = POSTGRES_DB
    postgres_host: str = POSTGRES_HOST
    postgres_port: int = POSTGRES_PORT

    return load_database_context(
        "postgres",
        dbname=postgres_tpch_db,
        user=postgres_user,
        password=postgres_password,
        host=postgres_host,
        port=postgres_port,
    )


ORACLE_ENVS = ["ORACLE_PASSWORD"]
"""
    Oracle environment variables required for connection.
    `ORACLE_PASSWORD`: The password for Oracle.
"""


@pytest.fixture(scope="session")
def require_oracle_env() -> None:
    """
    Check if the Oracle environment variables are set. Allowing empty strings.
    Returns:
        bool: True if all required Oracle environment variables are set, False otherwise.
    """
    if not all(os.getenv(var) is not None for var in ORACLE_ENVS):
        pytest.skip("Skipping Oracle tests: environment variables not set.")


ORACLE_DOCKER_CONTAINER = "oracle_tpch_test"
ORACLE_DOCKER_IMAGE = "bodoai1/pydough-oracle-tpch:latest"
ORACLE_HOST = "127.0.0.1"
ORACLE_PORT = 1521
"""
    CONSTANTS for the Oracle Docker container setup.
    - ORACLE_DOCKER_CONTAINER: The name of the Docker container.
    - ORACLE_DOCKER_IMAGE: The Docker image to use for the Oracle container.
    - ORACLE_HOST: The host address for Oracle.
    - ORACLE_PORT: The port on which Oracle is exposed.
"""


@pytest.fixture(scope="session")
def oracle_docker_setup() -> None:
    """Set up the Oracle Docker container for testing."""
    try:
        if not is_ci():
            if container_exists(ORACLE_DOCKER_CONTAINER):
                if not container_is_running(ORACLE_DOCKER_CONTAINER):
                    subprocess.run(
                        ["docker", "start", ORACLE_DOCKER_CONTAINER], check=True
                    )
            else:
                subprocess.run(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        ORACLE_DOCKER_CONTAINER,
                        "--platform",
                        "linux/amd64",
                        "-p",
                        f"{ORACLE_PORT}:{ORACLE_PORT}",
                        "-e",
                        f"ORACLE_PWD={os.getenv('ORACLE_PASSWORD')}",
                        ORACLE_DOCKER_IMAGE,
                    ],
                    check=True,
                )
    except subprocess.CalledProcessError as e:
        pytest.fail(f"Failed to set up Oracle Docker container: {e}")

    # Check import is successful
    try:
        import oracledb
    except ImportError as e:
        raise RuntimeError("python-oracledb is not installed") from e

    # Wait for Oracle to be ready for 10 minutes max
    # Check for keywords (last created schema)
    conn: oracledb.Connection | None = None
    for _ in range(600):
        try:
            if not conn:
                conn = oracledb.connect(
                    user="tpch",
                    password=os.getenv("ORACLE_PASSWORD"),
                    host=ORACLE_HOST,
                    port=ORACLE_PORT,
                    service_name="FREEPDB1",
                )

            # Checking the last last table of keywords was loaded correctly
            # before running the test
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM lineitem")
            row = cur.fetchone()
            if row and row[0] == 6001215:
                conn.close()
                break
            else:
                print(f"Waiting {_ + 1}/600 seconds for data to be load...")
                time.sleep(1)

        except oracledb.Error as e:
            print("Error occurred while connecting to Oracle:", e)
            print(f"Waiting {_ + 1}/600 seconds for Oracle to be ready...")
            time.sleep(1)
    else:
        subprocess.run(["docker", "rm", "-f", ORACLE_DOCKER_CONTAINER])
        pytest.fail(
            f"Oracle container did not become ready in time. Waited {_}/600 seconds"
        )


@pytest.fixture(scope="session")
def oracle_conn_db_context(
    require_oracle_env, oracle_docker_setup
) -> Callable[[str], DatabaseContext]:
    """
    This fixture is used to connect to the Oracle TPCH/Defog database using
    a connection object.
    Returns a DatabaseContext for the Oracle TPCH/Defog database.
    """
    import oracledb

    @cache
    def _impl(oracle_user: str) -> DatabaseContext:
        oracle_password = os.getenv("ORACLE_PASSWORD")

        connection: oracledb.Connection = oracledb.connect(
            user=oracle_user,
            password=oracle_password,
            host=ORACLE_HOST,
            port=ORACLE_PORT,
            service_name="FREEPDB1",
        )
        return load_database_context(
            "oracle",
            connection=connection,
        )

    return _impl


@pytest.fixture
def oracle_params_tpch_db_context(
    require_oracle_env, oracle_docker_setup
) -> DatabaseContext:
    """
    This fixture is used to connect to the oracle TPCH database using
    parameters instead of a connection object.
    Returns a DatabaseContext for the oracle TPCH database.
    """
    oracle_password: str | None = os.getenv("ORACLE_PASSWORD")

    return load_database_context(
        "oracle",
        user="tpch",
        password=oracle_password,
        host=ORACLE_HOST,
        port=ORACLE_PORT,
        service_name="FREEPDB1",
    )


@pytest.fixture(scope="session")
def get_pagerank_graph() -> graph_fetcher:
    """
    A function that returns the graph used for PageRank calculations. The same
    graph is used for all PageRank tests, but different databases are used that
    adhere to the same table schema setup that the graph invokes.
    """

    @cache
    def impl(name: str) -> GraphMetadata:
        return pydough.parse_json_metadata_from_file(
            file_path=f"{os.path.dirname(__file__)}/test_metadata/pagerank_graphs.json",
            graph_name="PAGERANK",
        )

    return impl


@pytest.fixture(scope="session")
def sqlite_pagerank_db_contexts() -> dict[str, DatabaseContext]:
    """
    Returns the SQLITE database contexts for the various pagerank database.
    This is returned as a dictionary mapping the name of the database to the
    DatabaseContext for that database, all of which adhere to the same
    schema structure assumed by the PAGERANK graph.
    """
    # Setup the directory to be the main PyDough directory.
    base_dir: str = os.path.dirname(os.path.dirname(__file__))

    # Setup each of the the pagerank databases using the configurations.
    result: dict[str, DatabaseContext] = {}
    for name, nodes, edges in pagerank_configs():
        # Create the database and ensure it is empty.
        subprocess.run(
            f"cd tests; rm -fv gen_data/{name.lower()}.db; sqlite3 gen_data/{name.lower()}.db < gen_data/init_pagerank.sql",
            shell=True,
        )
        path: str = os.path.join(base_dir, f"tests/gen_data/{name.lower()}.db")
        connection: sqlite3.Connection = sqlite3.connect(path)

        # Fill the tables of the database using the nodes/edges, then store the
        # database context in the result.
        gen_pagerank_records(connection, nodes, edges)
        result[name] = DatabaseContext(
            DatabaseConnection(connection, DatabaseDialect.SQLITE),
            DatabaseDialect.SQLITE,
        )
    return result


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q1,
                "TPCH",
                tpch_q1_output,
                "tpch_q1",
            ),
            id="tpch_q1",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q2,
                "TPCH",
                tpch_q2_output,
                "tpch_q2",
            ),
            id="tpch_q2",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q3,
                "TPCH",
                tpch_q3_output,
                "tpch_q3",
            ),
            id="tpch_q3",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q4,
                "TPCH",
                tpch_q4_output,
                "tpch_q4",
            ),
            id="tpch_q4",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q5,
                "TPCH",
                tpch_q5_output,
                "tpch_q5",
            ),
            id="tpch_q5",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q6,
                "TPCH",
                tpch_q6_output,
                "tpch_q6",
            ),
            id="tpch_q6",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q7,
                "TPCH",
                tpch_q7_output,
                "tpch_q7",
            ),
            id="tpch_q7",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q8,
                "TPCH",
                tpch_q8_output,
                "tpch_q8",
            ),
            id="tpch_q8",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q9,
                "TPCH",
                tpch_q9_output,
                "tpch_q9",
            ),
            id="tpch_q9",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q10,
                "TPCH",
                tpch_q10_output,
                "tpch_q10",
            ),
            id="tpch_q10",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q11,
                "TPCH",
                tpch_q11_output,
                "tpch_q11",
            ),
            id="tpch_q11",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q12,
                "TPCH",
                tpch_q12_output,
                "tpch_q12",
            ),
            id="tpch_q12",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q13,
                "TPCH",
                tpch_q13_output,
                "tpch_q13",
            ),
            id="tpch_q13",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q14,
                "TPCH",
                tpch_q14_output,
                "tpch_q14",
            ),
            id="tpch_q14",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q15,
                "TPCH",
                tpch_q15_output,
                "tpch_q15",
            ),
            id="tpch_q15",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q16,
                "TPCH",
                tpch_q16_output,
                "tpch_q16",
            ),
            id="tpch_q16",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q17,
                "TPCH",
                tpch_q17_output,
                "tpch_q17",
            ),
            id="tpch_q17",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q18,
                "TPCH",
                tpch_q18_output,
                "tpch_q18",
            ),
            id="tpch_q18",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q19,
                "TPCH",
                tpch_q19_output,
                "tpch_q19",
            ),
            id="tpch_q19",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q20,
                "TPCH",
                tpch_q20_output,
                "tpch_q20",
            ),
            id="tpch_q20",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q21,
                "TPCH",
                tpch_q21_output,
                "tpch_q21",
            ),
            id="tpch_q21",
        ),
        pytest.param(
            PyDoughPandasTest(
                impl_tpch_q22,
                "TPCH",
                tpch_q22_output,
                "tpch_q22",
            ),
            id="tpch_q22",
        ),
        pytest.param(
            # Smoke test covering slicing, INTEGER, GETPART, SMALLEST, FIND,
            # JOIN_STRINGS, LPAD, RPAD, STRING, REPLACE, LOWER, UPPER,
            # LARGEST, STRIP, SQRT and ROUND.
            PyDoughPandasTest(
                "result = parts.CALCULATE("
                " key,"
                " a=INTEGER(JOIN_STRINGS('', brand[-2:], brand[7:], brand[-2:-1])),"
                " b=UPPER(SMALLEST(GETPART(name, ' ', 2), GETPART(name, ' ', -1))),"
                " c=STRIP(name[:2], 'o'),"
                " d=LPAD(STRING(size), 3, '0'),"
                " e=RPAD(STRING(size), 3, '0'),"
                " f=REPLACE(manufacturer, 'Manufacturer#', 'm'),"
                " g=REPLACE(LOWER(container), ' '),"
                " h=STRCOUNT(name, 'o') + (FIND(name, 'o') / 100.0),"
                " i=ROUND(SQRT(LARGEST(size, 10)), 3),"
                ").TOP_K(5, by=key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": range(1, 6),
                        "a": [1331, 1331, 4224, 3443, 3223],
                        "b": ["LACE", "SADDLE", "CORNSILK", "CHOCOLATE", "BROWN"],
                        "c": ["g", "bl", "sp", "c", "f"],
                        "d": ["007", "001", "021", "014", "015"],
                        "e": ["700", "100", "210", "140", "150"],
                        "f": ["m1", "m1", "m4", "m3", "m3"],
                        "g": ["jumbopkg", "lgcase", "wrapcase", "meddrum", "smpkg"],
                        "h": [4.01, 1.23, 2.17, 5.01, 3.01],
                        "i": [3.162, 3.162, 4.583, 3.742, 3.873],
                    }
                ),
                "smoke_a",
            ),
            id="smoke_a",
        ),
        pytest.param(
            # Smoke test covering YEAR, QUARTER, MONTH, DAY, HOUR, MINUTE,
            # SECOND, start of year, start of quarter, start of month, start of
            # week, start of day, start of hour, start of minute, ±years,
            # ±quarters, ±months, ±weeks, ±days, ±hours, ±minutes, ±seconds,
            # DAYNAME, MONTHNAME, DATEDIFF (year, month, day, week, hour, minute, second),
            # DAYOFWEEK, JOIN_STRINGS.
            PyDoughPandasTest(
                "result = orders.WHERE("
                " STARTSWITH(order_priority, '3')"
                " & ENDSWITH(clerk, '5')"
                " & CONTAINS(comment, 'fo')"
                ").CALCULATE("
                " key,"
                " a=JOIN_STRINGS('_', YEAR(order_date), QUARTER(order_date), MONTH(order_date), DAY(order_date)),"
                " b=JOIN_STRINGS(':', DAYNAME(order_date), DAYOFWEEK(order_date)),"
                " c=DATETIME(order_date, 'start of year', '+6 months', '-13 days'),"
                " d=DATETIME(order_date, 'start of quarter', '+1 year', '+25 hours'),"
                " e=DATETIME('2025-01-01 12:35:13', 'start of minute'),"
                " f=DATETIME('2025-01-01 12:35:13', 'start of hour', '+2 quarters', '+3 weeks'),"
                " g=DATETIME('2025-01-01 12:35:13', 'start of day'),"
                " h=JOIN_STRINGS(';', HOUR('2025-01-01 12:35:13'), MINUTE(DATETIME('2025-01-01 12:35:13', '+45 minutes')), SECOND(DATETIME('2025-01-01 12:35:13', '-7 seconds'))),"
                " i=DATEDIFF('years', '1993-05-25 12:45:36', order_date),"
                " j=DATEDIFF('quarters', '1993-05-25 12:45:36', order_date),"
                " k=DATEDIFF('months', '1993-05-25 12:45:36', order_date),"
                " l=DATEDIFF('weeks', '1993-05-25 12:45:36', order_date),"
                " m=DATEDIFF('days', '1993-05-25 12:45:36', order_date),"
                " n=DATEDIFF('hours', '1993-05-25 12:45:36', order_date),"
                " o=DATEDIFF('minutes', '1993-05-25 12:45:36', order_date),"
                " p=DATEDIFF('seconds', '1993-05-25 12:45:36', order_date),"
                " q=DATETIME(order_date, 'start of week'),"
                " r=JOIN_STRINGS(':', MONTHNAME(order_date), MONTHNAME(DATETIME(order_date, '+3 months')), MONTHNAME(DATETIME(order_date, '-2 MONTH'))),"
                ").TOP_K(5, by=key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [131, 834, 4677, 7430, 8065],
                        "a": [
                            "1994_2_6_8",
                            "1994_2_5_23",
                            "1998_1_2_21",
                            "1993_2_6_9",
                            "1992_4_10_22",
                        ],
                        "b": [
                            "Wednesday:3",
                            "Monday:1",
                            "Saturday:6",
                            "Wednesday:3",
                            "Thursday:4",
                        ],
                        "c": [
                            "1994-06-18",
                            "1994-06-18",
                            "1998-06-18",
                            "1993-06-18",
                            "1992-06-18",
                        ],
                        "d": [
                            "1995-04-02 01:00:00",
                            "1995-04-02 01:00:00",
                            "1999-01-02 01:00:00",
                            "1994-04-02 01:00:00",
                            "1993-10-02 01:00:00",
                        ],
                        "e": ["2025-01-01 12:35:00"] * 5,
                        "f": ["2025-07-22 12:00:00"] * 5,
                        "g": ["2025-01-01"] * 5,
                        "h": ["12;20;6"] * 5,
                        "i": [1, 1, 5, 0, -1],
                        "j": [4, 4, 19, 0, -2],
                        "k": [13, 12, 57, 1, -7],
                        "l": [54, 52, 247, 2, -31],
                        "m": [379, 363, 1733, 15, -215],
                        "n": [9084, 8700, 41580, 348, -5172],
                        "o": [544995, 521955, 2494755, 20835, -310365],
                        "p": [32699664, 31317264, 149685264, 1250064, -18621936],
                        "q": [
                            "1994-06-05",
                            "1994-05-22",
                            "1998-02-15",
                            "1993-06-06",
                            "1992-10-18",
                        ],
                        "r": [
                            "Jun:Sep:Apr",
                            "May:Aug:Mar",
                            "Feb:May:Dec",
                            "Jun:Sep:Apr",
                            "Oct:Jan:Aug",
                        ],
                    }
                ),
                "smoke_b",
            ),
            id="smoke_b",
        ),
        pytest.param(
            # Smoke test covering SUM, COUNT, NDISTINCT, AVG, MIN, MAX,
            # ANYTHING, VAR, STD, ABS, FLOOR, CEIL, KEEP_IF, DEFAULT_TO,
            # PRESENT, ABSENT, ROUND, MEDIAN and QUANTILE.
            PyDoughPandasTest(
                "result = TPCH.CALCULATE("
                " a=COUNT(customers),"
                " b=SUM(FLOOR(customers.account_balance)),"
                " c=SUM(CEIL(customers.account_balance)),"
                " d=NDISTINCT(customers.market_segment),"
                " e=ROUND(AVG(ABS(customers.account_balance)), 4),"
                " f=MIN(customers.account_balance),"
                " g=MAX(customers.account_balance),"
                " h=ANYTHING(customers.name[:1]),"
                " i=COUNT(KEEP_IF(customers.account_balance, customers.account_balance > 0)),"
                " j=CEIL(VAR(KEEP_IF(customers.account_balance, customers.account_balance > 0), type='population')),"
                " k=ROUND(VAR(KEEP_IF(customers.account_balance, customers.account_balance < 0), type='sample'), 4),"
                " l=FLOOR(STD(KEEP_IF(customers.account_balance, customers.account_balance < 0), type='population')),"
                " m=ROUND(STD(KEEP_IF(customers.account_balance, customers.account_balance > 0), type='sample'), 4),"
                " n=ROUND(AVG(DEFAULT_TO(KEEP_IF(customers.account_balance, customers.account_balance > 0), 0)), 2),"
                " o=SUM(PRESENT(KEEP_IF(customers.account_balance, customers.account_balance > 1000))),"
                " p=SUM(ABSENT(KEEP_IF(customers.account_balance, customers.account_balance > 1000))),"
                " q=QUANTILE(customers.account_balance, 0.2),"
                " r=MEDIAN(customers.account_balance),"
                ")",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "a": [150000],
                        "b": [674252474],
                        "c": [674401000],
                        "d": [5],
                        "e": [4586.6834],
                        "f": [-999.99],
                        "g": [9999.99],
                        "h": ["C"],
                        "i": [136308],
                        "j": [8322120],
                        "k": [83910.7228],
                        "l": [289],
                        "m": [2884.819],
                        "n": [4541.1],
                        "o": [122881],
                        "p": [27119],
                        "q": [1215.91],
                        "r": [4477.3],
                    }
                ),
                "smoke_c",
            ),
            id="smoke_c",
        ),
        pytest.param(
            # Smoke test covering RANKING, RELSUM, RELAVG, RELCOUNT, RELSIZE,
            # PERCENTILE, PREV, NEXT.
            PyDoughPandasTest(
                "result = nations.WHERE(region.name == 'ASIA').customers.CALCULATE("
                " key,"
                " a=RANKING(by=(account_balance.ASC(), key.ASC())),"
                " b=RANKING(by=(account_balance.ASC(), key.ASC()), per='nations'),"
                " c=RANKING(by=market_segment.ASC(), allow_ties=True),"
                " d=RANKING(by=market_segment.ASC(), allow_ties=True, dense=True),"
                " e=PERCENTILE(by=(account_balance.ASC(), key.ASC())),"
                " f=PERCENTILE(by=(account_balance.ASC(), key.ASC()), n_buckets=12, per='nations'),"
                " g=PREV(key, by=key.ASC()),"
                " h=PREV(key, n=2, default=42, by=key.ASC(), per='nations'),"
                " i=NEXT(key, by=key.ASC()),"
                " j=NEXT(key, n=6000, by=key.ASC(), per='nations'),"
                " k=RELSUM(account_balance, per='nations'),"
                " l=RELSUM(account_balance, by=key.ASC(), cumulative=True),"
                " m=ROUND(RELAVG(account_balance), 2),"
                " n=ROUND(RELAVG(account_balance, per='nations', by=key.ASC(), frame=(None, -1)), 2),"
                " o=RELCOUNT(KEEP_IF(account_balance, account_balance > 0)),"
                " p=RELSIZE(),"
                ")"
                ".TOP_K(10, by=key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": [7, 9, 19, 21, 25, 28, 36, 37, 38, 45],
                        "a": [
                            29000,
                            25596,
                            27275,
                            6657,
                            22305,
                            5509,
                            16404,
                            246,
                            20106,
                            30146,
                        ],
                        "b": [5803, 5081, 5465, 1367, 4416, 1119, 3265, 53, 3975, 6156],
                        "c": [
                            1,
                            12012,
                            18100,
                            24087,
                            12012,
                            12012,
                            5924,
                            12012,
                            18100,
                            1,
                        ],
                        "d": [1, 3, 4, 5, 3, 3, 2, 3, 4, 1],
                        "e": [97, 85, 91, 23, 74, 19, 55, 1, 67, 100],
                        "f": [12, 11, 11, 3, 9, 3, 7, 1, 9, 12],
                        "g": [None, 7, 9, 19, 21, 25, 28, 36, 37, 38],
                        "h": [42, 42, 42, 42, 42, 9, 42, 21, 42, 42],
                        "i": [9, 19, 21, 25, 28, 36, 37, 38, 45, 51],
                        "j": [
                            149394,
                            149030,
                            149411,
                            149032,
                            None,
                            149036,
                            149751,
                            149062,
                            None,
                            146097,
                        ],
                        "k": [
                            26740212.13,
                            27293627.48,
                            26740212.13,
                            27293627.48,
                            26898468.71,
                            27293627.48,
                            27081997.67,
                            27293627.48,
                            26898468.71,
                            27930482.5,
                        ],
                        "l": [
                            9561.95,
                            17886.02,
                            26800.73,
                            28228.98,
                            35362.68,
                            36369.86,
                            41357.13,
                            40439.38,
                            46784.49,
                            56767.87,
                        ],
                        "m": [4504.02] * 10,
                        "n": [
                            None,
                            None,
                            9561.95,
                            8324.07,
                            None,
                            4876.16,
                            None,
                            3586.5,
                            7133.7,
                            None,
                        ],
                        "o": [27454] * 10,
                        "p": [30183] * 10,
                    }
                ),
                "smoke_d",
            ),
            id="smoke_d",
        ),
    ],
)
def tpch_pipeline_test_data(request) -> PyDoughPandasTest:
    """
    Test data for e2e tests for the 22 TPC-H queries, as well as some additional
    smoke tests to ensure various functions work as-intended. Returns an
    instance of PyDoughPandasTest containing information about the test.
    """
    return request.param


@pytest.fixture(
    params=[
        pytest.param(
            PyDoughPandasTest(
                "result = customers.CALCULATE("
                "key,"
                "name[:],"
                "phone,"
                "next_digits=phone[3:6],"
                "country_code=phone[:3],"
                "name_without_first_char=name[1:],"
                "last_digit=phone[-1:],"
                "name_without_start_and_end_char=name[1:-1],"
                "phone_without_last_5_chars=phone[:-5],"
                "name_second_to_last_char=name[-2:-1],"
                "cust_number=name[-10:18]"
                ").TOP_K(5, by=key.ASC())",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "key": list(range(1, 6)),
                        "name": [
                            "Customer#000000001",
                            "Customer#000000002",
                            "Customer#000000003",
                            "Customer#000000004",
                            "Customer#000000005",
                        ],
                        "phone": [
                            "25-989-741-2988",
                            "23-768-687-3665",
                            "11-719-748-3364",
                            "14-128-190-5944",
                            "13-750-942-6364",
                        ],
                        "next_digits": [
                            "989",
                            "768",
                            "719",
                            "128",
                            "750",
                        ],
                        "country_code": ["25-", "23-", "11-", "14-", "13-"],
                        "name_without_first_char": [
                            "ustomer#000000001",
                            "ustomer#000000002",
                            "ustomer#000000003",
                            "ustomer#000000004",
                            "ustomer#000000005",
                        ],
                        "last_digit": ["8", "5", "4", "4", "4"],
                        "name_without_start_and_end_char": [
                            "ustomer#00000000",
                            "ustomer#00000000",
                            "ustomer#00000000",
                            "ustomer#00000000",
                            "ustomer#00000000",
                        ],
                        "phone_without_last_5_chars": [
                            "25-989-741",
                            "23-768-687",
                            "11-719-748",
                            "14-128-190",
                            "13-750-942",
                        ],
                        "name_second_to_last_char": ["0", "0", "0", "0", "0"],
                        "cust_number": [
                            "#000000001",
                            "#000000002",
                            "#000000003",
                            "#000000004",
                            "#000000005",
                        ],
                    }
                ),
                "slicing_test",
            ),
            id="slicing_test",
        ),
        pytest.param(
            PyDoughPandasTest(
                """result = customers.CALCULATE(
                    key,
                    p1=GETPART(name, "#", key),
                    p2=GETPART(name, "0", key),
                    p3=GETPART(address, ",", key),
                    p4=GETPART(address, ",", -key),
                    p5=GETPART(phone, "-", key),
                    p6=GETPART(phone, "-", -key),
                    p7=GETPART(comment, " ", key),
                    p8=GETPART(comment, " ", -key),
                    p9=GETPART(address, "!", key),
                    p10=GETPART(market_segment, "O", -key),
                    p11=GETPART(name, "00000000", key),
                    p12=GETPART("^%1$$@@@##2$#&@@@*^%3$#", "@@@", -key),
                    p13=GETPART(name, "", key),
                    p14=GETPART("", " ", key),
                    p15=GETPART(name, "#", 0),
                    p16=GETPART(nation.name, nation.name, key),
                    p17=GETPART(GETPART(phone, "-", key), "7", 2)
                ).TOP_K(4, by=key.ASC())""",
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "k": [1, 2, 3, 4],
                        "p1": ["Customer", "000000002", "", ""],
                        "p2": ["Customer#", "", "", ""],
                        "p3": ["IVhzIApeRb ot", "NCwDVaWNe6tEgvwfmRchLXak", "", ""],
                        "p4": ["E", "XSTf4", "", ""],
                        "p5": ["25", "768", "748", "5944"],
                        "p6": ["2988", "687", "719", "14"],
                        "p7": ["to", "accounts.", "eat", "regular"],
                        "p8": ["e", "boldly:", "even", "ideas"],
                        "p9": ["IVhzIApeRb ot,c,E", "", "", ""],
                        "p10": ["BUILDING", "M", "AUT", ""],
                        "p11": ["Customer#", "2", "", ""],
                        "p12": ["*^%3$#", "##2$#&", "^%1$$", ""],
                        "p13": ["Customer#000000001", "", "", ""],
                        "p14": ["", "", "", ""],
                        "p15": ["Customer", "Customer", "Customer", "Customer"],
                        "p16": ["", "", "", ""],
                        "p17": ["", "68", "48", ""],
                    }
                ),
                "get_part_test",
            ),
            id="get_part_test",
        ),
    ],
)
def custom_functions_test_data(request) -> PyDoughPandasTest:
    """
    Test data for testing different functions of PyDough using TPCH database.
    Returns an instance of PyDoughPandasTest containing information about the
    test.
    """
    return request.param


@pytest.fixture(scope="session")
def mock_server_setup():
    # Run FastAPI dev server in background
    proc = subprocess.Popen(
        [
            "uvicorn",
            "tests.mock_server.api_mock_server:app",
            "--host",
            "127.0.0.1",
            "--port",
            "8000",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=os.environ.copy(),
        text=True,
    )

    server_url: str = "http://127.0.0.1:8000"

    # Wait until server is ready
    for _ in range(20):
        if proc.poll() is not None:
            output, _ = proc.communicate()
            raise RuntimeError(
                f"Mock server exited with code {proc.returncode}:\n{output}"
            )

        try:
            r: httpx.Response = httpx.get(server_url + "/health", timeout=1)
            if r.status_code == 200:
                break
        except Exception:
            time.sleep(0.5)
    else:
        proc.terminate()
        try:
            output, _ = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            output, _ = proc.communicate()
        raise RuntimeError(f"Mock server failed to start:\n{output}")

    yield server_url

    # Cleanup after tests
    proc.terminate()
    proc.wait()


def tpch_custom_test_data_dialect_replacements(
    dialect: DatabaseDialect, test: PyDoughPandasTest
) -> PyDoughPandasTest:
    """
    Replace specific TPC-H custom test data with dialect-specific versions.
    """
    if test.test_name == "string_format_specifiers":
        match dialect:
            case DatabaseDialect.MYSQL:
                return PyDoughPandasTest(
                    string_format_specifiers_mysql,
                    "TPCH",
                    lambda: pd.DataFrame(
                        {
                            "d1": ["Sat"],
                            "d2": ["Jul"],
                            "d3": ["7"],
                            "d4": ["15th"],
                            "d5": ["15"],
                            "d6": ["15"],
                            "d7": ["000000"],
                            "d8": ["14"],
                            "d9": ["02"],
                            "d10": ["02"],
                            "d11": ["30"],
                            "d12": ["196"],
                            "d13": ["14"],
                            "d14": ["2"],
                            "d15": ["30"],
                            "d16": ["07"],
                            "d17": ["PM"],
                            "d18": ["02:30:45 PM"],
                            "d19": ["45"],
                            "d20": ["45"],
                            "d21": ["14:30:45"],
                            "d22": ["28"],
                            "d23": ["28"],
                            "d24": ["28"],
                            "d25": ["28"],
                            "d26": ["28"],
                            "d27": ["6"],
                            "d28": ["2023"],
                            "d29": ["2023"],
                            "d30": ["2023"],
                            "d31": ["23"],
                            "d32": ["2023-07-15"],
                            "d33": ["14:30"],
                        }
                    ),
                    "string_format_specifiers",
                )

            case DatabaseDialect.POSTGRES:
                return PyDoughPandasTest(
                    string_format_specifiers_postgres,
                    "TPCH",
                    lambda: pd.DataFrame(
                        {
                            # HOURS / MINUTES / SECONDS
                            "h1": ["02"],  # HH
                            "h2": ["02"],  # HH12
                            "h3": ["14"],  # HH24
                            "m1": ["30"],  # MI
                            "s1": ["45"],  # SS
                            "ms1": ["000"],  # MS
                            "us1": ["000000"],  # US
                            "ff1": ["0"],  # FF1
                            "ff2": ["00"],  # FF2
                            "ff3": ["000"],  # FF3
                            "ff4": ["0000"],  # FF4
                            "ff5": ["00000"],  # FF5
                            "ff6": ["000000"],  # FF6
                            "ssss1": ["52245"],  # SSSS
                            "ssss2": ["52245"],  # SSSSS
                            # MERIDIEM
                            "am1": ["PM"],  # AM
                            "am2": ["pm"],  # am
                            "am3": ["P.M."],  # A.M.
                            "am4": ["p.m."],  # a.m.
                            # YEAR FORMATS
                            "y1": ["2,023"],  # Y,YYY
                            "y2": ["2023"],  # YYYY
                            "y3": ["023"],  # YYY
                            "y4": ["23"],  # YY
                            "y5": ["3"],  # Y
                            "iy1": ["2023"],  # IYYY
                            "iy2": ["023"],  # IYY
                            "iy3": ["23"],  # IY
                            "iy4": ["3"],  # I
                            # ERA
                            "era1": ["AD"],  # AD
                            "era2": ["A.D."],  # A.D.
                            # MONTH NAMES
                            "mon1": ["JULY     "],  # MONTH (blank-padded)
                            "mon2": ["July     "],  # Month
                            "mon3": ["july     "],  # month
                            "mon4": ["JUL"],  # MON
                            "mon5": ["Jul"],  # Mon
                            "mon6": ["jul"],  # mon
                            "mon7": ["07"],  # MM
                            # DAY NAMES
                            "day1": ["SATURDAY "],  # DAY (blank-padded)
                            "day2": ["Saturday "],  # Day
                            "day3": ["saturday "],  # day
                            "day4": ["SAT"],  # DY
                            "day5": ["Sat"],  # Dy
                            "day6": ["sat"],  # dy
                            # DAY / WEEK / YEAR METRICS
                            "doy1": ["196"],  # DDD
                            "doy2": ["195"],  # IDDD
                            "dom1": ["15"],  # DD
                            "dow1": ["7"],  # D (Sunday=1)
                            "dow2": ["6"],  # ID (Monday=1)
                            "wom1": ["3"],  # W
                            "woy1": ["28"],  # WW
                            "woy2": ["28"],  # IW
                            # OTHER DATE COMPONENTS
                            "c1": ["21"],  # CC
                            "j1": ["2460141"],  # J (Julian day number)
                            "q1": ["3"],  # Q
                            "rm1": ["VII "],  # RM
                            "rm2": ["vii "],  # rm
                            # TIME ZONE (timestamp without time zone → empty)
                            "tz1": [""],  # TZ
                            "tz2": [""],  # tz
                            "tz3": ["+00"],  # TZH
                            "tz4": ["00"],  # TZM
                            "tz5": ["+00"],  # OF
                        }
                    ),
                    "string_format_specifiers",
                )

            case DatabaseDialect.SNOWFLAKE:
                return PyDoughPandasTest(
                    string_format_specifiers_snowflake,
                    "TPCH",
                    lambda: pd.DataFrame(
                        {
                            "d1": ["2023"],  # YYYY
                            "d2": ["23"],  # YY
                            "d3": ["07"],  # MM
                            "d4": ["Jul"],  # Mon
                            "d5": ["July"],  # MMMM
                            "d6": ["15"],  # DD
                            "d7": ["Sat"],  # DY
                            "d8": ["Saturday"],  # DYDY
                            "d9": ["14"],  # HH24
                            "d10": ["02"],  # HH12
                            "d11": ["30"],  # MI
                            "d12": ["45"],  # SS
                            "d13": ["PM"],  # AM / PM
                            "d14": [".000000000"],  # .FF
                            "d15": ["Z"],  # TZH:TZM (NTZ → empty)
                        }
                    ),
                    "string_format_specifiers",
                )
            case DatabaseDialect.ORACLE:
                return PyDoughPandasTest(
                    string_format_specifiers_oracle,
                    "TPCH",
                    lambda: pd.DataFrame(
                        {
                            # ===== YEAR =====
                            "d1": ["2023"],  # YYYY
                            "d2": ["23"],  # YY
                            "d3": ["23"],  # RR  (2023 → 23)
                            # ===== MONTH =====
                            "d4": ["07"],  # MM
                            "d5": ["JUL"],  # MON
                            "d6": ["JULY     "],  # MONTH (space-padded)
                            "d7": ["3"],  # Q (July → Q3)
                            # ===== DAY =====
                            "d8": ["15"],  # DD
                            "d9": ["196"],  # DDD (day of year)
                            "d10": ["7"],  # D (Saturday, NLS_TERRITORY dependent)
                            "d11": ["SAT"],  # DY
                            "d12": ["SATURDAY "],  # DAY (space-padded)
                            # ===== WEEK =====
                            "d13": ["3"],  # W  (week of month)
                            "d14": ["28"],  # WW (week of year)
                            "d15": ["28"],  # IW (ISO week)
                            # ===== TIME =====
                            "d16": ["14"],  # HH24
                            "d17": ["02"],  # HH12
                            "d18": ["30"],  # MI
                            "d19": ["45"],  # SS
                            "d20": ["PM"],  # AM
                        }
                    ),
                    "string_format_specifiers",
                )
            case DatabaseDialect.DATABRICKS:
                return PyDoughPandasTest(
                    string_format_specifiers_databricks,
                    "TPCH",
                    lambda: pd.DataFrame(
                        {
                            "d1": ["2023"],  # yyyy
                            "d2": ["23"],  # yy
                            "d3": ["07"],  # MM
                            "d4": ["Jul"],  # MMM
                            "d5": ["July"],  # MMMM
                            "d6": ["15"],  # dd
                            "d7": ["Sat"],  # EEE
                            "d8": ["Saturday"],  # EEEE
                            "d9": ["14"],  # HH
                            "d10": ["02"],  # hh
                            "d11": ["30"],  # mm
                            "d12": ["45"],  # ss
                            "d13": ["PM"],  # a
                            "d14": [".000000"],  # .SSSSSS
                            "d15": ["Z"],  # XXX (UTC)
                        }
                    ),
                    "string_format_specifiers",
                )
            case DatabaseDialect.BODOSQL:
                return PyDoughPandasTest(
                    string_format_specifiers_bodosql,
                    "TPCH",
                    lambda: pd.DataFrame(
                        {
                            "d1": ["2023"],  # YYYY
                            "d2": ["23"],  # YY
                            "d3": ["07"],  # MM
                            "d4": ["Jul"],  # Mon
                            "d5": ["July"],  # MMMM
                            "d6": ["15"],  # DD
                            "d7": ["Sat"],  # DY
                            "d9": ["14"],  # HH24
                            "d10": ["02"],  # HH12
                            "d11": ["30"],  # MI
                            "d12": ["45"],  # SS
                            "d13": ["PM"],  # AM / PM
                        }
                    ),
                    "string_format_specifiers",
                )
            case _:
                pytest.skip("Skipping test: Unsupported dialect for test replacement")

    if test.test_name == "simple_int_float_string_cast":
        if dialect == DatabaseDialect.ORACLE:
            # Oracle needs different answer
            return PyDoughPandasTest(
                simple_int_float_string_cast,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "i1": [1],
                        "i2": [2],
                        "i3": [3],
                        "i4": [4],
                        "i5": [-5],
                        "i6": [-6],
                        "f1": [1.0],
                        "f2": [2.2],
                        "f3": [3.0],
                        "f4": [4.3],
                        "f5": [-5.888],
                        "f6": [-6.0],
                        "f7": [0.0],
                        "s1": ["1"],
                        "s2": ["2.2"],
                        "s3": ["3"],
                        "s4": ["4.3"],
                        "s5": ["-5.888"],
                        "s6": ["-6.1"],
                        "s7": [".1"],
                        "s8": ["0.0"],
                        "s9": ["abc def"],
                    }
                ),
                "simple_int_float_string_cast",
            )
        if dialect == DatabaseDialect.TRINO:
            return PyDoughPandasTest(
                simple_int_float_string_cast,
                "TPCH",
                lambda: pd.DataFrame(
                    {
                        "i1": [1],
                        "i2": [2],
                        "i3": [3],
                        "i4": [4],
                        "i5": [-6],
                        "i6": [-6],
                        "f1": [1.0],
                        "f2": [2.2],
                        "f3": [3.0],
                        "f4": [4.3],
                        "f5": [-5.888],
                        "f6": [-6.0],
                        "f7": [0.0],
                        "s1": ["1"],
                        "s2": ["2.2"],
                        "s3": ["3"],
                        "s4": ["4.3"],
                        "s5": ["-5.888"],
                        "s6": ["-6.1"],
                        "s7": ["0.1"],
                        "s8": ["0.0"],
                        "s9": ["abc def"],
                    }
                ),
                "simple_int_float_string_cast",
            )

    if (
        test.test_name == "simple_dataframe_collection_3"
        and dialect == DatabaseDialect.ORACLE
    ):
        return PyDoughPandasTest(
            simple_dataframe_collection_3_oracle,
            "TPCH",
            lambda: pd.DataFrame(
                {
                    "user_id": [1, 2, 3, 4],
                    '"`name\'["': ["Alice", "Bob", "Charlie", "David"],
                    '"space country"': ["US", "CR", "US", "MX"],
                    '"CAST"': [25, 30, 22, 30],
                }
            ),
            "simple_dataframe_collection_3",
        )

    if test.test_name == "extract_colors" and dialect == DatabaseDialect.ORACLE:
        return PyDoughPandasTest(
            test.pydough_function,
            test.graph_name,
            lambda: pd.DataFrame(
                {
                    "key": list(range(1, 6)),
                    "c1": ["GOLDENROD", "BLUSH", "SPRING", "CORNFLOWER", "FOREST"],
                    "c2": ["LAVENDER", "THISTLE", "GREEN", "CHOCOLATE", "BROWN"],
                    "c3": ["SPRING", "BLUE", "YELLOW", "SMOKE", "CORAL"],
                    "c4": ["CHOCOLATE", "YELLOW", "PURPLE", "GREEN", "PUFF"],
                    "c5": ["LACE", "SADDLE", "CORNSILK", "PINK", "CREAM"],
                    "c6": [None] * 5,
                }
            ),
            test.test_name,
        )

    if (
        test.test_name == "dataframe_collection_strings"
        and dialect == DatabaseDialect.ORACLE
    ):
        return PyDoughPandasTest(
            test.pydough_function,
            test.graph_name,
            lambda: pd.DataFrame(
                {
                    "normal_strings": [
                        "hello",
                        "world",
                        "pydough",
                        None,
                        "test_string",
                    ],
                    "empty_string": [
                        None,
                        "not_empty",
                        None,
                        None,
                        " ",
                    ],
                    "special_characters": [
                        "'simple quoted'",
                        '"double quoted"',
                        "unicode_ß_ç_ü",
                        None,
                        "tap_space\tnewline_\n_test",
                    ],
                }
            ),
            test.test_name,
        )

    if (
        test.test_name == "range_literal_calc_children"
        and dialect != DatabaseDialect.SQLITE
    ):
        return PyDoughPandasTest(
            test.pydough_function,
            test.graph_name,
            lambda: pd.DataFrame(
                {
                    "integer_count": [1],
                    "floating_count": [1],
                }
            ),
            test.test_name,
        )

    return test


@pytest.fixture(scope="session")
def mock_server_info(mock_server_setup: str) -> MaskServerInfo:
    """
    Returns the MaskServerInfo for the mock server.
    """
    return MaskServerInfo(base_url=mock_server_setup, token=None)


@pytest.fixture(scope="session")
def true_mask_server_info() -> MaskServerInfo:
    """
    Returns the MaskServerInfo for the true Mask server.
    """
    if not os.getenv("PYDOUGH_MASK_SERVER_PATH"):
        pytest.skip("PYDOUGH_MASK_SERVER_PATH environment variable is not set")

    # Send a health request to ensure the server is reachable and functioning.
    # If not, then halt testing early.
    response: httpx.Response = httpx.get(
        os.environ["PYDOUGH_MASK_SERVER_PATH"] + "/health", timeout=1
    )
    json: dict = response.json()
    if (
        response.status_code != 200
        or json.get("status", None) != "ok"
        or json.get("column_store", {}).get("status", "down") != "up"
    ):
        pytest.fail(f"Mask server is not reachable (health check failed: {json})")

    return MaskServerInfo(base_url=os.environ["PYDOUGH_MASK_SERVER_PATH"], token=None)


def reset_logger(name: str):
    """
    Resets a logger to a clean default state.

    This function clears all handlers and filters from the specified logger,
    resets its level to `logging.NOTSET`, re-enables propagation, and ensures
    the logger is not disabled. It is primarily intended for use in tests to
    avoid cross-test contamination of logging state.

    Args:
        `name` : The name of the logger to reset.

    Returns:
        `None`
    """
    logger = logging.getLogger(name)
    logger.handlers.clear()
    logger.filters.clear()
    logger.setLevel(logging.NOTSET)
    logger.propagate = True
    logger.disabled = False


@pytest.fixture(scope="function")
def clean_pydough_logger():
    """
    Pytest fixture that resets PyDough loggers before and after each test.

    This fixture ensures that the `pydough` and `pydough.mask_server` loggers
    start each test in a clean state, with no handlers, default levels, and
    propagation enabled. It prevents logging configuration from leaking
    between tests and causing order-dependent failures.

    Yields:
        `None`
    """
    # Before test
    reset_logger("pydough")
    reset_logger("pydough.mask_server")

    yield

    # After test (cleanup)
    reset_logger("pydough")
    reset_logger("pydough.mask_server")


@pytest.fixture(scope="session")
def get_custom_datasets_graph_list() -> Callable[[str], Any]:
    """
    Returns the json object for the given metadata file name.
    """

    @cache
    def impl(file_name: str) -> Callable[[str], Any]:
        file_path: str = os.path.join(
            os.path.dirname(__file__), "test_metadata", file_name
        )
        with open(file_path) as f:
            as_json: Any = json.load(f)
        return as_json

    return impl
