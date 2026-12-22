"""Integration tests for the column types of tables built from ``SUM`` and ``COUNTIF``.

BigQuery types ``SUM`` over integers and ``COUNTIF`` ``INT64``, and a
division or ``AVG`` over those columns ``FLOAT64``. Every place that
reports the type of a column the statement created must agree:
``tables.get``, ``INFORMATION_SCHEMA.COLUMNS`` and the schema in the
result of the ``CREATE`` job.
"""

from __future__ import annotations

import pytest

from bqemulator.server import EmulatorServer

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("source")]

_DATASET = "agg_types_ds"
_AGGREGATE_SELECT = (
    f"SELECT m, SUM(c) AS s, COUNTIF(f) AS k, COUNT(*) AS n FROM {_DATASET}.src GROUP BY m"
)
_COLUMNS = ("m", "s", "k", "n")


@pytest.fixture
def client(bqemu_server: EmulatorServer):
    from google.api_core.client_options import ClientOptions
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    return bigquery.Client(
        project="p",
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(api_endpoint=bqemu_server.rest_url),
    )


@pytest.fixture
def source(client) -> None:
    """Create ``agg_types_ds.src`` with three rows in two groups."""
    client.create_dataset(_DATASET, exists_ok=True)
    client.query(
        f"CREATE OR REPLACE TABLE {_DATASET}.src AS "
        "SELECT * FROM UNNEST([STRUCT(1 AS m, 2 AS c, TRUE AS f), "
        "STRUCT(1, 1, FALSE), STRUCT(2, 4, TRUE)])",
    ).result()


def _create_agg_table(client) -> None:
    client.query(f"CREATE OR REPLACE TABLE {_DATASET}.agg AS {_AGGREGATE_SELECT}").result()


@pytest.mark.parametrize(("keyword", "name"), [("TABLE", "agg"), ("VIEW", "agg_view")])
def test_every_report_of_the_created_columns_says_int64(client, keyword: str, name: str) -> None:
    """The ``CREATE`` result, ``tables.get`` and ``INFORMATION_SCHEMA`` agree on ``INT64``."""
    job = client.query(f"CREATE OR REPLACE {keyword} {_DATASET}.{name} AS {_AGGREGATE_SELECT}")
    assert {field.name: field.field_type for field in job.result().schema} == dict.fromkeys(
        _COLUMNS,
        "INTEGER",
    )

    table = client.get_table(f"{_DATASET}.{name}")
    assert {field.name: field.field_type for field in table.schema} == dict.fromkeys(
        _COLUMNS,
        "INTEGER",
    )

    rows = client.query(
        "SELECT column_name, data_type "
        f"FROM {_DATASET}.INFORMATION_SCHEMA.COLUMNS WHERE table_name = '{name}'",
    ).result()
    assert {row.column_name: row.data_type for row in rows} == dict.fromkeys(_COLUMNS, "INT64")


def test_list_rows_returns_python_integers(client) -> None:
    """``tabledata.list`` parses by the catalog schema: rows are ``int``, not ``Decimal``."""
    _create_agg_table(client)
    rows = sorted(client.list_rows(f"{_DATASET}.agg"), key=lambda row: row.m)
    assert [(row.m, row.s, row.k, row.n) for row in rows] == [(1, 3, 1, 2), (2, 4, 1, 1)]
    assert all(isinstance(value, int) for row in rows for value in row.values())


def test_division_and_avg_over_created_columns_are_float(client) -> None:
    """``/``, ``AVG`` and ``ROUND(… / NULLIF(…))`` over the created columns are ``FLOAT``.

    Two groups sum to 3 and 4 and there are two groups, so each of the
    three expressions is 3.5.
    """
    _create_agg_table(client)
    result = client.query(
        "SELECT SUM(s) / COUNT(*) AS per_group, AVG(s) AS avg_s, "
        "ROUND(SUM(s) / NULLIF(COUNT(*), 0), 2) AS rounded "
        f"FROM {_DATASET}.agg",
    ).result()
    row = next(iter(result))
    assert [field.field_type for field in result.schema] == ["FLOAT", "FLOAT", "FLOAT"]
    assert (row.per_group, row.avg_s, row.rounded) == (3.5, 3.5, 3.5)
