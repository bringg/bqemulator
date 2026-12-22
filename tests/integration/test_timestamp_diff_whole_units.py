"""Integration tests for ``TIMESTAMP_DIFF`` over the REST API.

BigQuery returns the number of whole units elapsed between the two
timestamps, truncated toward zero. It does not count the unit
boundaries the instants straddle: 07:59:59 to 08:00:00 is zero minutes.
"""

from __future__ import annotations

import pytest

from bqemulator.server import EmulatorServer

pytestmark = pytest.mark.integration

#: ``(end, start, unit, whole units)``: BigQuery returned each result for
#: these literals. The unit tests run the full set.
_CASES = [
    ("2024-01-15 08:00:00", "2024-01-15 07:59:59", "MINUTE", 0),
    ("2024-01-15 08:19:12", "2024-01-15 07:56:51", "MINUTE", 22),
    ("2024-01-15 07:56:51", "2024-01-15 08:19:12", "MINUTE", -22),
    ("2024-01-16 07:00:00", "2024-01-15 08:00:00", "DAY", 0),
]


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


def test_literal_operands_return_whole_elapsed_units(client) -> None:
    """Each call returns the elapsed whole units, with the sign of ``end - start``."""
    select = ", ".join(
        f"TIMESTAMP_DIFF(TIMESTAMP '{end}', TIMESTAMP '{start}', {unit})"
        for end, start, unit, _ in _CASES
    )
    result = client.query(f"SELECT {select}").result()
    assert list(next(iter(result)).values()) == [expected for *_, expected in _CASES]
    assert {field.field_type for field in result.schema} == {"INTEGER"}


def test_column_operands_return_whole_elapsed_units(client) -> None:
    """Timestamp columns of a table give the same whole-unit count in both directions."""
    client.create_dataset("td_whole_units_ds", exists_ok=True)
    client.query(
        "CREATE OR REPLACE TABLE td_whole_units_ds.spans AS "
        "SELECT TIMESTAMP '2024-01-15 07:56:51' AS started, "
        "TIMESTAMP '2024-01-15 08:19:12' AS ended",
    ).result()
    job = client.query(
        "SELECT TIMESTAMP_DIFF(ended, started, MINUTE) AS minutes, "
        "TIMESTAMP_DIFF(started, ended, MINUTE) AS minutes_back "
        "FROM td_whole_units_ds.spans",
    )
    row = next(iter(job.result()))
    assert dict(row.items()) == {"minutes": 22, "minutes_back": -22}
