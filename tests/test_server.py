"""End-to-end tests: an in-memory MCP client talking to the server and a real ClickHouse.

Connection details come from the CLICKHOUSE_* environment variables (host defaults to
localhost), so CI can point them at a service container.
"""

import asyncio
import os
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

import pytest
from mcp import Client
from mcp.types import CallToolResult

from clickhouse_mcp_server import build_server
from clickhouse_mcp_server.config import Config

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@asynccontextmanager
async def connect(**overrides: Any) -> AsyncGenerator[Client, None]:
    config = replace(Config.from_env({"CLICKHOUSE_HOST": "localhost", **os.environ}), **overrides)
    async with Client(build_server(config), raise_exceptions=True) as client:
        yield client


async def query(client: Client, sql: str) -> CallToolResult:
    return await client.call_tool("clickhouse_query", {"sql": sql})


def error_text(result: CallToolResult) -> str:
    assert result.is_error
    return "".join(block.text for block in result.content if block.type == "text")


async def test_only_query_tool_is_listed_by_default() -> None:
    async with connect(allow_write=False) as client:
        tools = (await client.list_tools()).tools

    assert [t.name for t in tools] == ["clickhouse_query"]
    annotations = tools[0].annotations
    assert annotations is not None
    assert annotations.read_only_hint is True
    assert annotations.open_world_hint is False
    assert tools[0].output_schema is not None


async def test_execute_tool_is_listed_when_writes_are_allowed() -> None:
    async with connect(allow_write=True) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}

    assert set(tools) == {"clickhouse_query", "clickhouse_execute"}
    annotations = tools["clickhouse_execute"].annotations
    assert annotations is not None
    assert annotations.read_only_hint is False
    assert annotations.destructive_hint is True


async def test_types_round_trip_without_loss() -> None:
    sql = """
        SELECT
            toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0') AS id,
            toDecimal64('12345678901.123456', 6) AS price,
            toDate('2024-02-29') AS day,
            toDateTime64('2024-02-29 13:14:15.123', 3) AS moment,
            CAST(NULL AS Nullable(String)) AS missing,
            toInt64(-9223372036854775808) AS big_signed,
            toUInt64(18446744073709551615) AS big_unsigned,
            [1, 2, 3] AS numbers,
            map('a', 1, 'b', 2) AS pairs
    """
    async with connect() as client:
        result = await query(client, sql)

    assert not result.is_error
    data = result.structured_content
    assert data is not None
    assert {c["name"]: c["type"] for c in data["columns"]} == {
        "id": "UUID",
        "price": "Decimal(18, 6)",
        "day": "Date",
        "moment": "DateTime64(3)",
        "missing": "Nullable(String)",
        "big_signed": "Int64",
        "big_unsigned": "UInt64",
        "numbers": "Array(UInt8)",
        "pairs": "Map(String, UInt8)",
    }
    assert data["rows"] == [
        [
            "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
            "12345678901.123456",
            "2024-02-29",
            "2024-02-29 13:14:15.123",
            None,
            "-9223372036854775808",
            "18446744073709551615",
            [1, 2, 3],
            {"a": 1, "b": 2},
        ]
    ]
    assert data["row_count"] == 1
    assert data["truncated"] is False


async def test_semicolon_inside_string_literal_is_not_a_separator() -> None:
    async with connect() as client:
        result = await query(client, "SELECT 'a;b' AS value")

    assert result.structured_content is not None
    assert result.structured_content["rows"] == [["a;b"]]


async def test_several_statements_are_rejected() -> None:
    async with connect() as client:
        result = await query(client, "SELECT 1; SELECT 2")

    assert "Multi-statements are not allowed" in error_text(result)


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE default.should_not_exist (a Int8) ENGINE = Memory",
        "SET readonly = 0",
        "SELECT 1 SETTINGS readonly = 0",
        "SELECT 1 SETTINGS readonly = 0, max_execution_time = 0",
    ],
)
async def test_query_tool_cannot_write_or_lift_read_only(sql: str) -> None:
    async with connect(allow_write=True) as client:
        result = await query(client, sql)
        exists = await query(client, "EXISTS TABLE default.should_not_exist")

    assert "readonly" in error_text(result).lower()
    assert exists.structured_content is not None
    assert exists.structured_content["rows"] == [[0]]


async def test_execute_tool_writes_when_allowed() -> None:
    table = f"default.mcp_test_{uuid.uuid4().hex}"
    async with connect(allow_write=True) as client:
        try:
            create = await client.call_tool(
                "clickhouse_execute", {"sql": f"CREATE TABLE {table} (a UInt8) ENGINE = Memory"}
            )
            insert = await client.call_tool(
                "clickhouse_execute", {"sql": f"INSERT INTO {table} VALUES (1), (2), (3)"}
            )
            rows = await query(client, f"SELECT sum(a) FROM {table}")
        finally:
            await client.call_tool("clickhouse_execute", {"sql": f"DROP TABLE IF EXISTS {table}"})

    assert create.structured_content == {"written_rows": 0}
    assert insert.structured_content == {"written_rows": 3}
    assert rows.structured_content is not None
    assert rows.structured_content["rows"] == [["6"]]


async def test_result_is_truncated_at_the_row_cap() -> None:
    async with connect(max_rows=5) as client:
        capped = await query(client, "SELECT number FROM numbers(100)")
        exact = await query(client, "SELECT number FROM numbers(5)")

    assert capped.structured_content is not None
    assert capped.structured_content["row_count"] == 5
    assert capped.structured_content["truncated"] is True
    assert exact.structured_content is not None
    assert exact.structured_content["row_count"] == 5
    assert exact.structured_content["truncated"] is False


async def test_concurrent_queries_do_not_clash() -> None:
    async with connect() as client:
        results = await asyncio.gather(*(query(client, f"SELECT {i}") for i in range(10)))

    assert [r.structured_content["rows"][0][0] for r in results if r.structured_content] == list(
        range(10)
    )


async def test_sql_error_is_short_and_actionable() -> None:
    async with connect() as client:
        result = await query(client, "SELEC 1")

    message = error_text(result)
    assert "ClickHouse error 62" in message
    assert "Stack trace" not in message
    assert "\n" not in message
    assert "Expected one of" not in message
    assert len(message) < 300


async def test_slow_query_is_stopped_by_the_timeout() -> None:
    async with connect(query_timeout=1) as client:
        result = await query(client, "SELECT sleep(3)")

    assert "ClickHouse error 159" in error_text(result)


async def test_unreachable_host_names_host_and_port() -> None:
    async with connect(host="localhost", port=1, password="s3cret") as client:
        result = await query(client, "SELECT 1")

    message = error_text(result)
    assert "localhost:1" in message
    assert "s3cret" not in message
