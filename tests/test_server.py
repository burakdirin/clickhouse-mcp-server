"""End-to-end tests: an in-memory MCP client talking to the server and a real ClickHouse.

Connection details come from the CLICKHOUSE_* environment variables (host defaults to
localhost), so CI can point them at a service container. That user must be allowed to create
users, because some tests run as read-only users the way the README recommends.
"""

import asyncio
import json
import os
import secrets
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

import clickhouse_connect
import pytest
from mcp import Client
from mcp.types import CallToolResult

from clickhouse_mcp_server import build_server
from clickhouse_mcp_server.config import Config
from clickhouse_mcp_server.database import MAX_RESULT_BYTES

pytestmark = pytest.mark.anyio

ADMIN = Config.from_env({"CLICKHOUSE_HOST": "localhost", **os.environ})

# Profiles a dedicated MCP user may have: readonly = 1, readonly = 2, and a user that is not
# read-only and may not become read-only.
PROFILES = {
    "readonly_1": "readonly = 1",
    "readonly_2": "readonly = 2",
    "locked": "readonly = 0 CONST",
}


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(scope="module")
def users() -> Generator[dict[str, Config], None, None]:
    """Create one ClickHouse user per profile, as Configs that connect as that user."""
    admin = clickhouse_connect.get_client(
        host=ADMIN.host, port=ADMIN.port, username=ADMIN.user, password=ADMIN.password
    )
    suffix = secrets.token_hex(4)
    created: dict[str, Config] = {}
    try:
        for profile, settings in PROFILES.items():
            name, password = f"mcp_test_{profile}_{suffix}", secrets.token_hex(16)
            admin.command(f"CREATE USER {name} IDENTIFIED BY '{password}' SETTINGS {settings}")
            created[profile] = replace(ADMIN, user=name, password=password, allow_write=True)
        yield created
    finally:
        for config in created.values():
            admin.command(f"DROP USER IF EXISTS {config.user}")
        admin.close()


@asynccontextmanager
async def connect(config: Config = ADMIN, **overrides: Any) -> AsyncGenerator[Client, None]:
    async with Client(build_server(replace(config, **overrides)), raise_exceptions=True) as client:
        yield client


async def query(client: Client, sql: str) -> CallToolResult:
    return await client.call_tool("clickhouse_query", {"sql": sql})


def data(result: CallToolResult) -> dict[str, Any]:
    assert not result.is_error, result.content
    assert result.structured_content is not None
    return result.structured_content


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


TYPES_SQL = """
    SELECT
        toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0') AS id,
        toDecimal64('12345678901.123456', 6) AS price,
        toDecimal128('1.123456789012345678901', 21) AS wide,
        toDate('2024-02-29') AS day,
        toDateTime64('2024-02-29 13:14:15.123', 3) AS moment,
        CAST(NULL AS Nullable(String)) AS missing,
        toUInt64(18446744073709551615) AS big_unsigned,
        [1, 2, 3] AS numbers,
        map('a', 1, 'b', 2) AS pairs
"""


async def test_types_round_trip_without_loss() -> None:
    async with connect() as client:
        result = data(await query(client, TYPES_SQL + ", toInt64(-9223372036854775808) AS i64"))

    assert {c["name"]: c["type"] for c in result["columns"]} == {
        "id": "UUID",
        "price": "Decimal(18, 6)",
        "wide": "Decimal(38, 21)",
        "day": "Date",
        "moment": "DateTime64(3)",
        "missing": "Nullable(String)",
        "big_unsigned": "UInt64",
        "numbers": "Array(UInt8)",
        "pairs": "Map(String, UInt8)",
        "i64": "Int64",
    }
    assert result["rows"] == [
        [
            "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
            "12345678901.123456",
            "1.123456789012345678901",
            "2024-02-29",
            "2024-02-29 13:14:15.123",
            None,
            "18446744073709551615",
            [1, 2, 3],
            {"a": 1, "b": 2},
            "-9223372036854775808",
        ]
    ]
    assert (result["row_count"], result["truncated"]) == (1, False)


async def test_text_content_is_compact_json_of_the_structured_result() -> None:
    async with connect() as client:
        result = await query(client, "SELECT 'ğ' AS letter, 1 AS one")

    assert [block.type for block in result.content] == ["text"]
    text = "".join(block.text for block in result.content if block.type == "text")
    assert json.loads(text) == result.structured_content
    assert text == json.dumps(result.structured_content, ensure_ascii=False, separators=(",", ":"))


async def test_semicolon_inside_string_literal_is_not_a_separator() -> None:
    async with connect() as client:
        result = data(await query(client, "SELECT 'a;b' AS value"))

    assert result["rows"] == [["a;b"]]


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
        exists = data(await query(client, "EXISTS TABLE default.should_not_exist"))

    assert "readonly" in error_text(result).lower()
    assert exists["rows"] == [[0]]


async def test_execute_tool_writes_when_allowed() -> None:
    table = f"default.mcp_test_{secrets.token_hex(8)}"
    async with connect(allow_write=True) as client:
        try:
            create = await client.call_tool(
                "clickhouse_execute", {"sql": f"CREATE TABLE {table} (a UInt8) ENGINE = Memory"}
            )
            insert = await client.call_tool(
                "clickhouse_execute", {"sql": f"INSERT INTO {table} VALUES (1), (2), (3)"}
            )
            rows = data(await query(client, f"SELECT sum(a) FROM {table}"))
        finally:
            await client.call_tool("clickhouse_execute", {"sql": f"DROP TABLE IF EXISTS {table}"})

    assert create.structured_content == {"written_rows": 0}
    assert insert.structured_content == {"written_rows": 3}
    assert rows["rows"] == [["6"]]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT number FROM numbers(100)",
        # arrayJoin builds the whole result in one block, past any server-side row limit.
        "SELECT arrayJoin(range(1000000)) AS number",
    ],
)
async def test_result_is_truncated_at_the_row_cap(sql: str) -> None:
    async with connect(max_rows=5) as client:
        capped = data(await query(client, sql))
        exact = data(await query(client, "SELECT number FROM numbers(5)"))

    assert (capped["row_count"], capped["truncated"]) == (5, True)
    assert (exact["row_count"], exact["truncated"]) == (5, False)


async def test_result_is_truncated_at_the_size_cap_in_utf8_bytes() -> None:
    async with connect() as client:
        result = data(await query(client, "SELECT repeat('ğ', 1000) AS s FROM numbers(1000)"))
        huge = data(await query(client, "SELECT repeat('a', 1000000) AS s"))

    size = len(json.dumps(result["rows"], ensure_ascii=False).encode())
    assert result["truncated"] is True
    assert MAX_RESULT_BYTES * 0.9 < size <= MAX_RESULT_BYTES
    assert (huge["rows"], huge["truncated"]) == ([], True)


@pytest.mark.parametrize(
    ("condition", "query_timeout", "expected"),
    [
        ("throwIf(number = 250000, 'boom')", 30, "ClickHouse error 395: boom"),
        ("sleepEachRow(0.00002)", 2, "ClickHouse error 159: Timeout exceeded"),
    ],
)
async def test_error_after_rows_were_sent_is_reported(
    condition: str, query_timeout: int, expected: str
) -> None:
    sql = f"SELECT number FROM numbers(300000) WHERE number < 10 OR {condition}"
    async with connect(max_rows=100_000, query_timeout=query_timeout) as client:
        result = await query(client, sql)

    message = error_text(result)
    assert expected in message
    assert "\n" not in message


async def test_statement_without_result_set_returns_an_empty_result() -> None:
    async with connect() as client:
        result = data(await query(client, "USE system"))

    assert result == {"columns": [], "rows": [], "row_count": 0, "truncated": False}


async def test_format_clause_gets_a_clear_error() -> None:
    async with connect() as client:
        result = await query(client, "SELECT 1 FORMAT TSV")

    assert "Remove any FORMAT clause" in error_text(result)


async def test_concurrent_queries_do_not_clash() -> None:
    async with connect() as client:
        results = await asyncio.gather(*(query(client, f"SELECT {i}") for i in range(10)))

    assert [data(r)["rows"][0][0] for r in results] == list(range(10))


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
    assert "Cannot reach ClickHouse at localhost:1" in message
    assert "s3cret" not in message


async def test_wrong_password_is_reported_without_the_url() -> None:
    async with connect(password="wrong-password") as client:
        message = error_text(await query(client, "SELECT 1"))

    assert "ClickHouse error 516" in message
    assert "wrong-password" not in message
    assert "for url" not in message


@pytest.mark.parametrize("profile", ["readonly_1", "readonly_2"])
async def test_read_only_users_can_query_with_lossless_values(
    users: dict[str, Config], profile: str
) -> None:
    async with connect(users[profile], max_rows=5) as client:
        types = data(await query(client, TYPES_SQL))
        capped = data(await query(client, "SELECT arrayJoin(range(1000000)) AS n"))
        write = await query(
            client, "CREATE TABLE default.should_not_exist (a Int8) ENGINE = Memory"
        )

    assert types["rows"][0][1:3] == ["12345678901.123456", "1.123456789012345678901"]
    assert types["rows"][0][6] == "18446744073709551615"
    assert (capped["row_count"], capped["truncated"]) == (5, True)
    assert "readonly" in error_text(write).lower()


async def test_user_that_cannot_become_read_only_is_refused(users: dict[str, Config]) -> None:
    async with connect(users["locked"]) as client:
        result = await query(client, "SELECT 1")

    assert "is not read-only and may not switch to read-only mode" in error_text(result)
