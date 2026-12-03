"""End-to-end tests: an in-memory MCP client talking to the server and a real ClickHouse.

Connection details come from the CLICKHOUSE_* environment variables (host defaults to
localhost), so CI can point them at a service container. That user must be allowed to create
users, because some tests run as read-only users the way the README recommends.
"""

import asyncio
import json
import os
import secrets
import shlex
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

import clickhouse_connect
import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters
from mcp.types import CallToolResult

from clickhouse_mcp_server import build_server
from clickhouse_mcp_server.config import Config
from clickhouse_mcp_server.database import MAX_RESULT_BYTES

pytestmark = pytest.mark.anyio

ADMIN = Config.from_env({"CLICKHOUSE_HOST": "localhost", **os.environ})

# Profiles a dedicated MCP user may have: readonly = 1, readonly = 2, a user that is not
# read-only and may not become read-only, and one with its own output and timeout choices.
PROFILES = {
    # As the README recommends, so that a query stops when the server gives up on it.
    "readonly_1": "readonly = 1, cancel_http_readonly_queries_on_client_close = 1",
    "readonly_2": "readonly = 2",
    "locked": "readonly = 0 CONST",
    "own_output": (
        "output_format_json_quote_64bit_integers = 1, output_format_json_quote_decimals = 1, "
        "output_format_json_quote_denormals = 1, output_format_decimal_trailing_zeros = 1, "
        "date_time_output_format = 'unix_timestamp', "
        "output_format_json_named_tuples_as_objects = 0, timeout_overflow_mode = 'break'"
    ),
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
        toDecimal32('2.5', 2) AS short,
        toDate('2024-02-29') AS day,
        toDateTime64('2024-02-29 13:14:15.123', 3) AS moment,
        CAST(NULL AS Nullable(String)) AS missing,
        toUInt64(18446744073709551615) AS big_unsigned,
        toInt64(-9223372036854775808) AS big_signed,
        toUInt64(42) AS small,
        nan AS not_a_number,
        [1, 2, 3] AS numbers,
        map('a', 1, 'b', 2) AS pairs,
        toDateTime('2024-02-29 13:14:15', 'UTC') AS stamp,
        CAST((1, 'x'), 'Tuple(n UInt8, s String)') AS named
"""
TYPES_ROW = [
    "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
    "12345678901.123456",
    "1.123456789012345678901",
    2.5,
    "2024-02-29",
    "2024-02-29 13:14:15.123",
    None,
    "18446744073709551615",
    "-9223372036854775808",
    42,
    None,
    [1, 2, 3],
    {"a": 1, "b": 2},
    "2024-02-29 13:14:15",
    {"n": 1, "s": "x"},
]


async def test_values_have_the_documented_representation() -> None:
    async with connect() as client:
        result = data(await query(client, TYPES_SQL))

    assert [c["type"] for c in result["columns"]] == [
        "UUID",
        "Decimal(18, 6)",
        "Decimal(38, 21)",
        "Decimal(9, 2)",
        "Date",
        "DateTime64(3)",
        "Nullable(String)",
        "UInt64",
        "Int64",
        "UInt64",
        "Float64",
        "Array(UInt8)",
        "Map(String, UInt8)",
        "DateTime('UTC')",
        "Tuple(n UInt8, s String)",
    ]
    assert result["rows"] == [TYPES_ROW]
    assert (result["row_count"], result["truncated"]) == (1, False)


async def test_invalid_utf8_is_returned_with_replacement_characters() -> None:
    async with connect() as client:
        result = data(await query(client, "SELECT unhex('ff') AS raw, 'ok' AS fine"))

    assert result["rows"] == [["\ufffd", "ok"]]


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
        "BACKUP TABLE system.one TO File('mcp_test_backup')",
        "SYSTEM STOP MERGES",
        "KILL QUERY WHERE 1",
        "INSERT INTO default.t VALUES (1)",
        "SET readonly = 0",
        "(BACKUP TABLE system.one TO File('mcp_test_backup'))",
        "-- SELECT\nSYSTEM FLUSH LOGS",
        # ClickHouse nests block comments, so this is a BACKUP statement.
        "/* /* */ SELECT */ BACKUP TABLE system.one TO File('mcp_test_backup')",
        # ClickHouse also accepts # comments; anything not recognized is refused.
        "# comment\nSELECT 1",
    ],
)
async def test_query_tool_refuses_statements_other_than_reads(sql: str) -> None:
    async with connect() as client:
        result = await query(client, sql)

    assert "clickhouse_query only runs statements that start with SELECT" in error_text(result)


@pytest.mark.parametrize(
    "sql",
    [
        "  -- note\n/* note */ ((SELECT 1))",
        "with 1 as x select x",
        "DESC TABLE system.one",
        "DESCRIBE TABLE system.one",
        "EXPLAIN SELECT 1",
        "SHOW DATABASES",
        "EXISTS TABLE system.one",
    ],
)
async def test_query_tool_runs_reading_statements(sql: str) -> None:
    async with connect() as client:
        result = data(await query(client, sql))

    assert result["row_count"] > 0


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 SETTINGS readonly = 0",
        "SELECT 1 SETTINGS readonly = 0, max_execution_time = 0",
        "SELECT * FROM url('http://127.0.0.1:9/', 'LineAsString')",
    ],
)
async def test_query_tool_cannot_lift_read_only(sql: str) -> None:
    async with connect() as client:
        result = await query(client, sql)

    assert "readonly" in error_text(result).lower()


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

    assert not create.is_error
    assert not insert.is_error
    assert rows["rows"] == [[6]]


async def test_execute_discards_returned_rows_but_writes_all_selected_rows() -> None:
    table = f"default.mcp_test_{secrets.token_hex(8)}"
    async with connect(allow_write=True) as client:
        try:
            await client.call_tool(
                "clickhouse_execute", {"sql": f"CREATE TABLE {table} (a UInt64) ENGINE = Memory"}
            )
            insert = await client.call_tool(
                "clickhouse_execute",
                {"sql": f"INSERT INTO {table} SELECT number FROM numbers(1000000)"},
            )
            select = await client.call_tool(
                "clickhouse_execute", {"sql": "SELECT number FROM numbers(10000000)"}
            )
            count = data(await query(client, f"SELECT count() FROM {table}"))
        finally:
            await client.call_tool("clickhouse_execute", {"sql": f"DROP TABLE IF EXISTS {table}"})

    assert not insert.is_error
    assert not select.is_error
    assert count["rows"] == [[1000000]]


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


async def test_size_cap_counts_invalid_utf8_as_replacement_characters() -> None:
    async with connect() as client:
        result = data(
            await query(client, "SELECT unhex(repeat('ff', 1000)) AS raw FROM numbers(1000)")
        )

    size = len(json.dumps(result["rows"], ensure_ascii=False).encode())
    assert result["truncated"] is True
    assert MAX_RESULT_BYTES * 0.9 < size <= MAX_RESULT_BYTES


async def test_error_right_after_the_row_cap_is_reported() -> None:
    sql = "SELECT number FROM numbers(300000) WHERE number < 10 OR throwIf(number = 250000, 'boom')"
    async with connect(max_rows=10) as client:
        result = await query(client, sql)

    assert "ClickHouse error 395: boom" in error_text(result)


@pytest.mark.parametrize("output", ["TSV", "JSONCompactEachRow", "Null"])
async def test_format_clause_gets_a_clear_error(output: str) -> None:
    async with connect() as client:
        result = await query(client, f"SELECT 1 AS a FORMAT {output}")

    assert "Remove any FORMAT clause" in error_text(result)


async def test_concurrent_queries_do_not_clash() -> None:
    async with connect() as client:
        results = await asyncio.gather(*(query(client, f"SELECT {i}") for i in range(10)))

    assert [data(r)["rows"][0][0] for r in results] == list(range(10))


async def test_sql_error_is_short_and_actionable() -> None:
    async with connect() as client:
        result = await query(client, "SELECT (1")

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


@pytest.mark.parametrize("profile", ["readonly_1", "readonly_2", "own_output"])
async def test_read_only_users_get_the_same_values_and_caps(
    users: dict[str, Config], profile: str
) -> None:
    async with connect(users[profile], max_rows=5) as client:
        types = data(await query(client, TYPES_SQL))
        capped = data(await query(client, "SELECT arrayJoin(range(1000000)) AS n"))

    assert types["rows"] == [TYPES_ROW]
    assert (capped["row_count"], capped["truncated"]) == (5, True)


@pytest.mark.parametrize(
    ("profile", "sql"),
    [
        # readonly = 1: the server cannot set max_execution_time; the profile cancels the query.
        ("readonly_1", "SELECT count() FROM (SELECT sleep(3) FROM numbers(1e12))"),
        # readonly = 2: the statement lifts it, and progress keepalives hold the socket open.
        (
            "readonly_2",
            "SELECT count() FROM (SELECT sleep(3) FROM numbers(1e12))"
            " SETTINGS max_execution_time = 0",
        ),
    ],
)
async def test_runaway_query_is_stopped_at_the_deadline(
    users: dict[str, Config], profile: str, sql: str
) -> None:
    async with connect(users[profile], query_timeout=1) as client:
        result = await query(client, sql)
    async with connect() as admin:
        running = data(
            await query(
                admin,
                f"SELECT count() FROM system.processes WHERE user = '{users[profile].user}'",
            )
        )

    assert "Timed out waiting for ClickHouse" in error_text(result)
    assert running["rows"] == [[0]]


async def test_user_that_cannot_become_read_only_is_refused(users: dict[str, Config]) -> None:
    async with connect(users["locked"]) as client:
        result = await query(client, "SELECT 1")

    assert "is not read-only and may not switch to read-only mode" in error_text(result)


async def test_server_runs_over_stdio() -> None:
    """Start the server as a client would. CI points CLICKHOUSE_MCP_COMMAND at the image."""
    command = shlex.split(os.environ.get("CLICKHOUSE_MCP_COMMAND", "clickhouse-mcp-server"))
    env = {
        **os.environ,
        "CLICKHOUSE_HOST": ADMIN.host,
        "CLICKHOUSE_PORT": str(ADMIN.port),
        "CLICKHOUSE_USER": ADMIN.user,
        "CLICKHOUSE_PASSWORD": ADMIN.password,
        "CLICKHOUSE_ALLOW_WRITE": "false",
    }
    params = StdioServerParameters(command=command[0], args=command[1:], env=env)
    async with Client(params) as client:
        tools = (await client.list_tools()).tools
        result = data(await query(client, "SELECT 1 AS one"))

    assert [tool.name for tool in tools] == ["clickhouse_query"]
    assert result["rows"] == [[1]]
