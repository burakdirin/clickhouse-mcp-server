"""MCP server exposing ClickHouse through a read-only query tool and an opt-in write tool."""

import json
import os
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from importlib.metadata import version
from typing import Annotated

from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import BaseModel, Field

from .config import Config, ConfigError
from .database import Database, ExecuteResult, QueryResult

INSTRUCTIONS = (
    "ClickHouse is an analytical database: tables are often large, so look at the schema "
    "first, then prefer aggregations and LIMIT over fetching raw rows. When writing is "
    "enabled, read changes back with clickhouse_query to confirm them."
)

Sql = Annotated[
    str,
    Field(min_length=1, description="A single ClickHouse SQL statement."),
]


async def clickhouse_query(
    sql: Sql, ctx: Context[Database]
) -> Annotated[CallToolResult, QueryResult]:
    """Run one read-only SQL statement on ClickHouse and return the resulting rows.

    Use this for everything that reads data or metadata. The statement must start with
    SELECT, WITH, SHOW, DESCRIBE, EXISTS or EXPLAIN, and ClickHouse runs it in read-only
    mode, so it cannot change data, schema or settings.

    The SQL dialect is ClickHouse's, not MySQL or PostgreSQL. Send exactly one statement per
    call and no FORMAT clause; the tool chooses the output format. Refer to tables as
    `database.table`, because there is no per-session "current database".

    To discover the schema, run SHOW DATABASES, then SHOW TABLES FROM <database>, then
    DESCRIBE TABLE <database>.<table>. The system database has more detail, for example
    system.columns and system.tables.

    Results are capped by row count and size. When more rows match than were returned,
    `truncated` is true; add filters, aggregations or a LIMIT instead of expecting the rest.
    Values are JSON. Integers beyond 2^53 and Decimals that a float cannot hold exactly come
    back as strings, NaN and Inf as null, dates and times as strings, and arrays, maps and
    tuples as nested JSON.
    """
    return _structured(await ctx.request_context.lifespan_context.query(sql))


async def clickhouse_execute(
    sql: Sql, ctx: Context[Database]
) -> Annotated[CallToolResult, ExecuteResult]:
    """Run one SQL statement that changes data or schema on ClickHouse.

    Use this only for INSERT, CREATE, ALTER, DROP, TRUNCATE, OPTIMIZE and similar statements,
    and only when the user asked for the change. Use clickhouse_query for reading, including
    to verify the outcome. Statements such as DROP and TRUNCATE cannot be undone.

    The SQL dialect is ClickHouse's. Send exactly one statement per call and use fully
    qualified `database.table` names. Every call is independent: USE, SET and temporary
    tables have no lasting effect, so put settings in the statement's SETTINGS clause.
    """
    return _structured(await ctx.request_context.lifespan_context.execute(sql))


def _structured(result: BaseModel) -> CallToolResult:
    """Return the result as structured content plus the same data as compact JSON text."""
    data = result.model_dump(mode="json")
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return CallToolResult(content=[TextContent(type="text", text=text)], structured_content=data)


def build_server(config: Config) -> MCPServer[Database]:
    @asynccontextmanager
    async def lifespan(_: MCPServer[Database]) -> AsyncGenerator[Database, None]:
        database = Database(config)
        try:
            yield database
        finally:
            await database.close()

    mcp = MCPServer(
        "clickhouse",
        title="ClickHouse",
        instructions=INSTRUCTIONS,
        version=version("clickhouse-mcp-server"),
        lifespan=lifespan,
        # The tool list never changes, so there is nothing to subscribe to.
        subscriptions=False,
    )
    mcp.tool(
        title="Query ClickHouse (read-only)",
        annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False),
    )(clickhouse_query)
    if config.allow_write:
        mcp.tool(
            title="Execute ClickHouse write statement",
            annotations=ToolAnnotations(
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
                open_world_hint=False,
            ),
        )(clickhouse_execute)
    return mcp


def main() -> None:
    try:
        config = Config.from_env(os.environ)
    except ConfigError as exc:
        sys.exit(f"clickhouse-mcp-server: {exc}")
    build_server(config).run()
