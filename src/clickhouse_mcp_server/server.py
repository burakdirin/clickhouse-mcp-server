"""MCP server exposing ClickHouse through a read-only query tool and an opt-in write tool."""

import os
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from importlib.metadata import version
from typing import Annotated

from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.types import ToolAnnotations
from pydantic import Field

from .config import Config, ConfigError
from .database import Database, ExecuteResult, QueryResult

INSTRUCTIONS = (
    "Gives access to a ClickHouse database. It is read-only by default. "
    "Start with clickhouse_query to explore: SHOW DATABASES, SHOW TABLES FROM <db>, "
    "DESCRIBE TABLE <db>.<table>. Use fully qualified table names, prefer LIMIT and "
    "aggregations over scanning whole tables, and send one SQL statement per call."
)

Sql = Annotated[
    str,
    Field(
        min_length=1,
        description="A single ClickHouse SQL statement without a trailing semicolon.",
    ),
]


async def clickhouse_query(sql: Sql, ctx: Context[Database]) -> QueryResult:
    """Run one read-only SQL statement on ClickHouse and return the resulting rows.

    Use this for everything that reads data or metadata: SELECT, WITH, SHOW, DESCRIBE,
    EXISTS and EXPLAIN. The server rejects anything that would change data, schema or
    settings, so it is safe to try queries.

    The SQL dialect is ClickHouse's, not MySQL or PostgreSQL. Send exactly one statement per
    call; several statements separated by semicolons are an error. Refer to tables as
    `database.table`, because there is no per-session "current database".

    To discover the schema, run SHOW DATABASES, then SHOW TABLES FROM <database>, then
    DESCRIBE TABLE <database>.<table>. The system database has more detail, for example
    system.columns and system.tables.

    Results are capped. When more rows match than were returned, `truncated` is true; add
    filters, aggregations or a LIMIT instead of expecting the rest. Values are JSON: 64-bit
    and wider integers, Decimals and NaN/Inf come back as strings so no precision is lost;
    dates and times are ISO-like strings; arrays and maps are nested JSON.
    """
    return await ctx.request_context.lifespan_context.query(sql)


async def clickhouse_execute(sql: Sql, ctx: Context[Database]) -> ExecuteResult:
    """Run one SQL statement that changes data or schema on ClickHouse.

    Use this only for INSERT, CREATE, ALTER, DROP, TRUNCATE, OPTIMIZE and similar statements,
    and only when the user asked for the change. Use clickhouse_query for reading, including
    to verify the outcome. Statements such as DROP and TRUNCATE cannot be undone.

    The SQL dialect is ClickHouse's. Send exactly one statement per call and use fully
    qualified `database.table` names.
    """
    return await ctx.request_context.lifespan_context.execute(sql)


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
