"""ClickHouse access: one lazily created HTTP client plus error translation."""

import asyncio
import json
import re
from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, Field

from .config import Config

# Upper bound on the serialized size of the rows handed back to the model.
MAX_RESULT_CHARS = 256_000

_SERVER_ERROR = re.compile(r"Code: (\d+)\. DB::Exception: ([^\n]*)")
_VERSION_SUFFIX = re.compile(r" \(version .*$")
# Syntax errors list every token the parser could have accepted; that is noise for the model.
_EXPECTED_LIST = re.compile(r" Expected one of:.*$")


class Column(BaseModel):
    name: str
    type: str = Field(description="ClickHouse type, for example UInt64 or Nullable(String).")


class QueryResult(BaseModel):
    columns: list[Column]
    rows: list[list[Any]] = Field(description="One list of values per row, in column order.")
    row_count: int = Field(description="Number of rows returned.")
    truncated: bool = Field(
        description="True when more rows exist than were returned; narrow the query."
    )


class ExecuteResult(BaseModel):
    written_rows: int = Field(description="Rows written by the statement, 0 for DDL.")


class Database:
    def __init__(self, config: Config) -> None:
        self._config = config
        self._client: AsyncClient | None = None
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def query(self, sql: str) -> QueryResult:
        """Run one statement with the server enforcing read-only mode."""
        cfg = self._config
        settings: dict[str, Any] = {
            **self._base_settings(),
            "readonly": 1,
            # Fetch one row more than allowed so truncation can be detected. Small blocks
            # make the server stop right after the cap instead of at a 65k-row boundary.
            "max_result_rows": cfg.max_rows + 1,
            "max_block_size": cfg.max_rows + 1,
            "result_overflow_mode": "break",
            "default_format": "JSONCompact",
            # Keep large integers, decimals and NaN/Inf lossless by sending them as strings.
            "output_format_json_quote_64bit_integers": 1,
            "output_format_json_quote_decimals": 1,
            "output_format_json_quote_denormals": 1,
        }
        client = await self._connect()
        try:
            payload = await client.raw_query(sql, settings=settings, fmt="")
        except Exception as exc:
            raise self._translate(exc) from None
        return _parse_result(json.loads(payload), cfg.max_rows)

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement that may change data or schema."""
        client = await self._connect()
        try:
            summary = await client.command(sql, settings=self._base_settings())
        except Exception as exc:
            raise self._translate(exc) from None
        return ExecuteResult(written_rows=getattr(summary, "written_rows", 0))

    def _base_settings(self) -> dict[str, Any]:
        return {"max_execution_time": self._config.query_timeout}

    async def _connect(self) -> AsyncClient:
        async with self._lock:
            if self._client is None:
                cfg = self._config
                try:
                    self._client = await clickhouse_connect.get_async_client(
                        host=cfg.host,
                        port=cfg.port,
                        username=cfg.user,
                        password=cfg.password,
                        database=cfg.database,
                        secure=cfg.secure,
                        send_receive_timeout=cfg.query_timeout + 10,
                    )
                except Exception as exc:
                    raise self._translate(exc) from None
            return self._client

    def _translate(self, exc: Exception) -> ToolError:
        """Turn a driver error into a short message without stack traces or credentials."""
        cfg = self._config
        text = str(exc)
        if isinstance(exc, OperationalError):
            reason = _VERSION_SUFFIX.sub("", text.splitlines()[0] if text else "")
            return ToolError(f"Cannot connect to ClickHouse at {cfg.host}:{cfg.port}: {reason}")
        if isinstance(exc, DatabaseError) and (match := _SERVER_ERROR.search(text)):
            code, message = match.groups()
            message = _EXPECTED_LIST.sub("", _VERSION_SUFFIX.sub("", message))
            return ToolError(f"ClickHouse error {code}: {message[:500]}")
        return ToolError(f"ClickHouse request failed: {type(exc).__name__}")


def _parse_result(body: dict[str, Any], max_rows: int) -> QueryResult:
    rows: list[list[Any]] = body["data"]
    truncated = len(rows) > max_rows
    rows = rows[:max_rows]
    size = 0
    for index, row in enumerate(rows):
        size += len(json.dumps(row))
        if size > MAX_RESULT_CHARS:
            rows, truncated = rows[:index], True
            break
    return QueryResult(
        columns=[Column(name=c["name"], type=c["type"]) for c in body["meta"]],
        rows=rows,
        row_count=len(rows),
        truncated=truncated,
    )
