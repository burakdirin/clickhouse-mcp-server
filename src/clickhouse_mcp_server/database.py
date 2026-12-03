"""ClickHouse access: one lazily created HTTP client, streamed read-only results, clear errors."""

import asyncio
import contextlib
import json
import logging
import re
from collections.abc import AsyncIterable, AsyncIterator, Mapping
from decimal import Decimal
from typing import Any, cast

import clickhouse_connect
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.common import StreamContext
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from clickhouse_connect.driver.models import SettingDef
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, Field

from .config import Config

logger = logging.getLogger(__name__)

# Upper bound on the UTF-8 size of the rows handed back to the model.
MAX_RESULT_BYTES = 256_000

# One JSON array per line after a line of column names and a line of column types, so rows
# can be read one by one and the stream closed as soon as enough have arrived.
_FORMAT = "JSONCompactEachRowWithNamesAndTypes"
# Integers beyond this lose precision in common JSON parsers.
_MAX_SAFE_INT = 2**53 - 1

_SERVER_ERROR = re.compile(r"Code: (\d+)\. DB::\w*Exception: ([^\n]*)")
# Version and URL suffixes, and the token list syntax errors append, are noise for the model.
_NOISE = re.compile(r" Expected one of:.*$| \((?:version|for url) .*$")

_FORMAT_ERROR = (
    "Could not read the result. Remove any FORMAT clause from the statement; "
    "clickhouse_query chooses the output format itself."
)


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
        self._query_settings: dict[str, Any] | None = None
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def query(self, sql: str) -> QueryResult:
        """Run one statement in read-only mode and return at most max_rows rows."""
        client = await self._connect()
        settings = self._read_only_settings(client)
        try:
            stream = await client.raw_stream(sql, settings=settings)
        except Exception as exc:
            raise self._translate(exc) from exc
        try:
            async with stream:
                return await _read_result(_chunks(stream), self._config.max_rows)
        except ToolError:
            raise
        except TimeoutError as exc:
            raise self._translate(exc) from exc
        except Exception as exc:
            raise ToolError(
                f"Lost the connection to ClickHouse at {self._address} while reading the "
                f"result ({type(exc).__name__})"
            ) from exc

    async def execute(self, sql: str) -> ExecuteResult:
        """Run one statement that may change data or schema."""
        client = await self._connect()
        settings = _changeable(client.server_settings, {"max_execution_time": self._timeout})
        try:
            summary = await client.command(sql, settings=settings)
        except Exception as exc:
            raise self._translate(exc) from exc
        return ExecuteResult(written_rows=getattr(summary, "written_rows", 0))

    @property
    def _address(self) -> str:
        return f"{self._config.host}:{self._config.port}"

    @property
    def _timeout(self) -> int:
        return self._config.query_timeout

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
                        verify=cfg.verify,
                        send_receive_timeout=cfg.query_timeout + 10,
                    )
                except Exception as exc:
                    raise self._translate(exc) from exc
            return self._client

    def _read_only_settings(self, client: AsyncClient) -> dict[str, Any]:
        """Settings for clickhouse_query, limited to those this ClickHouse user may change.

        ClickHouse rejects a request that changes a setting the user's profile fixes, so only
        changeable settings are sent. Read-only mode itself is not optional: the user must
        already be read-only or be allowed to switch to it.
        """
        if self._query_settings is not None:
            return self._query_settings
        server = client.server_settings
        cfg = self._config
        settings: dict[str, Any] = {}
        readonly = server.get("readonly")
        if readonly is None or readonly.value == "0":
            if not _is_changeable(server, "readonly"):
                raise ToolError(
                    f"The ClickHouse user {cfg.user!r} is not read-only and may not switch to "
                    "read-only mode, so clickhouse_query refuses to run. Use a user with "
                    "readonly = 1 or 2 in its settings profile, or one allowed to change readonly."
                )
            settings["readonly"] = 1
        if not _is_changeable(server, "default_format"):
            raise ToolError(
                f"The ClickHouse user {cfg.user!r} may not change default_format, which "
                "clickhouse_query needs to read results."
            )
        settings["default_format"] = _FORMAT
        optional = {
            "max_execution_time": self._timeout,
            # Lets the server stop after one row more than needed to detect truncation.
            "max_result_rows": cfg.max_rows + 1,
            "result_overflow_mode": "break",
            # Keep large integers, decimals and NaN/Inf lossless by sending them as strings.
            "output_format_json_quote_64bit_integers": 1,
            "output_format_json_quote_decimals": 1,
            "output_format_json_quote_denormals": 1,
        }
        applied = _changeable(server, optional)
        if "result_overflow_mode" not in applied:
            # Without "break", hitting max_result_rows would fail the query instead.
            applied.pop("max_result_rows", None)
        if skipped := sorted(set(optional) - set(applied)):
            logger.warning(
                "The ClickHouse user %r may not change %s; clickhouse_query runs without them. "
                "Row and size caps still apply on the client.",
                cfg.user,
                ", ".join(skipped),
            )
        self._query_settings = settings | applied
        return self._query_settings

    def _translate(self, exc: Exception) -> ToolError:
        """Turn a driver error into a short message without stack traces or credentials."""
        if isinstance(exc, ToolError):
            return exc
        cause = exc.__cause__ if isinstance(exc, OperationalError) else exc
        if isinstance(cause, TimeoutError):
            message = (
                f"Timed out waiting for ClickHouse at {self._address} "
                f"after {self._timeout + 10} seconds"
            )
        elif isinstance(exc, OperationalError):
            reason = _first_line(exc).removeprefix("Network Error: ")
            message = f"Cannot reach ClickHouse at {self._address}: {reason}"
        elif isinstance(exc, DatabaseError):
            message = _server_message(str(exc)) or f"ClickHouse client error: {_first_line(exc)}"
        else:
            message = f"ClickHouse request failed: {type(exc).__name__}: {_first_line(exc)}"
        return ToolError(message[:600])


def _is_changeable(server: Mapping[str, SettingDef], name: str) -> bool:
    setting = server.get(name)
    return setting is not None and not setting.readonly


def _changeable(server: Mapping[str, SettingDef], settings: dict[str, Any]) -> dict[str, Any]:
    return {name: value for name, value in settings.items() if _is_changeable(server, name)}


def _first_line(exc: Exception) -> str:
    text = str(exc).strip()
    return _NOISE.sub("", text.splitlines()[0]) if text else type(exc).__name__


def _server_message(text: str) -> str | None:
    """Extract "ClickHouse error <code>: <message>" from an error ClickHouse sent."""
    if match := _SERVER_ERROR.search(text):
        code, message = match.groups()
        return f"ClickHouse error {code}: {_NOISE.sub('', message)[:500]}"
    return None


async def _chunks(stream: StreamContext) -> AsyncIterator[bytes]:
    """The response body as it arrives; clickhouse-connect does not type its stream."""
    async for chunk in stream:
        yield cast("bytes", chunk)


class _LineTooLongError(Exception):
    """A single line of the result is larger than the whole result may be."""


class _Lines:
    """Splits a byte stream into lines without ever buffering more than the result budget."""

    def __init__(self, chunks: AsyncIterable[bytes]) -> None:
        self._chunks = aiter(chunks)
        self._buffer = bytearray()

    async def next(self) -> bytes | None:
        while (end := self._buffer.find(b"\n")) < 0:
            if len(self._buffer) > MAX_RESULT_BYTES:
                raise _LineTooLongError
            chunk = await anext(self._chunks, None)
            if chunk is None:
                line = bytes(self._buffer)
                self._buffer.clear()
                return line or None
            self._buffer += chunk
        line = bytes(self._buffer[:end])
        del self._buffer[: end + 1]
        return line

    async def rest(self) -> bytes:
        """Whatever is left in the stream, up to the result budget.

        Used to read an error message. ClickHouse aborts the response after it, so a broken
        connection here ends the message rather than being an error of its own.
        """
        with contextlib.suppress(Exception):
            while len(self._buffer) <= MAX_RESULT_BYTES:
                chunk = await anext(self._chunks, None)
                if chunk is None:
                    break
                self._buffer += chunk
        return bytes(self._buffer)


async def _read_result(chunks: AsyncIterator[bytes], max_rows: int) -> QueryResult:
    lines = _Lines(chunks)
    try:
        names = await _parse_line(lines, await lines.next())
        if names is None:  # No result set, as for USE or SYSTEM statements.
            return QueryResult(columns=[], rows=[], row_count=0, truncated=False)
        types = await _parse_line(lines, await lines.next())
    except _LineTooLongError:
        raise ToolError("The result has too many columns to return; select fewer.") from None
    if not _is_header(names) or not _is_header(types) or len(names) != len(types):
        raise ToolError(_FORMAT_ERROR)
    columns = [Column(name=name, type=type_) for name, type_ in zip(names, types, strict=True)]

    rows: list[list[Any]] = []
    size = 0
    while True:
        try:
            line = await lines.next()
        except _LineTooLongError:
            return QueryResult(columns=columns, rows=rows, row_count=len(rows), truncated=True)
        if line is None:
            return QueryResult(columns=columns, rows=rows, row_count=len(rows), truncated=False)
        size += len(line) + 1
        if len(rows) == max_rows or size > MAX_RESULT_BYTES:
            return QueryResult(columns=columns, rows=rows, row_count=len(rows), truncated=True)
        row = await _parse_line(lines, line)
        if not isinstance(row, list) or len(row) != len(columns):
            raise ToolError(_FORMAT_ERROR)
        rows.append(row)


async def _parse_line(lines: _Lines, line: bytes | None) -> Any:
    """Decode one line of the result.

    A line that is not JSON is either the start of an error ClickHouse reports after it has
    begun sending rows, or the output of a FORMAT clause in the statement.
    """
    if line is None:
        return None
    try:
        return json.loads(line, parse_int=_parse_int, parse_float=_parse_float)
    except ValueError:
        text = (line + b"\n" + await lines.rest()).decode(errors="replace")
        raise ToolError(_server_message(text) or _FORMAT_ERROR) from None


def _is_header(value: Any) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _parse_int(text: str) -> int | str:
    """Keep integers that JSON consumers cannot hold exactly as strings.

    Only needed when the user may not change output_format_json_quote_64bit_integers.
    """
    value = int(text)
    return value if abs(value) <= _MAX_SAFE_INT else text


def _parse_float(text: str) -> float | str:
    """Keep numbers a float cannot represent exactly as strings, for example wide Decimals.

    Only needed when the user may not change output_format_json_quote_decimals.
    """
    value = float(text)
    return value if Decimal(repr(value)) == Decimal(text) else text
