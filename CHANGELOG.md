# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - Unreleased

A rewrite. Nothing is backward compatible with 0.1.x.

### Changed (breaking)
- **Read-only by default.** Writes and DDL need `CLICKHOUSE_ALLOW_WRITE=true`.
- **New tools.** `execute_query` and `connect_database` are replaced by `clickhouse_query`
  (only reading statements, run in ClickHouse's read-only mode) and `clickhouse_execute` (only
  registered when writing is allowed). Each call takes one statement; semicolon-separated
  batches and `USE` are gone, so use fully qualified `database.table` names.
- **Structured results.** Tools return structured output (`columns`, `rows`, `row_count`,
  `truncated`) with the same data as compact JSON text, and errors are reported as tool errors.
  Integers beyond 2^53 and Decimals a float cannot hold exactly are returned as strings, the
  same for every user profile. `clickhouse_query` results are streamed and capped by rows and
  by 256 KB of UTF-8; rows a `clickhouse_execute` statement returns are discarded.
- **Environment variables.** `CLICKHOUSE_HOST` is now required (no `localhost` default) and must
  be a bare host name or IP address, `CLICKHOUSE_PORT` is the HTTP port (8123/8443, formerly the
  native 9000), and `CLICKHOUSE_READONLY` is replaced by `CLICKHOUSE_ALLOW_WRITE`. Added `CLICKHOUSE_SECURE`,
  `CLICKHOUSE_VERIFY`, `CLICKHOUSE_QUERY_TIMEOUT` and `CLICKHOUSE_MAX_ROWS`. `.env` files are no
  longer read.
- **Client library.** `clickhouse-driver` (native protocol) is replaced by `clickhouse-connect`
  (HTTP). The server needs the HTTP interface of ClickHouse.
- **MCP SDK 2.** Requires `mcp>=2.3`.

### Added
- Users whose profile sets `readonly = 1` or `2` work; the server only sends
  settings the user may change and refuses to query with a user that cannot be made read-only.

### Fixed
- UUID and Decimal values no longer break JSON serialization.
- Dates keep their date form and `DateTime64` keeps its precision.
- Semicolons inside string literals are no longer treated as statement separators.
- Error messages carry the ClickHouse error code and message, not stack traces, including
  errors raised after rows were sent, and say whether ClickHouse was unreachable or timed out.

### Removed
- Smithery configuration (`smithery.yaml`), `requirements.txt`, `.env.example` and the
  `python-dotenv` dependency.

## [0.1.0] - 2025-03-17

### Added
- Initial MCP server implementation for ClickHouse database integration.

[0.2.0]: https://github.com/burakdirin/clickhouse-mcp-server/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/burakdirin/clickhouse-mcp-server/releases/tag/v0.1.0
