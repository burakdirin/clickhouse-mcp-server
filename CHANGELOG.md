# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - Unreleased

A rewrite. Nothing is backward compatible with 0.1.x.

### Changed (breaking)
- **Read-only by default.** Writes and DDL need `CLICKHOUSE_ALLOW_WRITE=true`.
- **New tools.** `execute_query` and `connect_database` are replaced by `clickhouse_query`
  (always read-only, enforced by ClickHouse) and `clickhouse_execute` (only registered when
  writing is allowed). Each call takes one statement; semicolon-separated batches and `USE`
  are gone, so use fully qualified `database.table` names.
- **Structured results.** Tools return structured output (`columns`, `rows`, `row_count`,
  `truncated`) instead of a JSON string, and errors are reported as tool errors.
  Large integers and Decimals are returned as strings.
- **Environment variables.** `CLICKHOUSE_HOST` is now required (no `localhost` default),
  `CLICKHOUSE_PORT` is the HTTP port (8123/8443, formerly the native 9000), and
  `CLICKHOUSE_READONLY` is replaced by `CLICKHOUSE_ALLOW_WRITE`. Added `CLICKHOUSE_SECURE`,
  `CLICKHOUSE_QUERY_TIMEOUT` and `CLICKHOUSE_MAX_ROWS`. `.env` files are no longer read.
- **Client library.** `clickhouse-driver` (native protocol) is replaced by `clickhouse-connect`
  (HTTP). The server needs the HTTP interface of ClickHouse.
- **MCP SDK 2.** Requires `mcp>=2.3`.

### Fixed
- UUID and Decimal values no longer break JSON serialization.
- Dates keep their date form and `DateTime64` keeps its precision.
- Semicolons inside string literals are no longer treated as statement separators.
- Error messages carry the ClickHouse error code and message, not stack traces.

### Removed
- Smithery configuration (`smithery.yaml`), `requirements.txt`, `.env.example` and the
  `python-dotenv` dependency.

## [0.1.0] - 2025-03-17

### Added
- Initial MCP server implementation for ClickHouse database integration.

[0.2.0]: https://github.com/burakdirin/clickhouse-mcp-server/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/burakdirin/clickhouse-mcp-server/releases/tag/v0.1.0
