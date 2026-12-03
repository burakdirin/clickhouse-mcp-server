<!-- mcp-name: io.github.burakdirin/clickhouse-mcp-server -->

# ClickHouse MCP Server

An [MCP](https://modelcontextprotocol.io) server that lets AI assistants explore and query a
[ClickHouse](https://clickhouse.com) database. It is **read-only by default**: writing needs an
explicit opt-in.

It talks to ClickHouse over HTTP(S) with the official
[`clickhouse-connect`](https://github.com/ClickHouse/clickhouse-connect) client and runs over stdio.

## Tools

| Tool | Available | What it does |
| --- | --- | --- |
| `clickhouse_query` | always | Runs one read-only statement (`SELECT`, `WITH`, `SHOW`, `DESC`, `DESCRIBE`, `EXISTS`, `EXPLAIN`). Returns `columns`, `rows`, `row_count` and a `truncated` flag. |
| `clickhouse_execute` | only with `CLICKHOUSE_ALLOW_WRITE=true` | Runs one statement that changes data or schema (`INSERT`, `CREATE`, `ALTER`, `DROP`, ...). Returns once it has finished; rows it returns are discarded. |

Both tools take a single `sql` argument holding exactly one statement; ClickHouse's HTTP interface
does not accept several statements per request. Use fully qualified `database.table` names. There
is no tool for switching databases: `CLICKHOUSE_DATABASE` only sets the default.

`clickhouse_query` only runs statements that start with `SELECT`, `WITH`, `SHOW`, `DESC`,
`DESCRIBE`, `EXISTS` or `EXPLAIN`, and ClickHouse runs them in read-only mode: either the user is
already read-only, or the server switches every request to `readonly = 1` (see
[Security](#security)). Results are streamed and capped at `CLICKHOUSE_MAX_ROWS` rows and 256 KB
of UTF-8 row data; `truncated` is `true` when more data matched. Each response carries the rows
twice, as structured content and as the same JSON in text, so it stays under about 512 KB.
Integers beyond 2^53 and Decimals that a float cannot hold exactly are returned as strings, NaN
and Inf as `null`, dates and times as strings, named tuples as objects, and invalid UTF-8 with
replacement characters. The server sets the output settings that give this representation; for
a `readonly = 1` user, who may not change them, the profile's own output settings apply.

## Installation

You need [uv](https://docs.astral.sh/uv/). The server is started by your MCP client; there is
nothing to run by hand.

### Claude Code

```bash
claude mcp add clickhouse \
  --env CLICKHOUSE_HOST=localhost \
  --env CLICKHOUSE_USER=readonly_user \
  --env CLICKHOUSE_PASSWORD=your-password \
  -- uvx clickhouse-mcp-server
```

### Claude Desktop and other clients

Add this to the client's MCP configuration (for Claude Desktop, `claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "clickhouse": {
      "command": "uvx",
      "args": ["clickhouse-mcp-server"],
      "env": {
        "CLICKHOUSE_HOST": "localhost",
        "CLICKHOUSE_USER": "readonly_user",
        "CLICKHOUSE_PASSWORD": "your-password"
      }
    }
  }
}
```

### Docker

```bash
docker build -t clickhouse-mcp-server .
docker run -i --rm -e CLICKHOUSE_HOST=host.docker.internal clickhouse-mcp-server
```

Use `docker run -i ...` as the `command` of the configuration above. `host.docker.internal`
reaches a ClickHouse on your machine with Docker Desktop; on Linux, also pass
`--add-host=host.docker.internal:host-gateway`.

## Configuration

The server is configured only through environment variables. It does not read `.env` files.
Invalid values stop the server at startup with a message saying which one.

| Variable | Default | Description |
| --- | --- | --- |
| `CLICKHOUSE_HOST` | required | Host name or IP address, without scheme or port. |
| `CLICKHOUSE_PORT` | `8123`, or `8443` when `CLICKHOUSE_SECURE` is true | HTTP(S) port. |
| `CLICKHOUSE_USER` | `default` | User name. |
| `CLICKHOUSE_PASSWORD` | empty | Password. |
| `CLICKHOUSE_DATABASE` | the user's default | Default database. |
| `CLICKHOUSE_SECURE` | `false` | Use HTTPS. |
| `CLICKHOUSE_VERIFY` | `true` | Verify the server's TLS certificate. Turn off only for self-signed test servers. |
| `CLICKHOUSE_ALLOW_WRITE` | `false` | Register the `clickhouse_execute` tool. |
| `CLICKHOUSE_QUERY_TIMEOUT` | `30` | Seconds before ClickHouse stops a statement. |
| `CLICKHOUSE_MAX_ROWS` | `1000` | Most rows `clickhouse_query` returns. |

## Security

The ClickHouse user's grants are the real control: everything the user may read, the assistant
can read, and query results are sent to your AI provider. Use a dedicated user and
`GRANT SELECT` on the databases the assistant should see and nothing else.

`clickhouse_query` adds two layers on top. It refuses any statement that does not start with one
of the reading keywords above, because ClickHouse's read-only mode still allows statements such
as `BACKUP`, some `SYSTEM` commands and `KILL QUERY`. And it runs every statement in read-only
mode, which blocks writes. How read-only mode is enforced depends on the user's `readonly`
setting:

| User's `readonly` | What happens |
| --- | --- |
| `0` (the default) | The server sends `readonly = 1` with every `clickhouse_query` request, along with its timeout, row cap and output settings. If a profile constraint forbids changing `readonly`, `clickhouse_query` refuses to run. |
| `1` | ClickHouse blocks writes and every setting change, so the server cannot apply its own timeout, row cap or output settings; it logs which on stderr. Rows and size are still capped on the client and the call still gives up after `CLICKHOUSE_QUERY_TIMEOUT` plus 10 seconds. Put `max_execution_time` and `cancel_http_readonly_queries_on_client_close = 1` in the profile, or a query keeps running on the server after the call gave up, and leave the output settings at their defaults. |
| `2` | ClickHouse blocks writes but allows setting changes. The server applies its settings, but a statement can override them with a `SETTINGS` clause, so put limits that matter in profile constraints. Table functions such as `url`, `file` and `remote` run if the user's grants allow them, so grant only `SELECT` on databases. |

The server sets no memory or scan limits of its own; put `max_memory_usage` and
`max_bytes_to_read` in the user's settings profile. A profile that keeps limits in force
whichever way the server behaves is `readonly = 2` with constrained limits. `MIN 1` matters
because `0` means unlimited, and the `max_execution_time` maximum must be at least
`CLICKHOUSE_QUERY_TIMEOUT`, which the server asks for on every query:

```sql
CREATE SETTINGS PROFILE mcp_profile SETTINGS
    readonly = 2,
    max_execution_time = 30 MIN 1 MAX 60,
    max_memory_usage = 4000000000 MIN 1 MAX 4000000000,
    max_bytes_to_read = 50000000000 MIN 1 MAX 50000000000;
CREATE USER mcp IDENTIFIED BY 'your-password' SETTINGS PROFILE 'mcp_profile';
GRANT SELECT ON analytics.* TO mcp;
```

Writing is opt-in. With `CLICKHOUSE_ALLOW_WRITE=true` the server also offers
`clickhouse_execute`, which runs with all privileges of the configured user, including `DROP`.
Enable it only with a user whose grants match what you are willing to let the assistant change,
and keep your client's tool-call confirmation on. A user that may read `system.processes` can
cancel its own queries with `KILL QUERY`, so do not share this user with other workloads. The
password is only used to connect; it is never included in tool results or error messages.

## Development

```bash
uv sync
```

The tests run against a real ClickHouse, with a user that may create users (some tests run as
read-only users). Start one, for example with Docker:

```bash
docker run -d --rm -p 8123:8123 -e CLICKHOUSE_USER=ci -e CLICKHOUSE_PASSWORD=ci \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:26.9
```

then point the tests at it with the same variables the server uses (the host defaults to
`localhost`):

```bash
export CLICKHOUSE_USER=ci CLICKHOUSE_PASSWORD=ci
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run pyright
```

To release, set the new version in `pyproject.toml` and both places in `server.json`, date the
CHANGELOG entry, and push a `vX.Y.Z` tag; the release workflow publishes to PyPI and the MCP Registry.

## License

[MIT](LICENSE)
