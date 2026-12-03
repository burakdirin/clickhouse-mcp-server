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
| `clickhouse_query` | always | Runs one read-only statement (`SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXISTS`, `EXPLAIN`). Returns `columns`, `rows`, `row_count` and a `truncated` flag. |
| `clickhouse_execute` | only with `CLICKHOUSE_ALLOW_WRITE=true` | Runs one statement that changes data or schema (`INSERT`, `CREATE`, `ALTER`, `DROP`, ...). Returns `written_rows`. |

Both tools take a single `sql` argument holding exactly one statement; ClickHouse's HTTP interface
does not accept several statements per request. Use fully qualified `database.table` names. There
is no tool for switching databases: `CLICKHOUSE_DATABASE` only sets the default.

`clickhouse_query` is made read-only by ClickHouse itself (the `readonly=1` setting on every
request), not by inspecting the SQL. Results are capped at `CLICKHOUSE_MAX_ROWS` rows and about
250 KB of JSON; `truncated` is `true` when more data matched. 64-bit and wider integers, Decimals
and NaN/Inf are returned as strings so no precision is lost.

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

Use `docker run -i ...` as the `command` of the configuration above.

## Configuration

The server is configured only through environment variables. It does not read `.env` files.
Invalid values stop the server at startup with a message saying which one.

| Variable | Default | Description |
| --- | --- | --- |
| `CLICKHOUSE_HOST` | required | ClickHouse host name. |
| `CLICKHOUSE_PORT` | `8123`, or `8443` when `CLICKHOUSE_SECURE` is true | HTTP(S) port. |
| `CLICKHOUSE_USER` | `default` | User name. |
| `CLICKHOUSE_PASSWORD` | empty | Password. |
| `CLICKHOUSE_DATABASE` | the user's default | Default database. |
| `CLICKHOUSE_SECURE` | `false` | Use HTTPS. |
| `CLICKHOUSE_ALLOW_WRITE` | `false` | Register the `clickhouse_execute` tool. |
| `CLICKHOUSE_QUERY_TIMEOUT` | `30` | Seconds before ClickHouse stops a statement. |
| `CLICKHOUSE_MAX_ROWS` | `1000` | Most rows `clickhouse_query` returns. |

## Security

- **Use a dedicated ClickHouse user.** Give it `SELECT` on the databases the assistant should see
  and nothing else, and attach a [settings profile](https://clickhouse.com/docs/operations/settings/settings-profiles)
  with `readonly = 1`. The server's own protections are a second layer: everything the configured
  user may read, the assistant can read.
- **Writing is opt-in.** With `CLICKHOUSE_ALLOW_WRITE=true` the server also offers
  `clickhouse_execute`, which runs with all privileges of the configured user, including `DROP`.
  Enable it only with a user whose grants match what you are willing to let the assistant change,
  and keep your client's tool-call confirmation on.
- **Query results go to the model.** Anything returned is sent to your AI provider. Do not expose
  tables holding data that must not leave your environment.
- The password is only used to connect. It is never included in tool results or error messages.

## Development

```bash
uv sync
```

The tests run against a real ClickHouse. Start one, for example with Docker:

```bash
docker run -d --rm -p 8123:8123 -e CLICKHOUSE_USER=ci -e CLICKHOUSE_PASSWORD=ci \
  clickhouse/clickhouse-server:26.9
```

then point the tests at it with the same variables the server uses (the host defaults to
`localhost`):

```bash
export CLICKHOUSE_USER=ci CLICKHOUSE_PASSWORD=ci
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run pyright
```

## License

[MIT](LICENSE)
