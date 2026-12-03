"""Server configuration, read from CLICKHOUSE_* environment variables."""

from collections.abc import Mapping
from dataclasses import dataclass, field

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


class ConfigError(ValueError):
    """The environment holds a missing or invalid setting."""


@dataclass(frozen=True)
class Config:
    host: str
    port: int
    user: str = "default"
    password: str = field(default="", repr=False)
    database: str | None = None
    secure: bool = False
    allow_write: bool = False
    query_timeout: int = 30
    max_rows: int = 1000

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Config":
        host = env.get("CLICKHOUSE_HOST", "").strip()
        if not host:
            raise ConfigError("CLICKHOUSE_HOST is required")
        secure = _get_bool(env, "CLICKHOUSE_SECURE", default=False)
        return cls(
            host=host,
            port=_get_int(env, "CLICKHOUSE_PORT", default=8443 if secure else 8123, maximum=65535),
            user=env.get("CLICKHOUSE_USER") or "default",
            password=env.get("CLICKHOUSE_PASSWORD", ""),
            database=env.get("CLICKHOUSE_DATABASE") or None,
            secure=secure,
            allow_write=_get_bool(env, "CLICKHOUSE_ALLOW_WRITE", default=False),
            query_timeout=_get_int(env, "CLICKHOUSE_QUERY_TIMEOUT", default=30, maximum=3600),
            max_rows=_get_int(env, "CLICKHOUSE_MAX_ROWS", default=1000, maximum=100_000),
        )


def _get_bool(env: Mapping[str, str], name: str, *, default: bool) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in _TRUE:
        return True
    if raw in _FALSE:
        return False
    raise ConfigError(f"{name} must be true or false, got {raw!r}")


def _get_int(env: Mapping[str, str], name: str, *, default: int, maximum: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from None
    if not 1 <= value <= maximum:
        raise ConfigError(f"{name} must be between 1 and {maximum}, got {value}")
    return value
