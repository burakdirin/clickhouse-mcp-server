"""Server configuration, read from CLICKHOUSE_* environment variables."""

import ipaddress
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}
_HOSTNAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?")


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
    verify: bool = True
    allow_write: bool = False
    query_timeout: int = 30
    max_rows: int = 1000

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Config":
        secure = _get_bool(env, "CLICKHOUSE_SECURE", default=False)
        return cls(
            host=_get_host(env),
            port=_get_int(env, "CLICKHOUSE_PORT", default=8443 if secure else 8123, maximum=65535),
            user=env.get("CLICKHOUSE_USER") or "default",
            password=env.get("CLICKHOUSE_PASSWORD", ""),
            database=env.get("CLICKHOUSE_DATABASE") or None,
            secure=secure,
            verify=_get_bool(env, "CLICKHOUSE_VERIFY", default=True),
            allow_write=_get_bool(env, "CLICKHOUSE_ALLOW_WRITE", default=False),
            query_timeout=_get_int(env, "CLICKHOUSE_QUERY_TIMEOUT", default=30, maximum=3600),
            max_rows=_get_int(env, "CLICKHOUSE_MAX_ROWS", default=1000, maximum=100_000),
        )


def _get_host(env: Mapping[str, str]) -> str:
    host = env.get("CLICKHOUSE_HOST", "").strip()
    if not host:
        raise ConfigError("CLICKHOUSE_HOST is required")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        if not _HOSTNAME.fullmatch(host):
            raise ConfigError(
                "CLICKHOUSE_HOST must be a bare host name or IP address, without scheme, "
                f"port or path (use CLICKHOUSE_PORT and CLICKHOUSE_SECURE), got {host!r}"
            ) from None
    return host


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
    if not raw.isdecimal() or not 1 <= int(raw) <= maximum:
        raise ConfigError(f"{name} must be a whole number from 1 to {maximum}, got {raw!r}")
    return int(raw)
