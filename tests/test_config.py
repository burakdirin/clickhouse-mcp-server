import pytest

from clickhouse_mcp_server.config import Config, ConfigError


def test_defaults() -> None:
    config = Config.from_env({"CLICKHOUSE_HOST": "db.example.com"})

    assert config.host == "db.example.com"
    assert config.port == 8123
    assert config.user == "default"
    assert config.database is None
    assert config.secure is False
    assert config.verify is True
    assert config.allow_write is False


def test_secure_changes_the_default_port() -> None:
    config = Config.from_env({"CLICKHOUSE_HOST": "h", "CLICKHOUSE_SECURE": "true"})

    assert config.secure is True
    assert config.port == 8443


def test_values_are_read_from_the_environment() -> None:
    config = Config.from_env(
        {
            "CLICKHOUSE_HOST": "h",
            "CLICKHOUSE_PORT": "9000",
            "CLICKHOUSE_USER": "reader",
            "CLICKHOUSE_PASSWORD": "pw",
            "CLICKHOUSE_DATABASE": "analytics",
            "CLICKHOUSE_VERIFY": "false",
            "CLICKHOUSE_ALLOW_WRITE": "1",
            "CLICKHOUSE_QUERY_TIMEOUT": "5",
            "CLICKHOUSE_MAX_ROWS": "50",
        }
    )

    assert (config.port, config.user, config.password, config.database) == (
        9000,
        "reader",
        "pw",
        "analytics",
    )
    assert (config.verify, config.allow_write) == (False, True)
    assert (config.query_timeout, config.max_rows) == (5, 50)


@pytest.mark.parametrize("host", ["localhost", "ch-1.internal.example.com", "10.0.0.7", "::1"])
def test_bare_host_names_and_addresses_are_accepted(host: str) -> None:
    assert Config.from_env({"CLICKHOUSE_HOST": host}).host == host


@pytest.mark.parametrize(
    ("env", "fragment"),
    [
        ({}, "CLICKHOUSE_HOST is required"),
        ({"CLICKHOUSE_HOST": "https://db.example.com"}, "CLICKHOUSE_HOST must be a bare host"),
        ({"CLICKHOUSE_HOST": "db.example.com:8443"}, "CLICKHOUSE_HOST must be a bare host"),
        ({"CLICKHOUSE_HOST": "h", "CLICKHOUSE_PORT": "abc"}, "CLICKHOUSE_PORT must be a whole"),
        ({"CLICKHOUSE_HOST": "h", "CLICKHOUSE_PORT": "70000"}, "CLICKHOUSE_PORT must be a whole"),
        ({"CLICKHOUSE_HOST": "h", "CLICKHOUSE_ALLOW_WRITE": "maybe"}, "must be true or false"),
        ({"CLICKHOUSE_HOST": "h", "CLICKHOUSE_MAX_ROWS": "0"}, "CLICKHOUSE_MAX_ROWS must be"),
    ],
)
def test_invalid_configuration_fails_with_a_clear_message(
    env: dict[str, str], fragment: str
) -> None:
    with pytest.raises(ConfigError, match=fragment):
        Config.from_env(env)


def test_password_is_not_in_repr() -> None:
    assert "hunter2" not in repr(Config(host="h", port=1, password="hunter2"))
