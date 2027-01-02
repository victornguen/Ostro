"""Records how Airflow's own code reads the text of a connection, for `ostro.connection` to be
tested against.

cd python && uv run python -m oracle.connections > tests/fixtures/connections.json
"""

import importlib.metadata
import json
import logging
import sys

from airflow.sdk import Connection
from airflow.sdk._shared.secrets_backend.base import BaseSecretsBackend

# Every word in these is made up. `p` and the like stand for passwords.
VALUES = [
    # URIs.
    "postgres://ann:word@db.example.com:5432/sales",
    "postgresql://ann@db.example.com/sales",
    "  postgres://db.example.com\n",
    "my-own-type://db.example.com",
    "my_own_type://db.example.com",
    "POSTGRES://ann:word@DB.Example.com/Sales",
    "http://",
    "http://:8080",
    "http://@:8080",
    "//ann:word@db.example.com/x",
    "db.example.com",
    "fs:///",
    "fs://?path=%2Ftmp",
    "aws://AKEY:a%2Fb%2Bc%3D@/?region_name=eu-west-1",
    "x://ann%40example.com:p%40ss%3Aw%2Ford%25@db.example.com/a%2Fb",
    "x://ann:one:two@db.example.com",
    "x://ann:one@two@db.example.com",
    "x://ann:@db.example.com",
    "x://:word@db.example.com",
    "x://@db.example.com",
    "x://ann:wo+rd@db.example.com/sch+ema",
    "x://db.example.com/one/two/",
    "x://db.example.com/?a=1&b=two+words&c=%7B%22d%22%3A1%7D&empty=&a=2",
    "x://db.example.com?a=1",
    "x://db.example.com/s?__extra__=%7B%22a%22%3A+%7B%22b%22%3A+%5B1%2C+null%5D%7D%7D",
    "x://db.example.com/s?__extra__=not+json&a=1",
    "x://db.example.com/s?__extra__=%5B1%2C+2%5D",
    "x://db.example.com/s?__extra__=",
    "x://db.example.com/s?&",
    "x://db.example.com/s#part",
    "x://%2Ftmp%2FSock/db",
    "x://ann:word@%2Ftmp%2FSock:5432/db",
    "x://ann:word@%2Ftmp%3Aa/db",
    "x://[::1]:5432/db",
    "x://[2001:DB8::1]",
    "http://https://api.example.com/v1",
    "http://https://ann:word@api.example.com:8443/v1?a=1",
    "http://https://API.example.com",
    "http://http://api.example.com",
    "x-y://https://api.example.com",
    "http://https://",
    "x://пример.example.com/%D1%8F",
    "x://ann:%zz%4@db.example.com",
    "x://ann:%ff@db.example.com",
    "x://db.example.com:0/",
    # Not to be read.
    "x://a://b://c",
    "x://ann:word@db.example.com/?callback=https://api.example.com",
    "x://db.example.com:port/",
    "x://db.example.com:70000/",
    "x://[::1/db",
    # JSON.
    "{}",
    '{"conn_type": "postgresql", "host": "DB.example.com", "login": "ann", "password": "p@ss/w", '
    '"schema": "sales", "port": 5432}',
    ' {"conn_type": "my-own-type", "port": "5432", "description": "ours"}\n',
    '{"conn_type": "", "host": "", "port": 0, "extra": ""}',
    '{"conn_type": null, "host": null, "port": null, "extra": null}',
    '{"host": "db.example.com"}',
    '{"host": "https://api.example.com", "extra": {"a": {"b": [1, null]}, "c": "d"}}',
    '{"extra": "{\\"a\\": 1}"}',
    '{"extra": "not json"}',
    '{"extra": [1, 2]}',
    '{"extra": {}}',
    '{"uri": "postgres://ann:word@db.example.com/sales?a=1"}',
    '{"uri": "postgres://ann:word@db.example.com/sales", "extra": null, "port": 0}',
    '{"uri": null, "host": "db.example.com"}',
    '{"uri": null}',
    '{"port": 5432.9}',
    '{"port": " 5432 "}',
    '{"password": 12345678, "login": 7}',
    '{"host": "a", "host": "b"}',
    # Not to be read.
    '{"uri": "postgres://db.example.com", "login": "ann"}',
    '{"uri": "x://a://b://c"}',
    '{"conn_id": "crm"}',
    '{"type": "postgres"}',
    '{"port": "http"}',
    '{"port": [1]}',
    '{"conn_type": 5}',
    '{"host": "a",}',
    "{",
    "",
    " \n",
]


def read(text: str) -> dict[str, object] | None:
    """The connection as Airflow gives it to a task; None if it raises."""
    backend = BaseSecretsBackend()
    backend._set_connection_class(Connection)  # as Airflow's own setup does
    try:
        found = backend.deserialize_connection("crm", text)
    except Exception:  # noqa: BLE001 - of many types, none of them for this
        return None
    return {
        "type": found.conn_type,
        "host": found.host,
        "port": found.port,
        "login": found.login,
        "password": found.password,
        "schema": found.schema,
        "extra": found.extra_dejson,
    }


def main() -> None:
    logging.disable()  # it logs each `extra` that is not JSON
    versions = {name: importlib.metadata.version(name) for name in ("apache-airflow-task-sdk",)}
    rows = [{"text": text, "connection": read(text)} for text in VALUES]
    json.dump({"versions": versions, "rows": rows}, sys.stdout, indent=1, ensure_ascii=False)
    print()


if __name__ == "__main__":
    main()
