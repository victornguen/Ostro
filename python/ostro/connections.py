"""What `ostro.connection` gives: a secret read as a connection, in the two forms that Airflow reads
from a variable `AIRFLOW_CONN_...`.

The rules are those of `Connection` and `BaseSecretsBackend` in the Airflow Task SDK (Apache-2.0),
its version as pinned in `pyproject.toml`, and are tested against what that code answered
(`oracle/connections.py`). A connection that worked there is so the same here.
"""

import json
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import SplitResult, parse_qsl, unquote, urlsplit

FIELDS = ("conn_type", "description", "host", "login", "password", "schema", "port", "extra", "uri")
EXTRA = "__extra__"  # of a URI's query: all of `extra` as JSON


@dataclass(frozen=True)
class Connection:
    """How to reach a system outside. What the secret does not say is None, or empty.

    Its text, as `print` or a log would show it, has neither the password nor `extra`."""

    type: str | None
    host: str | None
    port: int | None
    login: str | None
    password: str | None = field(repr=False)
    schema: str | None
    extra: dict[str, Any] = field(repr=False)


def parse(text: str) -> Connection:
    """The connection that `text` is. Raises a `ValueError` that quotes nothing of it."""
    text = text.strip()
    if not text:
        raise ValueError("it is empty")
    return _of_json(text) if text.startswith("{") else _of_uri(text)


def _of_json(text: str) -> Connection:
    # `from None`: the errors of these calls quote what they were given.
    try:
        given: dict[str, Any] = json.loads(text)
    except (ValueError, RecursionError):
        raise ValueError("it begins as JSON and does not parse as that") from None
    if not given.keys() <= set(FIELDS):
        raise ValueError("it has other fields than " + ", ".join(FIELDS))
    extra, kind = given.pop("extra", None), given.pop("conn_type", None)
    port = given.pop("port", None) or None
    if (uri := given.pop("uri", None)) is not None:
        if given or kind or port or extra:
            raise ValueError("it has fields beside `uri`, which says them all")
        if not isinstance(uri, str):
            raise ValueError("its `uri` is not text")
        return _of_uri(uri)
    if kind and not isinstance(kind, str):
        raise ValueError("its `conn_type` is not text")
    try:
        port = None if port is None else int(port)
    except (TypeError, ValueError, OverflowError):  # the last of one as large as 1e400
        raise ValueError("its `port` is not a number") from None
    return Connection(
        type=_type(kind) if kind else None,
        host=given.get("host"),
        port=port,
        login=given.get("login"),
        password=given.get("password"),
        schema=given.get("schema"),
        extra=_extra(extra) if isinstance(extra, str) else extra or {},
    )


def _of_uri(uri: str) -> Connection:
    # `https://` may stand before the host, after the type: `http://https://api.example.com`.
    schemes = uri.count("://")
    try:
        kind = urlsplit(uri).scheme
        rest = uri.replace(f"{kind}://", "" if schemes > 1 else "//")
        before = rest.split("://", 1)[0] if schemes > 1 else ""
        if schemes > 2 or "@" in before or ":" in before:  # noqa: PLR2004 - a type and a protocol
            raise ValueError
        parts = urlsplit(rest)
        host, port = _host(parts), parts.port
    except ValueError:
        raise ValueError(
            "it is not a connection's URI: what is special in it must be percent-encoded, every "
            "`://` in its query too"
        ) from None
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    return Connection(
        type=_type(kind),
        host=f"{parts.scheme}://{host}" if host and schemes > 1 and parts.scheme else host,
        port=port,
        login=unquote(parts.username) if parts.username else parts.username,
        password=unquote(parts.password) if parts.password else parts.password,
        schema=unquote(parts.path[1:]),
        extra=_extra(query[EXTRA]) if EXTRA in query else query,
    )


def _host(parts: SplitResult) -> str:
    """In lower case, but for the path of a socket, which is written with `%2F`."""
    host = unquote(parts.hostname or "")
    if "/" not in host:
        return host
    return unquote(parts.netloc.rsplit("@", 1)[-1].split(":", 1)[0])


def _type(kind: str) -> str:
    return "postgres" if kind == "postgresql" else kind.replace("-", "_")


def _extra(text: str) -> Any:  # noqa: ANN401 - an object, unless who wrote it wrote something else
    try:
        return json.loads(text) if text else {}
    except (ValueError, RecursionError):
        return {}
