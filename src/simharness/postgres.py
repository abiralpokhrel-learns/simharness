"""Shadow recording for Postgres clients.

A shadow recorder observes a real ``psycopg`` connection without virtualising
it: connect, statements, parameter payloads, affected-row counts, commits,
rollbacks, errors and close are written to a v2 interaction tape. Result rows
are reduced to a SHA-256 digest over canonical row JSON; the rows themselves
never enter the tape.

Nothing here imports ``psycopg`` at module load time. The real adapter is
optional and the recorder works with any object implementing the small protocol
below, which is how the test suite uses a deterministic fake.
"""

from __future__ import annotations

import base64
import datetime as dt
import importlib
import re
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from simharness.kafka import sanitize_config
from simharness.tape import TAPE_VERSION_V2, Tape, TapeError, TapeWriter
from simharness.trace import canonical_json

POSTGRES_NONDETERMINISM: tuple[str, ...] = (
    "wall_clock",
    "statement_order",
    "commit_acks",
    "client_errors",
    "result_digests",
)

POSTGRES_SHADOW_OPS = frozenset(
    {
        "connect",
        "execute",
        "executemany",
        "commit",
        "rollback",
        "execute_error",
        "close",
    }
)

_DSN_SECRET_MARKERS = ("password", "secret", "token", "credential")
_DSN_KEY = r"[A-Za-z0-9_.-]*(?:" + "|".join(_DSN_SECRET_MARKERS) + r")[A-Za-z0-9_.-]*"
_DSN_USERINFO = re.compile(r"(?i)(//[^/@\s:]*:)[^/\s]*@")
_DSN_QUERY = re.compile(r"(?i)([?&]" + _DSN_KEY + r"=)[^&\s]*")
_DSN_KEYWORD = re.compile(
    r"(?i)(\b" + _DSN_KEY + r"\s*=\s*)(?:'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|[^\s&]+)"
)
_HEX_LENGTH = 64

_EXECUTE_FIELDS = frozenset({"statement", "parameters", "row_count", "result_digest"})
_EXECUTEMANY_FIELDS = frozenset({"statement", "parameters", "row_count"})
_ERROR_FIELDS = frozenset({"statement", "parameters", "operation", "error"})
_CONNECT_FIELDS = frozenset({"dsn", "config"})


class PostgresTapeError(TapeError):
    """A Postgres interaction tape is structurally incomplete or inconsistent."""


class PostgresConnectionLike(Protocol):
    def execute(self, statement: Any, params: Any = None) -> Any: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def close(self) -> None: ...


def sanitize_dsn(dsn: str) -> str:
    """Redact passwords and other credentials from a libpq DSN or URI."""
    if not isinstance(dsn, str):
        raise TypeError("dsn must be a str")
    redacted = _DSN_USERINFO.sub(r"\1<redacted>@", dsn)
    redacted = _DSN_QUERY.sub(r"\1<redacted>", redacted)
    return _DSN_KEYWORD.sub(r"\1<redacted>", redacted)


def sanitize_postgres_config(
    dsn: str | None = None, config: Mapping[str, object] | None = None
) -> dict[str, Any]:
    """Build a tape-safe DSN plus option mapping using the Kafka redaction rules."""
    cleaned: dict[str, Any] = {}
    if dsn is not None:
        cleaned["dsn"] = sanitize_dsn(dsn)
    if config:
        for key, value in sanitize_config(config).items():
            if key.lower() in {"dsn", "conninfo"} and isinstance(value, str):
                cleaned[key] = sanitize_dsn(value)
            else:
                cleaned[key] = value
    return cleaned


def encode_parameters(value: object) -> Any:
    """Encode a SQL parameter tree as deterministic, JSON-safe tape data."""
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float):
        return {"__float__": repr(value)}
    if isinstance(value, bytes):
        return {"__bytes__": base64.b64encode(value).decode("ascii")}
    if isinstance(value, dt.datetime):
        return {"__datetime__": value.isoformat()}
    if isinstance(value, dt.date):
        return {"__date__": value.isoformat()}
    if isinstance(value, dt.time):
        return {"__time__": value.isoformat()}
    if isinstance(value, Decimal):
        return {"__decimal__": str(value)}
    if isinstance(value, UUID):
        return {"__uuid__": str(value)}
    if isinstance(value, Mapping):
        return {str(key): encode_parameters(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        encoded = [encode_parameters(item) for item in value]
        encoded.sort(key=canonical_json)
        return encoded
    if isinstance(value, (list, tuple)):
        return [encode_parameters(item) for item in value]
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return {"__isoformat__": str(isoformat())}
    return {"__repr__": repr(value)}


def encode_row(row: object) -> Any:
    """Encode one result row without recording its contents in the clear."""
    if isinstance(row, Mapping):
        return {str(key): encode_parameters(value) for key, value in row.items()}
    if isinstance(row, (list, tuple)):
        return [encode_parameters(value) for value in row]
    return encode_parameters(row)


def result_digest(rows: Iterable[object]) -> str:
    """Return a SHA-256 digest over canonical row JSON."""
    encoded = [encode_row(row) for row in rows]
    return sha256(canonical_json(encoded).encode("ascii")).hexdigest()


def _statement_text(statement: object) -> str:
    if isinstance(statement, str):
        return statement
    return str(statement)


def _row_count(cursor: object) -> int:
    count = getattr(cursor, "rowcount", -1)
    if isinstance(count, bool) or not isinstance(count, int):
        return -1
    return count


def _executemany(
    connection: object, statement: object, parameters: Sequence[object]
) -> Any:
    method = getattr(connection, "executemany", None)
    if callable(method):
        return method(statement, parameters)
    cursor_factory = getattr(connection, "cursor", None)
    if not callable(cursor_factory):
        raise TypeError("connection supports neither executemany nor cursor()")
    cursor = cursor_factory()
    return cursor.executemany(statement, parameters)


def _error_json(error: BaseException) -> dict[str, Any]:
    code = getattr(error, "sqlstate", None)
    if code is None:
        code = getattr(error, "pgcode", None)
    if code is None:
        code = getattr(error, "code", None)
    if isinstance(code, bool) or not isinstance(code, (str, int)):
        code = None if code is None else str(code)
    return {
        "type": type(error).__name__,
        "code": code,
        "message": str(error),
    }


class ShadowPostgresClient:
    """Wrap a Postgres connection and log every interaction to a v2 tape.

    The wrapper delegates everything it does not intercept. ``execute``,
    ``executemany``, ``commit``, ``rollback`` and ``close`` are recorded.
    ``query`` is the result-aware convenience: it executes, fetches all rows and
    records only their digest. Plain ``execute`` returns the driver cursor
    untouched so a pipeline can keep streaming rows itself.
    """

    def __init__(
        self,
        inner: PostgresConnectionLike,
        writer: TapeWriter,
        *,
        dsn: str | None = None,
        config: Mapping[str, object] | None = None,
        clock: Callable[[], int] = time.perf_counter_ns,
        record_connect: bool = True,
    ) -> None:
        if writer.stream is not None:
            raise ValueError("shadow recording requires an event tape (stream=None)")
        self._inner = inner
        self._writer = writer
        self._clock = clock
        self._start_ns = clock()
        self._dsn: str | None
        if dsn is not None:
            self._dsn = sanitize_dsn(dsn)
        else:
            header_dsn = writer.config.get("dsn")
            self._dsn = header_dsn if isinstance(header_dsn, str) else None
        if config is not None:
            self._config = sanitize_postgres_config(config=config)
        else:
            self._config = {
                key: value for key, value in writer.config.items() if key != "dsn"
            }
        self._closed = False
        if record_connect:
            self._writer.event(
                self.now_ns(),
                "connect",
                {"dsn": self._dsn, "config": dict(self._config)},
            )

    def now_ns(self) -> int:
        return max(0, self._clock() - self._start_ns)

    def execute(self, statement: object, params: object = None) -> Any:
        text = _statement_text(statement)
        encoded = encode_parameters(params)
        try:
            cursor = self._inner.execute(statement, params)
        except Exception as exc:
            self._record_error("execute", text, encoded, exc)
            raise
        self._record_statement(
            "execute",
            statement=text,
            parameters=encoded,
            row_count=_row_count(cursor),
            result_digest=None,
        )
        return cursor

    def query(self, statement: object, params: object = None) -> list[Any]:
        text = _statement_text(statement)
        encoded = encode_parameters(params)
        try:
            cursor = self._inner.execute(statement, params)
            rows = list(cursor.fetchall())
        except Exception as exc:
            self._record_error("query", text, encoded, exc)
            raise
        row_count = _row_count(cursor)
        if row_count < 0:
            row_count = len(rows)
        self._record_statement(
            "execute",
            statement=text,
            parameters=encoded,
            row_count=row_count,
            result_digest=result_digest(rows),
        )
        return rows

    def executemany(
        self, statement: object, params_seq: Sequence[object]
    ) -> Any:
        text = _statement_text(statement)
        parameters = list(params_seq)
        encoded = [encode_parameters(item) for item in parameters]
        try:
            cursor = _executemany(self._inner, statement, parameters)
        except Exception as exc:
            self._record_error("executemany", text, encoded, exc)
            raise
        self._writer.event(
            self.now_ns(),
            "executemany",
            {
                "statement": text,
                "parameters": encoded,
                "row_count": _row_count(cursor),
            },
        )
        return cursor

    def commit(self) -> None:
        self._inner.commit()
        self._writer.event(self.now_ns(), "commit", {})

    def rollback(self) -> None:
        self._inner.rollback()
        self._writer.event(self.now_ns(), "rollback", {})

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._inner.close()
        finally:
            self._closed = True
            self._writer.event(self.now_ns(), "close", {})

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _record_statement(
        self,
        op: str,
        *,
        statement: str,
        parameters: object,
        row_count: int,
        result_digest: str | None,
    ) -> None:
        self._writer.event(
            self.now_ns(),
            op,
            {
                "statement": statement,
                "parameters": parameters,
                "row_count": row_count,
                "result_digest": result_digest,
            },
        )

    def _record_error(
        self, operation: str, statement: str, parameters: object, error: BaseException
    ) -> None:
        self._writer.event(
            self.now_ns(),
            "execute_error",
            {
                "statement": statement,
                "parameters": parameters,
                "operation": operation,
                "error": _error_json(error),
            },
        )


def _psycopg() -> Any:
    try:
        return importlib.import_module("psycopg")
    except ImportError as exc:
        raise RuntimeError(
            "the Postgres adapter requires the optional dependency: "
            'pip install "simharness[postgres]"'
        ) from exc


def connect_postgres(
    dsn: str,
    writer: TapeWriter,
    *,
    connect_options: Mapping[str, object] | None = None,
    clock: Callable[[], int] = time.perf_counter_ns,
) -> ShadowPostgresClient:
    """Open a real psycopg connection and wrap it in a shadow recorder."""
    module = _psycopg()
    options = {} if connect_options is None else dict(connect_options)
    inner: Any = module.connect(dsn, **options)
    return ShadowPostgresClient(inner, writer, dsn=dsn, config=options, clock=clock)


def postgres_tape_writer(
    path: str | Path,
    *,
    program: str,
    dsn: str | None = None,
    config: Mapping[str, object] | None = None,
    meta: dict[str, Any] | None = None,
) -> TapeWriter:
    """Create the event tape a Postgres shadow recorder writes into."""
    header_meta: dict[str, Any] = {} if meta is None else dict(meta)
    header_meta["adapter"] = "postgres"
    return TapeWriter(
        path,
        program=program,
        stream=None,
        meta=header_meta,
        config=sanitize_postgres_config(dsn, config),
        nondeterminism=POSTGRES_NONDETERMINISM,
    )


@dataclass(frozen=True)
class PostgresTapeSummary:
    """Structural summary of a Postgres shadow tape."""

    events: int
    connects: int
    executes: int
    executemany: int
    commits: int
    rollbacks: int
    errors: int
    result_digests: int
    digest: str


def is_postgres_tape(tape: Tape) -> bool:
    """Return whether a loaded v2 tape belongs to the Postgres adapter."""
    if tape.version != TAPE_VERSION_V2 or tape.stream is not None:
        return False
    if tape.meta.get("adapter") == "postgres":
        return True
    return (
        bool(tape.events)
        and tape.events[0].op == "connect"
        and set(POSTGRES_NONDETERMINISM).issubset(tape.nondeterminism)
    )


def verify_postgres_tape(tape: Tape) -> PostgresTapeSummary:
    """Validate that a Postgres tape is complete and internally consistent."""
    if tape.version != TAPE_VERSION_V2 or tape.stream is not None:
        raise PostgresTapeError("not a Postgres interaction tape")
    if not tape.nondeterminism:
        raise PostgresTapeError("tape lacks a nondeterminism inventory")
    missing = [item for item in POSTGRES_NONDETERMINISM if item not in tape.nondeterminism]
    if missing:
        raise PostgresTapeError(
            "tape nondeterminism inventory is missing: " + ", ".join(missing)
        )
    events = tape.events
    if not events:
        raise PostgresTapeError("tape has no events")
    if events[0].op != "connect":
        raise PostgresTapeError("tape does not start with a connect event")
    if events[-1].op != "close":
        raise PostgresTapeError("tape does not end with a close event")

    connects = 0
    executes = 0
    executemany = 0
    commits = 0
    rollbacks = 0
    errors = 0
    result_digests = 0
    connected = False
    closed = False

    for event in events:
        if closed:
            raise PostgresTapeError(f"event {event.seq}: record after close")
        if event.op not in POSTGRES_SHADOW_OPS:
            raise PostgresTapeError(f"event {event.seq}: unknown shadow op {event.op!r}")
        if event.op == "connect":
            if connected:
                raise PostgresTapeError(f"event {event.seq}: duplicate connect")
            _check_fields(event, _CONNECT_FIELDS)
            dsn = event.data.get("dsn")
            if dsn is not None and not isinstance(dsn, str):
                raise PostgresTapeError(f"event {event.seq}: connect dsn must be a str")
            config = event.data.get("config", {})
            if not isinstance(config, dict):
                raise PostgresTapeError(f"event {event.seq}: connect needs a config object")
            connected = True
            connects += 1
        elif event.op in {"execute", "executemany"}:
            if not connected:
                raise PostgresTapeError(f"event {event.seq}: {event.op} before connect")
            _check_fields(
                event,
                _EXECUTE_FIELDS if event.op == "execute" else _EXECUTEMANY_FIELDS,
            )
            _check_statement(event)
            _check_row_count(event)
            digest = event.data.get("result_digest")
            if digest is not None:
                _check_digest(digest, event.seq)
                result_digests += 1
            if event.op == "execute":
                executes += 1
            else:
                executemany += 1
        elif event.op == "execute_error":
            if not connected:
                raise PostgresTapeError(f"event {event.seq}: error before connect")
            _check_fields(event, _ERROR_FIELDS)
            _check_statement(event)
            operation = event.data.get("operation")
            if operation is not None and (
                not isinstance(operation, str) or not operation
            ):
                raise PostgresTapeError(
                    f"event {event.seq}: error operation must be a non-empty str"
                )
            _check_error(event)
            errors += 1
        elif event.op == "commit":
            if not connected:
                raise PostgresTapeError(f"event {event.seq}: commit before connect")
            commits += 1
        elif event.op == "rollback":
            if not connected:
                raise PostgresTapeError(f"event {event.seq}: rollback before connect")
            rollbacks += 1
        elif event.op == "close":
            closed = True

    if not connected:
        raise PostgresTapeError("tape missing connect event")
    if not closed:
        raise PostgresTapeError("tape missing close event")
    digest = sha256(
        canonical_json([{"op": event.op, "data": event.data} for event in events]).encode(
            "ascii"
        )
    ).hexdigest()
    return PostgresTapeSummary(
        events=len(events),
        connects=connects,
        executes=executes,
        executemany=executemany,
        commits=commits,
        rollbacks=rollbacks,
        errors=errors,
        result_digests=result_digests,
        digest=digest,
    )


def _check_fields(event: Any, allowed: frozenset[str]) -> None:
    extra = sorted(set(event.data) - allowed)
    if extra:
        raise PostgresTapeError(
            f"event {event.seq}: unexpected {event.op} fields: {', '.join(extra)}"
        )


def _check_statement(event: Any) -> None:
    statement = event.data.get("statement")
    if not isinstance(statement, str) or not statement:
        raise PostgresTapeError(f"event {event.seq}: {event.op} needs a statement")


def _check_row_count(event: Any) -> None:
    count = event.data.get("row_count")
    if isinstance(count, bool) or not isinstance(count, int) or count < -1:
        raise PostgresTapeError(
            f"event {event.seq}: {event.op} row_count must be an int >= -1"
        )


def _check_digest(value: object, seq: int) -> None:
    if not isinstance(value, str) or len(value) != _HEX_LENGTH:
        raise PostgresTapeError(f"event {seq}: result_digest must be a hex digest")
    try:
        bytes.fromhex(value)
    except ValueError as exc:
        raise PostgresTapeError(f"event {seq}: result_digest must be a hex digest") from exc


def _check_error(event: Any) -> None:
    error = event.data.get("error")
    if not isinstance(error, dict):
        raise PostgresTapeError(f"event {event.seq}: execute_error needs an error object")
    if not isinstance(error.get("type"), str) or not error["type"]:
        raise PostgresTapeError(f"event {event.seq}: error type must be a non-empty str")
    if not isinstance(error.get("message"), str):
        raise PostgresTapeError(f"event {event.seq}: error message must be a str")
    code = error.get("code")
    if code is not None and (isinstance(code, bool) or not isinstance(code, (str, int))):
        raise PostgresTapeError(f"event {event.seq}: error code must be a str, int or null")


def verify_postgres_tape_path(path: str | Path) -> PostgresTapeSummary:
    tape = Tape.load(path)
    if tape.version != TAPE_VERSION_V2:
        raise PostgresTapeError("tape is not a v2 interaction tape")
    return verify_postgres_tape(tape)
