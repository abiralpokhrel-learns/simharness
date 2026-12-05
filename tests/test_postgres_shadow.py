"""Postgres shadow recorder: complete interaction capture with a fake client."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from simharness.cli import main
from simharness.postgres import (
    POSTGRES_NONDETERMINISM,
    PostgresTapeError,
    ShadowPostgresClient,
    is_postgres_tape,
    postgres_tape_writer,
    result_digest,
    sanitize_dsn,
    sanitize_postgres_config,
    verify_postgres_tape,
    verify_postgres_tape_path,
)
from simharness.tape import Tape, TapeWriter

DSN = "postgresql://alice:s3cret@db.example:5432/orders?sslmode=require&password=querysecret"


class FakePgError(Exception):
    def __init__(self, message: str, sqlstate: str = "23505") -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


@dataclass
class FakeResult:
    rows: list[object] = field(default_factory=list)
    rowcount: int | None = None


class FakeCursor:
    def __init__(self, result: FakeResult) -> None:
        self._rows = list(result.rows)
        self.rowcount = len(self._rows) if result.rowcount is None else result.rowcount

    def fetchall(self) -> list[object]:
        return list(self._rows)


class FakeConnection:
    def __init__(self, script: list[FakeResult | BaseException]) -> None:
        self.script = list(script)
        self.executed: list[tuple[object, object]] = []
        self.executed_many: list[tuple[object, list[object]]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def _next(self, default: FakeResult) -> FakeResult | BaseException:
        return self.script.pop(0) if self.script else default

    def execute(self, statement: object, params: object = None) -> FakeCursor:
        self.executed.append((statement, params))
        item = self._next(FakeResult())
        if isinstance(item, BaseException):
            raise item
        return FakeCursor(item)

    def executemany(
        self, statement: object, params_seq: Sequence[object]
    ) -> FakeCursor:
        parameters = list(params_seq)
        self.executed_many.append((statement, parameters))
        item = self._next(FakeResult(rowcount=len(parameters)))
        if isinstance(item, BaseException):
            raise item
        return FakeCursor(item)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class Clock:
    def __init__(self, start: int = 0, step: int = 1_000_000) -> None:
        self.value = start
        self.step = step

    def __call__(self) -> int:
        current = self.value
        self.value += self.step
        return current


def writer(path: Path) -> TapeWriter:
    return postgres_tape_writer(
        path,
        program="postgres-shadow:orders",
        dsn=DSN,
        config={
            "application_name": "orders",
            "password": "hunter2",
            "connect_timeout": 5,
        },
        meta={"database": "orders"},
    )


def record_all_ops(path: Path, clock: Clock | None = None) -> tuple[Tape, FakeConnection]:
    inner = FakeConnection(
        [
            FakeResult(rowcount=1),
            FakeResult(rows=[{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]),
            FakeResult(rowcount=2),
            FakePgError("duplicate key value violates unique constraint", "23505"),
        ]
    )
    tape_writer = writer(path)
    shadow = ShadowPostgresClient(
        inner,
        tape_writer,
        dsn=DSN,
        config={
            "application_name": "orders",
            "password": "hunter2",
            "connect_timeout": 5,
        },
        clock=clock or Clock(),
    )
    shadow.execute("INSERT INTO orders (id, name) VALUES (%s, %s)", (1, "a"))
    shadow.query("SELECT id, name FROM orders ORDER BY id")
    shadow.executemany(
        "INSERT INTO orders (id, name) VALUES (%s, %s)", [(2, "b"), (3, "c")]
    )
    shadow.commit()
    shadow.rollback()
    with pytest.raises(FakePgError, match="duplicate key"):
        shadow.execute("INSERT INTO orders (id, name) VALUES (%s, %s)", (1, "a"))
    shadow.close()
    tape_writer.close()
    return Tape.load(path), inner


def test_shadow_postgres_records_every_interaction(tmp_path: Path) -> None:
    path = tmp_path / "shadow.jsonl"
    tape, inner = record_all_ops(path)

    assert tape.version == 2
    assert [event.op for event in tape.events] == [
        "connect",
        "execute",
        "execute",
        "executemany",
        "commit",
        "rollback",
        "execute_error",
        "close",
    ]
    assert tape.meta["adapter"] == "postgres"
    assert tape.meta["database"] == "orders"
    assert tape.nondeterminism == POSTGRES_NONDETERMINISM
    assert is_postgres_tape(tape)

    connect = tape.events[0].data
    assert connect["dsn"] == (
        "postgresql://alice:<redacted>@db.example:5432/orders"
        "?sslmode=require&password=<redacted>"
    )
    assert connect["config"]["password"] == "<redacted>"
    assert connect["config"]["application_name"] == "orders"

    insert = tape.events[1].data
    assert insert["statement"] == "INSERT INTO orders (id, name) VALUES (%s, %s)"
    assert insert["parameters"] == [1, "a"]
    assert insert["row_count"] == 1
    assert insert["result_digest"] is None

    query = tape.events[2].data
    rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    assert query["row_count"] == 2
    assert query["result_digest"] == result_digest(rows)
    assert "rows" not in query

    many = tape.events[3].data
    assert many["parameters"] == [[2, "b"], [3, "c"]]
    assert many["row_count"] == 2

    error = tape.events[6].data
    assert error["statement"].startswith("INSERT INTO orders")
    assert error["operation"] == "execute"
    assert error["error"] == {
        "type": "FakePgError",
        "code": "23505",
        "message": "duplicate key value violates unique constraint",
    }

    assert inner.commits == 1
    assert inner.rollbacks == 1
    assert inner.closed

    summary = verify_postgres_tape(tape)
    assert summary.events == 8
    assert summary.connects == 1
    assert summary.executes == 2
    assert summary.executemany == 1
    assert summary.commits == 1
    assert summary.rollbacks == 1
    assert summary.errors == 1
    assert summary.result_digests == 1
    assert len(summary.digest) == 64
    assert verify_postgres_tape_path(path).digest == summary.digest


def test_tape_verify_cli_accepts_a_postgres_tape(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "shadow.jsonl"
    record_all_ops(path)
    assert main(["tape-verify", str(path)]) == 0
    output = capsys.readouterr().out
    assert "8 event(s)" in output
    assert "2 execute(s)" in output
    assert "1 result digest(s)" in output
    assert "adapter: postgres" in output
    assert "digest:" in output


def test_password_never_appears_in_the_tape(tmp_path: Path) -> None:
    path = tmp_path / "shadow.jsonl"
    record_all_ops(path)
    text = path.read_text(encoding="utf-8")
    assert "s3cret" not in text
    assert "querysecret" not in text
    assert "hunter2" not in text
    assert text.count("<redacted>") >= 3
    tape = Tape.load(path)
    assert tape.config["password"] == "<redacted>"
    assert "s3cret" not in tape.config["dsn"]


def test_sanitize_dsn_handles_uris_keyword_dsns_and_config() -> None:
    uri = "postgresql://app:top%40secret@localhost:5432/db?password=other&sslmode=require"
    sanitized_uri = sanitize_dsn(uri)
    assert "top%40secret" not in sanitized_uri
    assert "other" not in sanitized_uri
    assert sanitized_uri == (
        "postgresql://app:<redacted>@localhost:5432/db"
        "?password=<redacted>&sslmode=require"
    )

    keyword = "host=localhost user=app password='s3cret value' dbname=db"
    sanitized_keyword = sanitize_dsn(keyword)
    assert "'s3cret value'" not in sanitized_keyword
    assert sanitized_keyword == "host=localhost user=app password=<redacted> dbname=db"

    config = sanitize_postgres_config(
        uri,
        {
            "password": "hunter2",
            "conninfo": keyword,
            "application_name": "orders",
            "connect_timeout": 5,
        },
    )
    assert config["dsn"] == sanitized_uri
    assert config["password"] == "<redacted>"
    assert config["conninfo"] == sanitized_keyword
    assert config["connect_timeout"] == 5


def test_parameters_are_encoded_as_json_and_rows_only_as_digests(tmp_path: Path) -> None:
    path = tmp_path / "types.jsonl"
    inner = FakeConnection([FakeResult(rows=[(1, "a")], rowcount=1)])
    tape_writer = writer(path)
    shadow = ShadowPostgresClient(inner, tape_writer, clock=Clock())
    rows = shadow.query(
        "SELECT id, name FROM orders WHERE id = %s",
        {"id": 1, "ratio": 0.5, "raw": b"blob"},
    )
    shadow.close()
    tape_writer.close()

    assert rows == [(1, "a")]
    event = Tape.load(path).events[1]
    assert event.data["parameters"] == {
        "id": 1,
        "ratio": {"__float__": "0.5"},
        "raw": {"__bytes__": "YmxvYg=="},
    }
    assert event.data["result_digest"] == result_digest([(1, "a")])
    assert event.data["result_digest"] == result_digest([[1, "a"]])


def test_executemany_works_through_a_cursor_only_connection(tmp_path: Path) -> None:
    class CursorExecutor:
        def __init__(self) -> None:
            self.calls: list[tuple[object, list[object]]] = []

        def executemany(
            self, statement: object, params_seq: Sequence[object]
        ) -> FakeCursor:
            parameters = list(params_seq)
            self.calls.append((statement, parameters))
            return FakeCursor(FakeResult(rowcount=len(parameters)))

    class CursorOnlyConnection:
        def __init__(self) -> None:
            self.executor = CursorExecutor()
            self.closed = False

        def execute(self, statement: object, params: object = None) -> FakeCursor:
            del statement, params
            return FakeCursor(FakeResult())

        def cursor(self) -> CursorExecutor:
            return self.executor

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

        def close(self) -> None:
            self.closed = True

    path = tmp_path / "cursor-only.jsonl"
    inner = CursorOnlyConnection()
    tape_writer = writer(path)
    shadow = ShadowPostgresClient(inner, tape_writer, clock=Clock())
    shadow.executemany("INSERT INTO orders (id) VALUES (%s)", [(1,), (2,)])
    shadow.close()
    tape_writer.close()

    assert inner.executor.calls == [
        ("INSERT INTO orders (id) VALUES (%s)", [(1,), (2,)])
    ]
    event = Tape.load(path).events[1]
    assert event.op == "executemany"
    assert event.data["row_count"] == 2
    assert event.data["parameters"] == [[1], [2]]


def test_verifier_rejects_execute_after_close(tmp_path: Path) -> None:
    path = tmp_path / "after-close.jsonl"
    tape_writer = writer(path)
    tape_writer.event(0, "connect", {"dsn": None, "config": {}})
    tape_writer.event(1, "close", {})
    tape_writer.event(
        2,
        "execute",
        {
            "statement": "SELECT 1",
            "parameters": None,
            "row_count": -1,
            "result_digest": None,
        },
    )
    tape_writer.event(3, "close", {})
    tape_writer.close()
    with pytest.raises(PostgresTapeError, match="after close"):
        verify_postgres_tape(Tape.load(path))


def test_verifier_rejects_unknown_ops_and_missing_inventory(tmp_path: Path) -> None:
    path = tmp_path / "unknown.jsonl"
    tape_writer = writer(path)
    tape_writer.event(0, "connect", {"dsn": None, "config": {}})
    tape_writer.event(1, "select", {})
    tape_writer.event(2, "close", {})
    tape_writer.close()
    with pytest.raises(PostgresTapeError, match="unknown shadow op"):
        verify_postgres_tape(Tape.load(path))

    inventory_path = tmp_path / "inventory.jsonl"
    with TapeWriter(
        inventory_path,
        program="postgres-shadow:test",
        stream=None,
        meta={"adapter": "postgres"},
        nondeterminism=[],
    ) as empty_writer:
        empty_writer.event(0, "connect", {"dsn": None, "config": {}})
        empty_writer.event(1, "close", {})
    with pytest.raises(PostgresTapeError, match="nondeterminism"):
        verify_postgres_tape(Tape.load(inventory_path))


def test_verifier_rejects_a_missing_close_event(tmp_path: Path) -> None:
    path = tmp_path / "open.jsonl"
    tape_writer = writer(path)
    tape_writer.event(0, "connect", {"dsn": None, "config": {}})
    tape_writer.close()
    with pytest.raises(PostgresTapeError, match="close"):
        verify_postgres_tape(Tape.load(path))


def test_tape_verify_cli_rejects_a_corrupted_tape(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "corrupted.jsonl"
    record_all_ops(path)
    lines = path.read_text(encoding="utf-8").splitlines()
    event = json.loads(lines[1])
    event["data"]["statement"] = "DROP TABLE orders"
    lines[1] = json.dumps(event)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    assert main(["tape-verify", str(path)]) == 2
    assert "hash mismatch" in capsys.readouterr().err


def test_content_digest_survives_wall_clock_perturbation(tmp_path: Path) -> None:
    first, _ = record_all_ops(tmp_path / "clock-a.jsonl", Clock(1_000, 7_000_000))
    second, _ = record_all_ops(tmp_path / "clock-b.jsonl", Clock(9_000_000_000, 13))

    assert [event.t_ns for event in first.events] != [
        event.t_ns for event in second.events
    ]
    assert first.hash != second.hash
    assert [event.op for event in first.events] == [event.op for event in second.events]
    assert [event.data for event in first.events] == [
        event.data for event in second.events
    ]
    assert verify_postgres_tape(first).digest == verify_postgres_tape(second).digest
