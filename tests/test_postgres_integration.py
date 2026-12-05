"""Opt-in integration test against a real Postgres server.

Set ``SIMHARNESS_POSTGRES_DSN`` (for example
``postgresql://user:password@localhost:5432/postgres``) and install the
Postgres extra (``pip install -e ".[postgres]"``) to run it.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

from simharness.cli import main
from simharness.postgres import (
    ShadowPostgresClient,
    postgres_tape_writer,
    sanitize_dsn,
    verify_postgres_tape,
)
from simharness.tape import Tape

pytest.importorskip("psycopg")
DSN = os.environ.get("SIMHARNESS_POSTGRES_DSN")

pytestmark = pytest.mark.skipif(
    not DSN,
    reason="set SIMHARNESS_POSTGRES_DSN to run the Postgres integration test",
)


def test_postgres_shadow_records_a_real_connection(tmp_path: Path) -> None:
    import psycopg

    assert DSN is not None
    table = f"simharness_shadow_{uuid.uuid4().hex[:12]}"
    tape_path = tmp_path / "postgres-shadow.jsonl"
    writer = postgres_tape_writer(
        tape_path,
        program="postgres-shadow:integration",
        dsn=DSN,
        config={"application_name": "simharness-shadow"},
        meta={"database": "integration"},
    )
    inner = psycopg.connect(DSN)
    shadow = ShadowPostgresClient(inner, writer, dsn=DSN)
    try:
        shadow.execute(
            f"CREATE TEMP TABLE {table} (id integer PRIMARY KEY, name text NOT NULL)"
        )
        shadow.executemany(
            f"INSERT INTO {table} (id, name) VALUES (%s, %s)",
            [(1, "a"), (2, "b")],
        )
        rows = shadow.query(f"SELECT id, name FROM {table} ORDER BY id")
        assert rows == [(1, "a"), (2, "b")]
        shadow.commit()
        shadow.execute(f"INSERT INTO {table} (id, name) VALUES (%s, %s)", (3, "c"))
        shadow.rollback()
        with pytest.raises(psycopg.Error):
            shadow.execute(f"SELECT * FROM {table}_missing")
    finally:
        shadow.close()
        writer.close()

    tape = Tape.load(tape_path)
    summary = verify_postgres_tape(tape)
    assert summary.connects == 1
    assert summary.executes >= 4
    assert summary.executemany == 1
    assert summary.commits >= 1
    assert summary.rollbacks >= 1
    assert summary.errors >= 1
    assert summary.result_digests >= 1
    assert tape.events[-1].op == "close"
    assert tape.config["dsn"] == sanitize_dsn(DSN)
    assert tape.nondeterminism

    assert main(["tape-verify", str(tape_path)]) == 0
