"""Opt-in integration test against a real Kafka broker.

Set ``SIMHARNESS_KAFKA_BROKERS`` (for example ``localhost:9092``) and install
the Kafka extra (``pip install -e ".[kafka]"``) to run it.
"""

from __future__ import annotations

import contextlib
import importlib
import os
import uuid
from pathlib import Path

import pytest

from simharness.cli import main
from simharness.kafka import verify_shadow_tape
from simharness.tape import Tape

pytest.importorskip("confluent_kafka")
BROKERS = os.environ.get("SIMHARNESS_KAFKA_BROKERS")

pytestmark = pytest.mark.skipif(
    not BROKERS, reason="set SIMHARNESS_KAFKA_BROKERS to run the Kafka integration test"
)


def test_kafka_shadow_records_a_real_consumer(tmp_path: Path) -> None:
    producer_module = importlib.import_module("confluent_kafka")
    admin_module = importlib.import_module("confluent_kafka.admin")
    producer_type = producer_module.Producer
    admin_client_type = admin_module.AdminClient
    topic_type = admin_module.NewTopic

    assert BROKERS is not None
    topic = f"simharness-{uuid.uuid4().hex[:12]}"
    group = f"simharness-shadow-{uuid.uuid4().hex[:8]}"
    admin = admin_client_type({"bootstrap.servers": BROKERS})
    admin.create_topics(
        [topic_type(topic, num_partitions=2, replication_factor=1)]
    )[topic].result(20)
    try:
        producer = producer_type({"bootstrap.servers": BROKERS})
        for index in range(6):
            producer.produce(
                topic,
                value=f"value-{index}".encode(),
                key=f"key-{index % 2}".encode(),
            )
        assert producer.flush(20) == 0

        tape_path = tmp_path / "kafka-shadow.jsonl"
        code = main(
            [
                "kafka-record",
                "--brokers",
                BROKERS,
                "--topic",
                topic,
                "--group",
                group,
                "--out",
                str(tape_path),
                "--max-polls",
                "60",
                "--timeout-ms",
                "250",
                "--commit-every",
                "5",
                "--from-beginning",
            ]
        )
        assert code == 0

        tape = Tape.load(tape_path)
        summary = verify_shadow_tape(tape)
        assert summary.records >= 6
        assert summary.commits >= 1
        assert summary.partitions == (topic,)
        assert any(event.op == "assign" for event in tape.events)
        assert tape.events[-1].op == "close"
        assert tape.config["bootstrap.servers"] == BROKERS
        assert tape.nondeterminism

        assert main(["tape-verify", str(tape_path)]) == 0
    finally:
        with contextlib.suppress(Exception):
            admin.delete_topics([topic])[topic].result(10)
