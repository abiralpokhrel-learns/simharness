"""Reference queue-consumer pipeline with planted durability bugs."""

from __future__ import annotations

from consumer_sink.model import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_ROWS,
    PARTITIONS,
    SinkRow,
    SourceRow,
    make_source_rows,
    transform_row,
)
from consumer_sink.scenario import VARIANTS, ConsumerSinkScenario

__all__ = [
    "DEFAULT_BATCH_SIZE",
    "DEFAULT_ROWS",
    "PARTITIONS",
    "VARIANTS",
    "ConsumerSinkScenario",
    "SinkRow",
    "SourceRow",
    "make_source_rows",
    "transform_row",
]
