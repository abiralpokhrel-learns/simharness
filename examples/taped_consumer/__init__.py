"""Portable consumer used by the record/replay examples."""

from __future__ import annotations

from .live import LiveConsumerIO, record_demo
from .program import (
    JOURNAL_PATH,
    PROGRAM_REF,
    PROJECTOR_REF,
    TapedConsumer,
    TapedConsumerProjector,
    commit_offsets,
    decode_batch,
    encode_batch,
)

__all__ = [
    "JOURNAL_PATH",
    "PROGRAM_REF",
    "PROJECTOR_REF",
    "LiveConsumerIO",
    "TapedConsumer",
    "TapedConsumerProjector",
    "commit_offsets",
    "decode_batch",
    "encode_batch",
    "record_demo",
]
