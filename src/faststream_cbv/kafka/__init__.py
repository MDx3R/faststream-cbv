"""Kafka (aiokafka) message filters for ``faststream-cbv``."""

from __future__ import annotations

from importlib.util import find_spec


try:
    from faststream_cbv.kafka._filters import (
        MessageKey,
        Topic,
        TopicRegex,
    )
except ImportError as exc:  # pragma: no cover
    if find_spec("aiokafka") is not None:
        raise

    msg = (
        "Install 'faststream-cbv[kafka]' (or 'faststream[kafka]') "
        "to use faststream_cbv.kafka."
    )
    raise ImportError(msg) from exc


__all__ = [
    "MessageKey",
    "Topic",
    "TopicRegex",
]
