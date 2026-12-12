"""Confluent Kafka message filters for ``faststream-cbv``."""

from __future__ import annotations

from importlib.util import find_spec


try:
    from faststream_cbv.confluent._filters import (
        MessageKey,
        Topic,
        TopicRegex,
    )
except ImportError as exc:  # pragma: no cover
    if find_spec("confluent_kafka") is not None:
        raise

    msg = (
        "Install 'faststream-cbv[confluent]' (or 'faststream[confluent]') "
        "to use faststream_cbv.confluent."
    )
    raise ImportError(msg) from exc


__all__ = [
    "MessageKey",
    "Topic",
    "TopicRegex",
]
