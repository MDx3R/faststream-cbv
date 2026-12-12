"""MQTT message filters for ``faststream-cbv``."""

from __future__ import annotations

from importlib.util import find_spec


try:
    from faststream_cbv.mqtt._filters import (
        Topic,
        TopicPattern,
        TopicRegex,
    )
except ImportError as exc:  # pragma: no cover
    if find_spec("zmqtt") is not None:
        raise

    msg = (
        "Install 'faststream-cbv[mqtt]' (or 'faststream[mqtt]') "
        "to use faststream_cbv.mqtt."
    )
    raise ImportError(msg) from exc


__all__ = [
    "Topic",
    "TopicPattern",
    "TopicRegex",
]
