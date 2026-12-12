"""RabbitMQ (AMQP) message filters for ``faststream-cbv``."""

from __future__ import annotations

from importlib.util import find_spec


try:
    from faststream_cbv.rabbit._filters import (
        RoutingKey,
        RoutingKeyPattern,
        RoutingKeyRegex,
    )
except ImportError as exc:  # pragma: no cover
    if find_spec("aio_pika") is not None:
        raise

    msg = (
        "Install 'faststream-cbv[rabbit]' (or 'faststream[rabbit]') "
        "to use faststream_cbv.rabbit."
    )
    raise ImportError(msg) from exc


__all__ = [
    "RoutingKey",
    "RoutingKeyPattern",
    "RoutingKeyRegex",
]
