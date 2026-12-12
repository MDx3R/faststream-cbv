"""Typed subscriber inlets for deferred multi-broker wiring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber.usecase import SubscriberUsecase


@dataclass(frozen=True, slots=True)
class InletBinding:
    """Binding of an :class:`Inlet` to a concrete FastStream ``SubscriberUsecase``."""

    inlet: Inlet
    subscriber: SubscriberUsecase[Any]


class Inlet:
    """Typed logical subscriber channel declared in the presentation layer.

    Use :meth:`bind` at the composition root to attach a concrete FastStream
    ``SubscriberUsecase`` from any broker (RabbitMQ, Kafka, Redis, NATS, etc.).

    Args:
        name: Optional human-readable name for diagnostics and ``repr``.

    Examples:
        >>> from faststream_cbv import Inlet
        >>> events = Inlet("events")
        >>> events
        Inlet('events')
        >>> events.name
        'events'
        >>> Inlet()
        Inlet()
    """

    def __init__(self, name: str = "", /) -> None:
        self._name = name

    @property
    def name(self) -> str:
        """Optional diagnostic name of this inlet."""
        return self._name

    def bind(self, subscriber: SubscriberUsecase[Any], /) -> InletBinding:
        """Bind this inlet to a concrete FastStream ``SubscriberUsecase``."""
        return InletBinding(inlet=self, subscriber=subscriber)

    def __repr__(self) -> str:
        if self._name:
            return f"Inlet({self._name!r})"

        return "Inlet()"
