"""Typed subscriber inlets for multi-queue and multi-broker wiring."""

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
        default: When ``True``, handlers declared without an explicit ``inlet=``
            are also wired when this inlet is bound.

    Examples:
        >>> from faststream_cbv import Inlet
        >>> dlq = Inlet("dlq")
        >>> dlq
        Inlet('dlq')
        >>> dlq.name
        'dlq'
        >>> dlq.default
        False
        >>> main = Inlet("main", default=True)
        >>> main
        Inlet('main', default=True)
    """

    def __init__(self, name: str = "", /, *, default: bool = False) -> None:
        self._name = name
        self._default = default

    @property
    def name(self) -> str:
        """Optional diagnostic name of this inlet."""
        return self._name

    @property
    def default(self) -> bool:
        """Whether this inlet also receives routes declared without ``inlet=``."""
        return self._default

    def bind(self, subscriber: SubscriberUsecase[Any], /) -> InletBinding:
        """Bind this inlet to a concrete FastStream ``SubscriberUsecase``.

        Args:
            subscriber: Concrete FastStream ``SubscriberUsecase`` from any broker.

        Returns:
            An immutable :class:`InletBinding` for :meth:`~faststream_cbv.CBVRouter.wire`.
        """
        return InletBinding(inlet=self, subscriber=subscriber)

    def __repr__(self) -> str:
        parts: list[str] = []
        if self._name:
            parts.append(repr(self._name))

        if self._default:
            parts.append("default=True")

        return f"Inlet({', '.join(parts)})"
