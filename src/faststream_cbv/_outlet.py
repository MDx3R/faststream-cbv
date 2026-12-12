"""Typed publisher outlets for deferred multi-broker wiring."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from faststream._internal.endpoint.publisher.usecase import PublisherUsecase


@dataclass(frozen=True, slots=True)
class OutletBinding:
    """Binding of an :class:`Outlet` to a concrete FastStream ``PublisherUsecase``."""

    outlet: Outlet
    publisher: PublisherUsecase


class Outlet:
    """Typed logical publisher channel declared in the presentation layer.

    Use :meth:`bind` at the composition root to attach a concrete FastStream
    ``PublisherUsecase`` from any broker (RabbitMQ, Kafka, Redis, NATS, etc.).

    Args:
        name: Optional human-readable name for diagnostics and ``repr``.

    Examples:
        >>> from faststream_cbv import Outlet
        >>> acks = Outlet("acks")
        >>> acks
        Outlet('acks')
        >>> acks.name
        'acks'
        >>> Outlet()
        Outlet()
    """

    def __init__(self, name: str = "", /) -> None:
        self._name = name

    @property
    def name(self) -> str:
        """Optional diagnostic name of this outlet."""
        return self._name

    def bind(self, publisher: PublisherUsecase, /) -> OutletBinding:
        """Bind this outlet to a concrete FastStream ``PublisherUsecase``."""
        return OutletBinding(outlet=self, publisher=publisher)

    def __repr__(self) -> str:
        if self._name:
            return f"Outlet({self._name!r})"

        return "Outlet()"
