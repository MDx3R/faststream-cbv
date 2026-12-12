"""Typed publisher outlets for heterogeneous multi-broker wiring."""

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
        default: When ``True``, handlers decorated with bare
            ``@router.publisher`` / ``@router.publisher()`` also publish to
            this outlet.

    Examples:
        >>> from faststream_cbv import Outlet
        >>> acks = Outlet("acks", default=True)
        >>> acks
        Outlet('acks', default=True)
        >>> acks.name
        'acks'
        >>> acks.default
        True
    """

    def __init__(self, name: str = "", /, *, default: bool = False) -> None:
        self._name = name
        self._default = default

    @property
    def name(self) -> str:
        """Optional diagnostic name of this outlet."""
        return self._name

    @property
    def default(self) -> bool:
        """Whether this outlet receives bare ``@router.publisher`` emissions."""
        return self._default

    def bind(self, publisher: PublisherUsecase, /) -> OutletBinding:
        """Bind this outlet to a concrete FastStream ``PublisherUsecase``.

        Args:
            publisher: Concrete FastStream ``PublisherUsecase`` from any broker.

        Returns:
            An immutable :class:`OutletBinding` for :meth:`~faststream_cbv.CBVRouter.wire`.
        """
        return OutletBinding(outlet=self, publisher=publisher)

    def __repr__(self) -> str:
        parts: list[str] = []
        if self._name:
            parts.append(repr(self._name))

        if self._default:
            parts.append("default=True")

        return f"Outlet({', '.join(parts)})"
