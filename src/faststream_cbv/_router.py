"""Broker-agnostic presentation router for deferred FastStream CBV wiring."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar, cast

from faststream_cbv._exceptions import ConfigurationError
from faststream_cbv._filters import Always, MatchedBy


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from fast_depends.dependencies import Dependant
    from faststream._internal.endpoint.publisher.usecase import PublisherUsecase
    from faststream._internal.types import CustomCallable

    from faststream_cbv._filters import Filter, MessageFilter
    from faststream_cbv._inlet import Inlet, InletBinding
    from faststream_cbv._outlet import Outlet, OutletBinding


P = ParamSpec("P")
R = TypeVar("R")
WrapP = ParamSpec("WrapP")
WrapR = TypeVar("WrapR")


@dataclass(slots=True)
class SubscriberRoute:
    """Deferred ``@router.subscriber(...)`` declaration."""

    inlet: Inlet
    flt: MessageFilter[Any] | Filter[Any]
    parser: CustomCallable | None
    decoder: CustomCallable | None
    dependencies: Sequence[Dependant]


class CBVHandler(Generic[P, R]):
    """Wrapper storing deferred ``CBVRouter`` subscriber and publisher declarations."""

    __slots__ = ("call", "publishers", "subscribers")

    def __init__(self, call: Callable[P, R], /) -> None:
        self.call = call
        self.subscribers: list[SubscriberRoute] = []
        self.publishers: list[Outlet] = []

    @classmethod
    def wrap(
        cls: type[CBVHandler[Any, Any]],
        func: Callable[WrapP, WrapR],
        /,
    ) -> CBVHandler[WrapP, WrapR]:
        """Return `func` unchanged if already a :class:`CBVHandler`, else wrap it."""
        if isinstance(func, CBVHandler):
            return cast("CBVHandler[WrapP, WrapR]", func)

        return CBVHandler(func)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return self.call(*args, **kwargs)


class CBVRouter:
    """Broker-agnostic presentation router for deferred FastStream wiring."""

    def __init__(self) -> None:
        self._handlers: dict[Callable[..., Any], CBVHandler[Any, Any]] = {}

    def subscriber(
        self,
        inlet: Inlet,
        /,
        *,
        filter: MessageFilter[Any] | Filter[Any] | None = None,  # noqa: A002
        parser: CustomCallable | None = None,
        decoder: CustomCallable | None = None,
        dependencies: Sequence[Dependant] = (),
    ) -> Callable[[Callable[P, R]], CBVHandler[P, R]]:
        """Declare a subscriber handler bound to `inlet`."""
        flt: MessageFilter[Any] | Filter[Any] = (
            filter if filter is not None else Always()
        )

        def decorator(func: Callable[P, R]) -> CBVHandler[P, R]:
            handler = self._ensure_handler(func)
            handler.subscribers.append(
                SubscriberRoute(
                    inlet=inlet,
                    flt=flt,
                    parser=parser,
                    decoder=decoder,
                    dependencies=tuple(dependencies),
                )
            )
            return handler

        return decorator

    def publisher(
        self,
        outlet: Outlet,
        /,
    ) -> Callable[[Callable[P, R]], CBVHandler[P, R]]:
        """Attach a publisher declaration bound to `outlet`."""

        def decorator(func: Callable[P, R]) -> CBVHandler[P, R]:
            handler = self._ensure_handler(func)
            handler.publishers.append(outlet)
            return handler

        return decorator

    def wire(
        self,
        inlet_binding: InletBinding,
        /,
        *outlets: OutletBinding,
        prefix: str = "",
    ) -> None:
        """Attach routes matching `inlet_binding` to its FastStream subscriber."""
        outlet_map: defaultdict[Outlet, list[PublisherUsecase]] = defaultdict(list)
        for binding in outlets:
            outlet_map[binding.outlet].append(binding.publisher)

        subscriber = inlet_binding.subscriber
        target_inlet = inlet_binding.inlet

        for handler in self._handlers.values():
            matching_routes = [
                route for route in handler.subscribers if route.inlet is target_inlet
            ]
            if not matching_routes:
                continue

            route_publishers: list[PublisherUsecase] = []
            for outlet in handler.publishers:
                bound = outlet_map[outlet]
                if not bound:
                    msg = (
                        f"Handler {handler.call.__name__!r} requires {outlet!r}, "
                        "which was not bound in wire()."
                    )
                    raise ConfigurationError(msg)

                route_publishers.extend(bound)

            for route in matching_routes:
                flt = MatchedBy.wrap(route.flt).with_prefix(prefix)
                call: Callable[..., Any] = handler.call
                for pub in route_publishers:
                    call = pub(call)

                subscriber(
                    filter=flt,
                    parser=route.parser,
                    decoder=route.decoder,
                    dependencies=route.dependencies,
                )(call)

    def _ensure_handler(self, func: Callable[P, R]) -> CBVHandler[P, R]:
        handler = CBVHandler.wrap(func)
        self._handlers.setdefault(handler.call, handler)
        return handler
