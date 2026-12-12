"""Broker-agnostic presentation router for deferred FastStream CBV wiring."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, TypeVar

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


F = TypeVar("F", bound="Callable[..., Any]")
CBV_HANDLER_KEY = "__faststream_cbv_handler__"


@dataclass(slots=True)
class SubscriberRoute:
    """Deferred ``@router.subscriber(...)`` declaration."""

    inlet: Inlet
    flt: MessageFilter[Any] | Filter[Any]
    parser: CustomCallable | None
    decoder: CustomCallable | None
    dependencies: Sequence[Dependant]


@dataclass(slots=True)
class HandlerRoutes:
    """Subscriber and publisher declarations attached to a single handler."""

    subscribers: list[SubscriberRoute] = field(default_factory=list)
    publishers: list[Outlet] = field(default_factory=list)


class CBVRouter:
    """Broker-agnostic presentation router for deferred FastStream wiring."""

    def __init__(self) -> None:
        self._routes: defaultdict[Callable[..., Any], HandlerRoutes] = defaultdict(
            HandlerRoutes
        )

    def subscriber(
        self,
        inlet: Inlet,
        /,
        *,
        filter: MessageFilter[Any] | Filter[Any] | None = None,  # noqa: A002
        parser: CustomCallable | None = None,
        decoder: CustomCallable | None = None,
        dependencies: Sequence[Dependant] = (),
    ) -> Callable[[F], F]:
        """Declare a subscriber handler bound to `inlet`."""
        flt: MessageFilter[Any] | Filter[Any] = (
            filter if filter is not None else Always()
        )

        def decorator(func: F) -> F:
            setattr(func, CBV_HANDLER_KEY, True)
            self._routes[func].subscribers.append(
                SubscriberRoute(
                    inlet=inlet,
                    flt=flt,
                    parser=parser,
                    decoder=decoder,
                    dependencies=tuple(dependencies),
                )
            )
            return func

        return decorator

    def publisher(self, outlet: Outlet, /) -> Callable[[F], F]:
        """Attach a publisher declaration bound to `outlet`."""

        def decorator(func: F) -> F:
            self._routes[func].publishers.append(outlet)
            return func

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

        for func, entry in self._routes.items():
            matching_routes = [
                route for route in entry.subscribers if route.inlet is target_inlet
            ]
            if not matching_routes:
                continue

            route_publishers: list[PublisherUsecase] = []
            for outlet in entry.publishers:
                bound = outlet_map[outlet]
                if not bound:
                    msg = (
                        f"Handler {func.__name__!r} requires {outlet!r}, "
                        "which was not bound in wire()."
                    )
                    raise ConfigurationError(msg)

                route_publishers.extend(bound)

            for route in matching_routes:
                flt = MatchedBy.wrap(route.flt).with_prefix(prefix)
                call: Callable[..., Any] = func
                for pub in route_publishers:
                    call = pub(call)

                subscriber(
                    filter=flt,
                    parser=route.parser,
                    decoder=route.decoder,
                    dependencies=route.dependencies,
                )(call)
