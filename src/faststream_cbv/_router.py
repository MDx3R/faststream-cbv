"""Broker-agnostic presentation router for FastStream CBV controllers."""

from __future__ import annotations

import inspect
from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, TypeVar, overload

from faststream_cbv._exceptions import ConfigurationError
from faststream_cbv._filters import Always, MatchedBy
from faststream_cbv._inlet import Inlet, InletBinding
from faststream_cbv._outlet import Outlet, OutletBinding


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Sequence

    from fast_depends.dependencies import Dependant
    from faststream._internal.endpoint.publisher.usecase import PublisherUsecase
    from faststream._internal.endpoint.subscriber.usecase import SubscriberUsecase
    from faststream._internal.types import CustomCallable
    from faststream.message import StreamMessage

    from faststream_cbv._filters import Filter, MessageFilter


F = TypeVar("F", bound="Callable[..., Any]")


@dataclass(frozen=True, slots=True)
class SubscriberRoute:
    """Deferred ``@router.subscriber(...)`` declaration."""

    flt: MessageFilter[Any] | Filter[Any]
    inlet: Inlet | None
    parser: CustomCallable | None
    decoder: CustomCallable | None
    dependencies: Sequence[Dependant]


@dataclass(slots=True)
class HandlerRoutes:
    """Subscriber and publisher declarations attached to a single handler."""

    subscribers: list[SubscriberRoute] = field(default_factory=list)
    publishers: list[Outlet | None] = field(default_factory=list)


class CBVRouter:
    """Broker-agnostic presentation router for FastStream CBV controllers."""

    def __init__(self) -> None:
        self._routes: defaultdict[Callable[..., Any], HandlerRoutes] = defaultdict(
            HandlerRoutes
        )

    @overload
    def subscriber(self, func: F, /) -> F: ...

    @overload
    def subscriber(
        self,
        inlet: Inlet | None = None,
        /,
        *,
        filter: MessageFilter[Any] | Filter[Any] | None = None,
        parser: CustomCallable | None = None,
        decoder: CustomCallable | None = None,
        dependencies: Sequence[Dependant] = (),
    ) -> Callable[[F], F]: ...

    def subscriber(
        self,
        target: Inlet | Callable[..., Any] | None = None,
        /,
        *,
        filter: MessageFilter[Any] | Filter[Any] | None = None,  # noqa: A002
        parser: CustomCallable | None = None,
        decoder: CustomCallable | None = None,
        dependencies: Sequence[Dependant] = (),
    ) -> Any:
        """Declare a subscriber handler on this router."""
        is_bare = target is not None and not isinstance(target, Inlet)
        inlet = target if isinstance(target, Inlet) else None
        flt: MessageFilter[Any] | Filter[Any] = (
            filter if filter is not None else Always()
        )

        def decorator(func: Any) -> Any:
            self._routes[func].subscribers.append(
                SubscriberRoute(
                    flt=flt,
                    inlet=inlet,
                    parser=parser,
                    decoder=decoder,
                    dependencies=tuple(dependencies),
                )
            )
            return func

        if is_bare:
            return decorator(target)

        return decorator

    @overload
    def publisher(self, func: F, /) -> F: ...

    @overload
    def publisher(
        self,
        outlet: Outlet | None = None,
        /,
    ) -> Callable[[F], F]: ...

    def publisher(
        self,
        target: Outlet | Callable[..., Any] | None = None,
        /,
    ) -> Any:
        """Attach a publisher declaration to the decorated handler."""
        is_bare = target is not None and not isinstance(target, Outlet)
        outlet = target if isinstance(target, Outlet) else None

        def decorator(func: Any) -> Any:
            self._routes[func].publishers.append(outlet)
            return func

        if is_bare:
            return decorator(target)

        return decorator

    @property
    def handlers(self) -> Collection[Callable[..., Any]]:
        """Registered handler functions declared on this router."""
        return self._routes.keys()

    def wire(
        self,
        target: SubscriberUsecase[Any] | InletBinding,
        /,
        *publishers: PublisherUsecase | OutletBinding,
        prefix: str = "",
    ) -> None:
        """Attach matching routes to a FastStream subscriber in declaration order."""
        subscriber, allowed_inlets = self._build_inlet_map(target)
        outlet_map = self._build_outlet_map(publishers)

        for func, entry in self._routes.items():
            matching_routes = [
                route for route in entry.subscribers if route.inlet in allowed_inlets
            ]
            if not matching_routes:
                continue

            route_publishers: list[PublisherUsecase] = []
            for outlet in entry.publishers:
                bound = outlet_map[outlet]
                if not bound:
                    pub_target = "default publisher" if outlet is None else repr(outlet)
                    msg = (
                        f"Handler {func.__name__!r} requires {pub_target}, "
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
                    filter=self._make_filter(flt),
                    parser=route.parser,
                    decoder=route.decoder,
                    dependencies=route.dependencies,
                )(call)

    def _build_inlet_map(
        self, target: SubscriberUsecase[Any] | InletBinding
    ) -> tuple[SubscriberUsecase[Any], set[Inlet | None]]:
        if not isinstance(target, InletBinding):
            return target, {None}

        allowed: set[Inlet | None] = (
            {target.inlet, None} if target.inlet.default else {target.inlet}
        )
        return target.subscriber, allowed

    def _build_outlet_map(
        self, publishers: Sequence[PublisherUsecase | OutletBinding]
    ) -> defaultdict[Outlet | None, list[PublisherUsecase]]:
        outlet_map: defaultdict[Outlet | None, list[PublisherUsecase]] = defaultdict(
            list
        )
        for item in publishers:
            if not isinstance(item, OutletBinding):
                outlet_map[None].append(item)
                continue

            outlet_map[item.outlet].append(item.publisher)
            if item.outlet.default:
                outlet_map[None].append(item.publisher)

        return outlet_map

    def _make_filter(
        self, flt: MessageFilter[Any]
    ) -> Callable[[StreamMessage[Any]], Awaitable[bool]]:
        async def matches(message: StreamMessage[Any]) -> bool:
            result = flt(message)
            if inspect.isawaitable(result):
                return bool(await result)

            return bool(result)

        return matches
