"""Class-based view decorator and binder for FastStream routers."""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING, Any, TypeVar

from faststream._internal.endpoint.call_wrapper import HandlerCallWrapper

from faststream_cbv._di import DependencyBinder
from faststream_cbv._router import CBVRouter


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from faststream._internal.broker.registrator import Registrator


T = TypeVar("T")


class CBVBinder:
    """Binds a controller class to a :class:`CBVRouter` or FastStream ``Registrator``."""

    def __init__(self, router: CBVRouter | Registrator[Any, Any], /) -> None:
        self._router = router

    def bind(self, cls: type[T], /) -> type[T]:
        """Bind `cls` to the configured router and return `cls` unchanged."""
        binder = DependencyBinder(cls)
        cls_funcs = self._collect_class_funcs(cls)
        for func in self._router_funcs():
            if func in cls_funcs:
                binder.wrap(func)

        return cls

    def _router_funcs(self) -> Iterable[Callable[..., Any]]:
        if isinstance(self._router, CBVRouter):
            return self._router.handlers

        return {
            item.handler._original_call  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
            for sub in self._router.subscribers
            for item in sub.calls
        }

    def _collect_class_funcs(self, cls: type[Any]) -> set[Callable[..., Any]]:
        funcs: set[Callable[..., Any]] = set()
        for base in cls.__mro__:
            for val in vars(base).values():
                if isinstance(val, HandlerCallWrapper):
                    funcs.add(val._original_call)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
                elif inspect.isfunction(val):
                    funcs.add(val)

        return funcs


def cbv(
    router: CBVRouter | Registrator[Any, Any],
    /,
) -> Callable[[type[T]], type[T]]:
    """Turn a class into a FastStream Class-Based View bound to `router`."""
    return CBVBinder(router).bind
