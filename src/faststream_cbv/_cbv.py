"""Class-based view decorator and binder for FastStream controllers."""

from __future__ import annotations

import inspect
from typing import TypeVar

from faststream._internal.endpoint.call_wrapper import HandlerCallWrapper

from faststream_cbv._di import DependencyBinder
from faststream_cbv._router import CBV_HANDLER_KEY


T = TypeVar("T")


class CBVBinder:
    """Binds a controller class's FastStream and ``CBVRouter`` handlers for DI."""

    def bind(self, cls: type[T], /) -> type[T]:
        """Bind decorated handlers on `cls` and return `cls` unchanged."""
        binder = DependencyBinder(cls)
        for base in cls.__mro__:
            for val in vars(base).values():
                if inspect.isfunction(val):
                    if getattr(val, CBV_HANDLER_KEY, False):
                        binder.wrap(val)
                elif isinstance(val, HandlerCallWrapper) and val._subscribers:  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
                    binder.wrap(val._original_call)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]

        return cls


def cbv(cls: type[T], /) -> type[T]:
    """Turn a class into a FastStream Class-Based View."""
    return CBVBinder().bind(cls)
