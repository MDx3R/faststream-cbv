"""Class-based view decorator and binder for FastStream controllers."""

from __future__ import annotations

from typing import TypeVar

from faststream._internal.endpoint.call_wrapper import HandlerCallWrapper

from faststream_cbv._di import DependencyBinder


T = TypeVar("T")


class CBVBinder:
    """Binds a controller class's FastStream handler methods for per-message DI."""

    def bind(self, cls: type[T], /) -> type[T]:
        """Bind decorated FastStream handlers on `cls` and return `cls` unchanged."""
        binder = DependencyBinder(cls)
        for base in cls.__mro__:
            for val in vars(base).values():
                if isinstance(val, HandlerCallWrapper) and val._subscribers:  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
                    binder.wrap(val._original_call)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]

        return cls


def cbv(cls: type[T], /) -> type[T]:
    """Turn a class into a FastStream Class-Based View."""
    return CBVBinder().bind(cls)
