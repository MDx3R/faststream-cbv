"""Dependency introspection and method wrapping for FastStream CBV classes."""

from __future__ import annotations

import inspect
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    get_args,
    get_origin,
    get_type_hints,
)

from fast_depends.dependencies import Dependant
from fast_depends.library import CustomField
from faststream import Depends

from faststream_cbv._exceptions import ConfigurationError, RegistrationError


if TYPE_CHECKING:
    from collections.abc import Callable


class DependencyBinder:
    """Introspects a CBV class and binds its unbound handler methods for DI.

    Patches ``cls.__init__`` and ``cls.__signature__`` once so ``Depends(cls)``
    resolves class-level FastStream dependencies per incoming message.

    Args:
        cls: Controller class to initialize for per-message DI.

    Raises:
        ConfigurationError: If `cls` defines a custom ``__init__``.
    """

    CBV_CLASS_KEY = "__faststream_cbv_initialized__"

    def __init__(self, cls: type[Any], /) -> None:
        self._cls = cls
        self._init_cls()

    def wrap(self, method: Callable[..., Any], /) -> Callable[..., Any]:
        """Update an unbound CBV method's signature so ``self`` uses ``Depends``.

        Args:
            method: Unbound handler method defined on the bound controller class.

        Returns:
            The method itself with an updated ``__signature__``.

        Raises:
            RegistrationError: If `method` accepts no ``self`` parameter.
        """
        old_sig = inspect.signature(method)
        old_params = list(old_sig.parameters.values())
        if not old_params:
            msg = (
                f"CBV handler {self._cls.__name__}.{method.__name__} must accept "
                "at least one parameter ('self')."
            )
            raise RegistrationError(msg)

        first = old_params[0].replace(default=Depends(self._cls), annotation=self._cls)
        rest = [
            p.replace(kind=inspect.Parameter.KEYWORD_ONLY)
            if p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
            else p
            for p in old_params[1:]
        ]
        method.__signature__ = old_sig.replace(parameters=[first, *rest])  # type: ignore[attr-defined]
        return method

    def _init_cls(self) -> None:
        cls = self._cls
        if self.CBV_CLASS_KEY in cls.__dict__:
            return

        if any(self.CBV_CLASS_KEY in base.__dict__ for base in cls.__mro__[1:]):
            msg = (
                f"CBV controller {cls.__name__} must not inherit from another "
                "@cbv controller."
            )
            raise ConfigurationError(msg)

        if cls.__init__ is not object.__init__:
            msg = (
                f"CBV controller {cls.__name__} must not define a custom __init__; "
                "declare dependencies as class attributes."
            )
            raise ConfigurationError(msg)

        di_params = self._collect_di_parameters()
        di_names = tuple(p.name for p in di_params)

        def new_init(self_obj: Any, **kwargs: Any) -> None:
            for name in di_names:
                setattr(self_obj, name, kwargs[name])

        cls.__init__ = new_init  # pyright: ignore[reportAttributeAccessIssue]
        cls.__signature__ = inspect.Signature(parameters=di_params)
        setattr(cls, self.CBV_CLASS_KEY, True)

    def _collect_di_parameters(self) -> list[inspect.Parameter]:
        parameters: list[inspect.Parameter] = []
        seen: set[str] = set()

        for name, hint in get_type_hints(self._cls, include_extras=True).items():
            seen.add(name)
            if hint is ClassVar or get_origin(hint) is ClassVar:
                continue

            default = getattr(self._cls, name, inspect.Parameter.empty)
            if get_origin(hint) is Annotated and any(
                isinstance(m, (Dependant, CustomField)) for m in get_args(hint)[1:]
            ):
                parameters.append(
                    inspect.Parameter(
                        name, inspect.Parameter.KEYWORD_ONLY, annotation=hint
                    )
                )
            elif isinstance(default, (Dependant, CustomField)):
                parameters.append(
                    inspect.Parameter(
                        name,
                        inspect.Parameter.KEYWORD_ONLY,
                        default=default,
                        annotation=hint,
                    )
                )

        for base in self._cls.__mro__:
            for name, value in vars(base).items():
                if name in seen:
                    continue

                seen.add(name)
                if isinstance(value, (Dependant, CustomField)):
                    parameters.append(
                        inspect.Parameter(
                            name, inspect.Parameter.KEYWORD_ONLY, default=value
                        )
                    )

        return parameters
