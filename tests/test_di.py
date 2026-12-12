"""Unit tests for faststream_cbv._di.DependencyBinder."""

from __future__ import annotations

import inspect
from typing import Annotated, ClassVar

import pytest
from fast_depends import inject
from faststream import Context, Depends, Logger
from faststream.context import ContextRepo

from faststream_cbv._di import DependencyBinder
from faststream_cbv._exceptions import ConfigurationError, RegistrationError


def _get_prefix() -> str:
    return "dep"


# ---------------------------------------------------------------------------
# Field Introspection
# ---------------------------------------------------------------------------


class TestDependencyIntrospection:
    def test_collects_di_fields_and_ignores_classvar_and_plain_fields(self) -> None:
        # Arrange
        class Controller:
            shared: ClassVar[str] = "class-level"
            plain: str = "plain-default"
            prefix: str = Depends(_get_prefix)
            logger: Logger = Context()
            handler: Annotated[str, Context("my_handler")]

        # Act
        DependencyBinder(Controller)
        sig = inspect.signature(Controller)

        # Assert
        assert list(sig.parameters) == ["prefix", "logger", "handler"]
        assert all(
            p.kind is inspect.Parameter.KEYWORD_ONLY for p in sig.parameters.values()
        )
        assert sig.parameters["logger"].default is inspect.Parameter.empty

    def test_collects_unannotated_di_fields(self) -> None:
        # Arrange
        class Controller:
            unannotated_dep = Depends(_get_prefix)
            unannotated_ctx = Context("my_ctx")

            def handle(self, value: int) -> str:
                return f"{self.unannotated_dep}:{self.unannotated_ctx}:{value}"

        # Act
        binder = DependencyBinder(Controller)
        sig = inspect.signature(Controller)
        wrapped = binder.wrap(Controller.handle)
        result = inject(wrapped)(5, context__=ContextRepo({"my_ctx": "ctx"}))

        # Assert
        assert list(sig.parameters) == ["unannotated_dep", "unannotated_ctx"]
        assert result == "dep:ctx:5"


# ---------------------------------------------------------------------------
# Custom __init__
# ---------------------------------------------------------------------------


class TestCustomInit:
    def test_custom_init_raises_configuration_error(self) -> None:
        # Arrange
        class Controller:
            prefix: str = Depends(_get_prefix)

            def __init__(self, tag: str = "custom") -> None:
                self.tag = tag

        # Act & Assert
        with pytest.raises(ConfigurationError, match="custom __init__"):
            DependencyBinder(Controller)

    def test_inheriting_from_another_cbv_controller_raises(self) -> None:
        # Arrange
        class BaseController:
            prefix: str = Depends(_get_prefix)

        class ChildController(BaseController):
            logger: Logger = Context()

        DependencyBinder(BaseController)

        # Act & Assert
        with pytest.raises(ConfigurationError, match="must not inherit"):
            DependencyBinder(ChildController)

    def test_inheriting_from_plain_mixin_and_rebinding_same_class(self) -> None:
        # Arrange
        class BaseMixin:
            logger: Logger = Context()

        class Controller(BaseMixin):
            prefix: str = Depends(_get_prefix)

        # Act
        DependencyBinder(Controller)
        DependencyBinder(Controller)
        sig = inspect.signature(Controller)

        # Assert
        assert list(sig.parameters) == ["logger", "prefix"]


# ---------------------------------------------------------------------------
# Method Wrapping
# ---------------------------------------------------------------------------


class TestMethodWrapping:
    async def test_wraps_async_and_sync_methods_with_fast_depends(self) -> None:
        # Arrange
        class Controller:
            prefix: str = Depends(_get_prefix)

            async def handle_async(self, value: int) -> str:
                """Async docstring."""
                return f"{self.prefix}:async:{value}"

            def handle_sync(self, value: int) -> str:
                """Sync docstring."""
                return f"{self.prefix}:sync:{value}"

        binder = DependencyBinder(Controller)
        wrapped_async = binder.wrap(Controller.handle_async)
        wrapped_sync = binder.wrap(Controller.handle_sync)

        # Act
        async_result = await inject(wrapped_async)(42)
        sync_result = inject(wrapped_sync)(7)

        # Assert
        assert async_result == "dep:async:42"
        assert sync_result == "dep:sync:7"
        assert wrapped_async is Controller.handle_async
        assert wrapped_async.__name__ == "handle_async"
        assert wrapped_async.__qualname__.endswith("Controller.handle_async")
        assert wrapped_async.__doc__ == "Async docstring."
        assert wrapped_sync is Controller.handle_sync
        assert wrapped_sync.__name__ == "handle_sync"
        assert wrapped_sync.__doc__ == "Sync docstring."

    def test_rejects_method_without_self(self) -> None:
        # Arrange
        class Controller:
            @staticmethod
            def no_args() -> None:
                pass

        binder = DependencyBinder(Controller)

        # Act & Assert
        with pytest.raises(RegistrationError, match="at least one parameter"):
            binder.wrap(Controller.no_args)
