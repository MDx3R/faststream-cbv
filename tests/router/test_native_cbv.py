# pyright: reportUnusedClass=false, reportUnusedFunction=false
"""Integration tests for @cbv applied directly to native FastStream Registrators."""

from __future__ import annotations

from faststream import Context, Depends, FastStream
from faststream.rabbit import RabbitBroker, RabbitRouter, TestRabbitBroker

from faststream_cbv import cbv


# ---------------------------------------------------------------------------
# Native Registrator @cbv
# ---------------------------------------------------------------------------


class TestNativeRegistratorCBV:
    async def test_binds_methods_on_native_rabbit_router(self) -> None:
        # Arrange
        def get_tag() -> str:
            return "native"

        rabbit_router = RabbitRouter()

        @rabbit_router.subscriber("direct.standalone")
        async def standalone(payload: str) -> str:
            return payload

        @cbv(rabbit_router)
        class DirectController:
            tag: str = Depends(get_tag)
            env: str = Context("env")

            @rabbit_router.subscriber("direct.echo")
            async def echo(self, payload: str) -> str:
                return f"{self.tag}:{self.env}:{payload}"

        broker = RabbitBroker()
        app = FastStream(broker)
        app.context.set_global("env", "test")
        broker.include_router(rabbit_router)

        # Act
        async with TestRabbitBroker(broker) as br:
            response = await br.request("hi", "direct.echo")

        # Assert
        assert await response.decode() == "native:test:hi"
