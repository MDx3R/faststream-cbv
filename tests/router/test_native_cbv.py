# pyright: reportUnusedClass=false, reportUnusedFunction=false
"""Integration tests for @cbv with FastStream routers, subscribers, and filters."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from faststream import Context, Depends, FastStream, Logger, StreamMessage
from faststream.nats import NatsBroker, NatsRouter, TestNatsBroker
from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitMessage,
    RabbitQueue,
    RabbitRouter,
    TestRabbitBroker,
)

from faststream_cbv import Header, cbv
from faststream_cbv.nats import Subject
from faststream_cbv.rabbit import RoutingKey
from tests.router.conftest import Event, RecordingHandler, ResultEvent


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


# ---------------------------------------------------------------------------
# Native Router @cbv
# ---------------------------------------------------------------------------


class TestNativeRouterCBV:
    async def test_binds_sync_async_publisher_and_yield_deps(self) -> None:
        # Arrange
        instances: list[object] = []
        yield_cleaned: list[bool] = []

        async def get_tag() -> AsyncIterator[str]:
            yield "native"
            yield_cleaned.append(True)

        rabbit_router = RabbitRouter(prefix="orders.")
        results: list[ResultEvent] = []

        @rabbit_router.subscriber("standalone")
        async def standalone(payload: str) -> str:
            return payload

        @cbv
        class OrderController:
            tag: str = Depends(get_tag)
            env: str = Context("env")

            @rabbit_router.subscriber("create")
            @rabbit_router.publisher("created")
            async def create(self, event: Event) -> ResultEvent:
                instances.append(self)
                return ResultEvent(
                    item_id=event.item_id,
                    handled_by=f"{self.tag}:{self.env}",
                )

            @rabbit_router.subscriber("ping")
            def ping(self, payload: str) -> str:
                return f"{self.tag}:{payload}"

            def helper(self) -> str:
                return self.tag

        broker = RabbitBroker()
        app = FastStream(broker)
        app.context.set_global("env", "test")

        @broker.subscriber("orders.created")
        async def collect(result: ResultEvent) -> None:
            results.append(result)

        broker.include_router(rabbit_router)

        # Act
        async with TestRabbitBroker(broker) as br:
            await br.publish(Event(item_id=1, action="new"), "orders.create")
            await br.publish(Event(item_id=2, action="new"), "orders.create")
            pong = await br.request("hi", "orders.ping")

        # Assert
        assert [(r.item_id, r.handled_by) for r in results] == [
            (1, "native:test"),
            (2, "native:test"),
        ]
        assert len(instances) == 2
        assert instances[0] is not instances[1]
        assert len(yield_cleaned) == 3
        assert await pong.decode() == "native:hi"


# ---------------------------------------------------------------------------
# Shared Subscriber + Filters
# ---------------------------------------------------------------------------


class TestSharedSubscriberCBV:
    async def test_shared_subscriber_with_filters_prefix_and_as_async(self) -> None:
        # Arrange
        broker = RabbitBroker()
        app = FastStream(broker)
        create_h = RecordingHandler()
        app.context.set_global("create_handler", create_h)

        exchange = RabbitExchange("domain.events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("events.sync", routing_key="svc.sync.*")
        rabbit_router = RabbitRouter()
        sub = rabbit_router.subscriber(queue, exchange=exchange)

        unknown_keys: list[str | None] = []
        prefix = "svc.sync"

        async def is_allowed(msg: StreamMessage[Any]) -> bool:
            return msg.headers.get("x-allow") == "yes"

        @cbv
        class SyncController:
            logger: Logger
            create_handler: RecordingHandler = Context("create_handler")

            @sub(
                filter=(
                    RoutingKey("create_requested").with_prefix(prefix)
                    & Header("x-valid", "1")
                    & is_allowed
                )
            )
            async def handle_create(self, event: Event) -> None:
                self.logger.info("create %s", event.item_id)
                await self.create_handler.handle(event)

            @sub
            async def handle_unknown(self, msg: RabbitMessage) -> None:
                unknown_keys.append(msg.raw_message.routing_key)

        broker.include_router(rabbit_router)

        # Act
        async with TestRabbitBroker(broker) as br:
            await br.publish(
                Event(item_id=1, action="create"),
                routing_key="svc.sync.create_requested",
                exchange=exchange,
                headers={"x-valid": "1", "x-allow": "yes"},
            )
            await br.publish(
                Event(item_id=2, action="other"),
                routing_key="svc.sync.unknown",
                exchange=exchange,
            )

        # Assert
        assert [e.item_id for e in create_h.received] == [1]
        assert unknown_keys == ["svc.sync.unknown"]


# ---------------------------------------------------------------------------
# Multi-Broker Single Controller
# ---------------------------------------------------------------------------


class TestMultiBrokerCBV:
    async def test_single_controller_spans_rabbit_and_nats(self) -> None:
        # Arrange
        def get_source() -> str:
            return "bridge"

        rabbit_router = RabbitRouter()
        nats_router = NatsRouter()
        nats_sub = nats_router.subscriber("bridge.>")
        received: list[tuple[str, int]] = []

        @cbv
        class BridgeController:
            source: str = Depends(get_source)

            @rabbit_router.subscriber("bridge.rabbit")
            async def from_rabbit(self, event: Event) -> None:
                received.append((f"{self.source}:rabbit", event.item_id))

            @nats_sub(filter=Subject("bridge.nats"))
            async def from_nats(self, event: Event) -> None:
                received.append((f"{self.source}:nats", event.item_id))

        rabbit_broker = RabbitBroker()
        rabbit_broker.include_router(rabbit_router)

        nats_broker = NatsBroker()
        nats_broker.include_router(nats_router)

        # Act
        async with (
            TestRabbitBroker(rabbit_broker) as r_br,
            TestNatsBroker(nats_broker) as n_br,
        ):
            await r_br.publish(Event(item_id=10, action="r"), "bridge.rabbit")
            await n_br.publish(Event(item_id=20, action="n"), "bridge.nats")

        # Assert
        assert received == [("bridge:rabbit", 10), ("bridge:nats", 20)]
