# pyright: reportUnusedClass=false, reportUnusedFunction=false
"""Integration tests for CBVRouter.wire() on RabbitMQ subscribers and routers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from faststream import Context, Depends, FastStream, Logger, StreamMessage
from faststream.exceptions import SubscriberNotFound
from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitMessage,
    RabbitQueue,
    RabbitRouter,
    TestRabbitBroker,
)

from faststream_cbv import (
    CBVRouter,
    ConfigurationError,
    Header,
    Inlet,
    Outlet,
    cbv,
)
from faststream_cbv.rabbit import RoutingKey
from tests.router.conftest import Event, RecordingHandler, ResultEvent


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


# ---------------------------------------------------------------------------
# Shared Subscriber Wiring
# ---------------------------------------------------------------------------


class TestSharedSubscriberWiring:
    async def test_shared_subscriber_with_prefix_and_two_wired_routers(self) -> None:
        # Arrange
        sync_router = CBVRouter()
        lifecycle_router = CBVRouter()
        unknown_keys: list[str | None] = []
        lifecycle_events: list[Event] = []
        instance_ids: list[int] = []

        @cbv(sync_router)
        class SyncController:
            logger: Logger = Context()
            create_handler: RecordingHandler = Context("create_handler")
            update_handler: RecordingHandler = Context("update_handler")
            delete_handler: RecordingHandler = Context("delete_handler")

            @sync_router.subscriber(filter=RoutingKey("create_requested"))
            async def handle_create(self, event: Event) -> None:
                instance_ids.append(id(self))
                self.logger.info("create %s", event.item_id)
                await self.create_handler.handle(event)

            @sync_router.subscriber(filter=RoutingKey("update_requested"))
            async def handle_update(self, event: Event) -> None:
                instance_ids.append(id(self))
                await self.update_handler.handle(event)

            @sync_router.subscriber(filter=RoutingKey("delete_requested"))
            async def handle_delete(self, event: Event) -> None:
                await self.delete_handler.handle(event)

        @cbv(lifecycle_router)
        class LifecycleController:
            @lifecycle_router.subscriber(filter=RoutingKey("archived"))
            async def handle_archived(self, event: Event) -> None:
                lifecycle_events.append(event)

            @lifecycle_router.subscriber
            async def handle_unknown(self, msg: RabbitMessage) -> None:
                unknown_keys.append(msg.raw_message.routing_key)

        broker = RabbitBroker()
        app = FastStream(broker)
        create_h = RecordingHandler()
        update_h = RecordingHandler()
        delete_h = RecordingHandler()
        app.context.set_global("create_handler", create_h)
        app.context.set_global("update_handler", update_h)
        app.context.set_global("delete_handler", delete_h)

        exchange = RabbitExchange("domain.events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("events.sync", routing_key="svc.sync.*")
        rabbit_router = RabbitRouter()
        sub = rabbit_router.subscriber(queue, exchange=exchange)

        sync_router.wire(sub, prefix="svc.sync")
        lifecycle_router.wire(sub, prefix="svc.sync")
        broker.include_router(rabbit_router)

        # Act
        async with TestRabbitBroker(broker) as br:
            await br.publish(
                Event(item_id=1, action="create"),
                routing_key="svc.sync.create_requested",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=2, action="update"),
                routing_key="svc.sync.update_requested",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=3, action="delete"),
                routing_key="svc.sync.delete_requested",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=4, action="archive"),
                routing_key="svc.sync.archived",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=5, action="other"),
                routing_key="svc.sync.unknown_event",
                exchange=exchange,
            )

        # Assert
        assert [e.item_id for e in create_h.received] == [1]
        assert [e.item_id for e in update_h.received] == [2]
        assert [e.item_id for e in delete_h.received] == [3]
        assert [e.item_id for e in lifecycle_events] == [4]
        assert unknown_keys == ["svc.sync.unknown_event"]
        assert len(set(instance_ids)) == 2

    async def test_unmatched_message_raises_subscriber_not_found(self) -> None:
        # Arrange
        sync_router = CBVRouter()

        @cbv(sync_router)
        class StrictController:
            @sync_router.subscriber(filter=RoutingKey("only_this"))
            async def handle(self, event: Event) -> None:
                pass

        broker = RabbitBroker()
        exchange = RabbitExchange("events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("strict.q", routing_key="app.*")
        sub = broker.subscriber(queue, exchange=exchange)
        sync_router.wire(sub, prefix="app")

        # Act & Assert
        async with TestRabbitBroker(broker) as br:
            with pytest.raises(SubscriberNotFound):
                await br.publish(
                    Event(item_id=1, action="x"),
                    routing_key="app.something_else",
                    exchange=exchange,
                )

    async def test_async_mixed_filter_and_bare_publisher_usecase(self) -> None:
        # Arrange
        router = CBVRouter()

        async def is_allowed(msg: StreamMessage[Any]) -> bool:
            return msg.headers.get("x-allow") == "yes"

        @cbv(router)
        class AsyncFilterController:
            @router.subscriber(filter=RoutingKey("check") & is_allowed)
            @router.publisher
            async def handle(self, event: Event) -> ResultEvent:
                return ResultEvent(item_id=event.item_id, handled_by="async")

        broker = RabbitBroker()
        exchange = RabbitExchange("async.events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("async.q", routing_key="app.*")
        out_queue = RabbitQueue("async.out")
        results: list[ResultEvent] = []

        @broker.subscriber(out_queue)
        async def collect(result: ResultEvent) -> None:
            results.append(result)

        sub = broker.subscriber(queue, exchange=exchange)
        pub = broker.publisher(out_queue)
        router.wire(sub, pub, prefix="app")

        # Act
        async with TestRabbitBroker(broker) as br:
            await br.publish(
                Event(item_id=42, action="go"),
                routing_key="app.check",
                exchange=exchange,
                headers={"x-allow": "yes"},
            )

        # Assert
        assert [(r.item_id, r.handled_by) for r in results] == [(42, "async")]


# ---------------------------------------------------------------------------
# Router Reusability (Immutability)
# ---------------------------------------------------------------------------


class TestRouterReusability:
    async def test_wiring_same_router_twice_with_different_prefixes(self) -> None:
        # Arrange
        shared_router = CBVRouter()
        seen: list[tuple[str, int]] = []

        @cbv(shared_router)
        class ReusableController:
            tag: str = Context("env_tag")

            @shared_router.subscriber(
                filter=RoutingKey("created") & Header("x-valid", "yes")
            )
            async def on_created(self, event: Event) -> None:
                seen.append((self.tag, event.item_id))

        broker_a = RabbitBroker()
        app_a = FastStream(broker_a)
        app_a.context.set_global("env_tag", "alpha")
        ex_a = RabbitExchange("ex_a", type=ExchangeType.TOPIC)
        sub_a = broker_a.subscriber(
            RabbitQueue("q_a", routing_key="alpha.*"), exchange=ex_a
        )
        shared_router.wire(sub_a, prefix="alpha")

        broker_b = RabbitBroker()
        app_b = FastStream(broker_b)
        app_b.context.set_global("env_tag", "beta")
        ex_b = RabbitExchange("ex_b", type=ExchangeType.TOPIC)
        sub_b = broker_b.subscriber(
            RabbitQueue("q_b", routing_key="beta.*"), exchange=ex_b
        )
        shared_router.wire(sub_b, prefix="beta")

        # Act
        async with TestRabbitBroker(broker_a) as br_a:
            await br_a.publish(
                Event(item_id=1, action="c"),
                routing_key="alpha.created",
                exchange=ex_a,
                headers={"x-valid": "yes"},
            )
        async with TestRabbitBroker(broker_b) as br_b:
            await br_b.publish(
                Event(item_id=2, action="c"),
                routing_key="beta.created",
                exchange=ex_b,
                headers={"x-valid": "yes"},
            )

        # Assert
        assert seen == [("alpha", 1), ("beta", 2)]


# ---------------------------------------------------------------------------
# Outlet & Multi-Publisher Wiring
# ---------------------------------------------------------------------------


class TestOutletWiring:
    async def test_outlets_default_publisher_sync_async_and_yield_deps(self) -> None:
        # Arrange
        items_router = CBVRouter()
        acks = Outlet("acks", default=True)
        analytics = Outlet("analytics")
        instance_ids: list[int] = []
        yield_cleaned: list[bool] = []

        async def get_resource() -> AsyncIterator[str]:
            yield "svc"
            yield_cleaned.append(True)

        @cbv(items_router)
        class ItemController:
            resource: str = Depends(get_resource)

            @items_router.subscriber(filter=RoutingKey("created"))
            @items_router.publisher(acks)
            @items_router.publisher(analytics)
            async def on_created(self, event: Event) -> ResultEvent:
                instance_ids.append(id(self))
                return ResultEvent(item_id=event.item_id, handled_by=self.resource)

            @items_router.subscriber(filter=RoutingKey("updated"))
            @items_router.publisher
            def on_updated(self, event: Event) -> ResultEvent:
                return ResultEvent(item_id=event.item_id, handled_by=self.resource)

        broker = RabbitBroker()
        exchange = RabbitExchange("items.events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("items.q", routing_key="items.*")
        ack_queue = RabbitQueue("items.acks")
        analytics_queue = RabbitQueue("items.analytics")

        ack_results: list[ResultEvent] = []
        analytics_results: list[ResultEvent] = []

        @broker.subscriber(ack_queue)
        async def collect_acks(result: ResultEvent) -> None:
            ack_results.append(result)

        @broker.subscriber(analytics_queue)
        async def collect_analytics(result: ResultEvent) -> None:
            analytics_results.append(result)

        rabbit_router = RabbitRouter()
        sub = rabbit_router.subscriber(queue, exchange=exchange)
        ack_pub = rabbit_router.publisher(ack_queue)
        analytics_pub = rabbit_router.publisher(analytics_queue)

        items_router.wire(
            sub,
            acks.bind(ack_pub),
            analytics.bind(analytics_pub),
            prefix="items",
        )
        broker.include_router(rabbit_router)

        # Act
        async with TestRabbitBroker(broker) as br:
            await br.publish(
                Event(item_id=7, action="new"),
                routing_key="items.created",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=8, action="new"),
                routing_key="items.created",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=9, action="upd"),
                routing_key="items.updated",
                exchange=exchange,
            )

        # Assert
        assert [(r.item_id, r.handled_by) for r in ack_results] == [
            (7, "svc"),
            (8, "svc"),
            (9, "svc"),
        ]
        assert [(r.item_id, r.handled_by) for r in analytics_results] == [
            (7, "svc"),
            (8, "svc"),
        ]
        assert len(set(instance_ids)) == 2
        assert len(yield_cleaned) == 3

    async def test_inlets_route_to_separate_subscribers_with_default_inlet(
        self,
    ) -> None:
        # Arrange
        router = CBVRouter()
        main_in = Inlet("main", default=True)
        dlq_in = Inlet("dlq")
        acks = Outlet("acks")
        alerts = Outlet("alerts")

        @cbv(router)
        class MultiInletController:
            @router.subscriber(filter=RoutingKey("created"))
            @router.publisher(acks)
            async def on_created(self, event: Event) -> ResultEvent:
                return ResultEvent(item_id=event.item_id, handled_by="main")

            @router.subscriber(main_in, filter=RoutingKey("retried"))
            @router.publisher(acks)
            async def on_retried(self, event: Event) -> ResultEvent:
                return ResultEvent(item_id=event.item_id, handled_by="main-explicit")

            @router.subscriber(dlq_in)
            @router.publisher(alerts)
            async def on_dlq(self, event: Event) -> ResultEvent:
                return ResultEvent(item_id=event.item_id, handled_by="dlq")

        broker = RabbitBroker()
        exchange = RabbitExchange("orders.events", type=ExchangeType.TOPIC)
        main_q = RabbitQueue("orders.main", routing_key="orders.*")
        dlq_q = RabbitQueue("orders.dlq")
        ack_q = RabbitQueue("orders.acks")
        alert_q = RabbitQueue("orders.alerts")

        ack_results: list[ResultEvent] = []
        alert_results: list[ResultEvent] = []

        @broker.subscriber(ack_q)
        async def collect_acks(result: ResultEvent) -> None:
            ack_results.append(result)

        @broker.subscriber(alert_q)
        async def collect_alerts(result: ResultEvent) -> None:
            alert_results.append(result)

        main_sub = broker.subscriber(main_q, exchange=exchange)
        dlq_sub = broker.subscriber(dlq_q)
        ack_pub = broker.publisher(ack_q)
        alert_pub = broker.publisher(alert_q)

        router.wire(main_in.bind(main_sub), acks.bind(ack_pub), prefix="orders")
        router.wire(dlq_in.bind(dlq_sub), alerts.bind(alert_pub))

        # Act
        async with TestRabbitBroker(broker) as br:
            await br.publish(
                Event(item_id=1, action="create"),
                routing_key="orders.created",
                exchange=exchange,
            )
            await br.publish(
                Event(item_id=2, action="retry"),
                routing_key="orders.retried",
                exchange=exchange,
            )
            await br.publish(Event(item_id=3, action="fail"), dlq_q)

        # Assert
        assert [(r.item_id, r.handled_by) for r in ack_results] == [
            (1, "main"),
            (2, "main-explicit"),
        ]
        assert [(r.item_id, r.handled_by) for r in alert_results] == [(3, "dlq")]


# ---------------------------------------------------------------------------
# Configuration Errors
# ---------------------------------------------------------------------------


class TestWiringConfigurationErrors:
    def test_bare_publisher_without_default_raises(self) -> None:
        rabbit_router = RabbitRouter()
        sub = rabbit_router.subscriber("q")
        pub_router = CBVRouter()

        @cbv(pub_router)
        class MissingDefault:
            @pub_router.subscriber(filter=RoutingKey("a"))
            @pub_router.publisher
            async def handle(self, x: str) -> str:
                return x

        with pytest.raises(ConfigurationError, match="default publisher"):
            pub_router.wire(sub)

    def test_unbound_outlet_raises(self) -> None:
        rabbit_router = RabbitRouter()
        sub = rabbit_router.subscriber("q")
        analytics = Outlet("analytics")
        pub_router = CBVRouter()

        @cbv(pub_router)
        class MissingOutlet:
            @pub_router.subscriber(filter=RoutingKey("a"))
            @pub_router.publisher(analytics)
            async def handle(self, x: str) -> str:
                return x

        with pytest.raises(ConfigurationError, match="Outlet\\('analytics'\\)"):
            pub_router.wire(sub)
