# pyright: reportUnusedClass=false, reportUnusedFunction=false
"""Integration tests for CBVRouter.wire() with mandatory Inlet and Outlet."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from faststream import Context, Depends, FastStream, Logger, StreamMessage
from faststream.exceptions import SubscriberNotFound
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

from faststream_cbv import (
    CBVRouter,
    ConfigurationError,
    Header,
    Inlet,
    Outlet,
    cbv,
)
from faststream_cbv.nats import SubjectPattern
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
        sync_in = Inlet("sync")
        lifecycle_in = Inlet("lifecycle")

        unknown_keys: list[str | None] = []
        lifecycle_events: list[Event] = []
        instances: list[object] = []

        @cbv
        class SyncController:
            logger: Logger = Context()
            create_handler: RecordingHandler = Context("create_handler")
            update_handler: RecordingHandler = Context("update_handler")
            delete_handler: RecordingHandler = Context("delete_handler")

            @sync_router.subscriber(sync_in, filter=RoutingKey("create_requested"))
            async def handle_create(self, event: Event) -> None:
                instances.append(self)
                self.logger.info("create %s", event.item_id)
                await self.create_handler.handle(event)

            @sync_router.subscriber(sync_in, filter=RoutingKey("update_requested"))
            async def handle_update(self, event: Event) -> None:
                instances.append(self)
                await self.update_handler.handle(event)

            @sync_router.subscriber(sync_in, filter=RoutingKey("delete_requested"))
            async def handle_delete(self, event: Event) -> None:
                await self.delete_handler.handle(event)

        @cbv
        class LifecycleController:
            @lifecycle_router.subscriber(lifecycle_in, filter=RoutingKey("archived"))
            async def handle_archived(self, event: Event) -> None:
                lifecycle_events.append(event)

            @lifecycle_router.subscriber(lifecycle_in)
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

        sync_router.wire(sync_in.bind(sub), prefix="svc.sync")
        lifecycle_router.wire(lifecycle_in.bind(sub), prefix="svc.sync")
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
        assert len(instances) == 2
        assert instances[0] is not instances[1]

    async def test_unmatched_message_raises_subscriber_not_found(self) -> None:
        # Arrange
        sync_router = CBVRouter()
        events_in = Inlet("events")

        @cbv
        class StrictController:
            @sync_router.subscriber(events_in, filter=RoutingKey("only_this"))
            async def handle(self, event: Event) -> None:
                pass

        broker = RabbitBroker()
        exchange = RabbitExchange("events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("strict.q", routing_key="app.*")
        sub = broker.subscriber(queue, exchange=exchange)
        sync_router.wire(events_in.bind(sub), prefix="app")

        # Act & Assert
        async with TestRabbitBroker(broker) as br:
            with pytest.raises(SubscriberNotFound):
                await br.publish(
                    Event(item_id=1, action="x"),
                    routing_key="app.something_else",
                    exchange=exchange,
                )

    async def test_mixed_async_filter_and_outlet_publishing(self) -> None:
        # Arrange
        router = CBVRouter()
        events_in = Inlet("events")
        results_out = Outlet("results")

        async def is_allowed(msg: StreamMessage[Any]) -> bool:
            return msg.headers.get("x-allow") == "yes"

        @cbv
        class AsyncFilterController:
            @router.subscriber(events_in, filter=RoutingKey("check") & is_allowed)
            @router.publisher(results_out)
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
        router.wire(events_in.bind(sub), results_out.bind(pub), prefix="app")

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
        events_in = Inlet("events")
        seen: list[tuple[str, int]] = []

        @cbv
        class ReusableController:
            tag: str = Context("env_tag")

            @shared_router.subscriber(
                events_in,
                filter=RoutingKey("created") & Header("x-valid", "yes"),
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
        shared_router.wire(events_in.bind(sub_a), prefix="alpha")

        broker_b = RabbitBroker()
        app_b = FastStream(broker_b)
        app_b.context.set_global("env_tag", "beta")
        ex_b = RabbitExchange("ex_b", type=ExchangeType.TOPIC)
        sub_b = broker_b.subscriber(
            RabbitQueue("q_b", routing_key="beta.*"), exchange=ex_b
        )
        shared_router.wire(events_in.bind(sub_b), prefix="beta")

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
# Multi-Inlet & Multi-Outlet Heterogeneous Wiring
# ---------------------------------------------------------------------------


class TestInletOutletWiring:
    async def test_multi_inlet_multi_outlet_sync_async_and_yield_deps(self) -> None:
        # Arrange
        router = CBVRouter()
        rabbit_in = Inlet("rabbit")
        nats_in = Inlet("nats")
        acks = Outlet("acks")
        analytics = Outlet("analytics")
        instances: list[object] = []
        yield_cleaned: list[bool] = []

        async def get_resource() -> AsyncIterator[str]:
            yield "svc"
            yield_cleaned.append(True)

        @cbv
        class BridgeController:
            resource: str = Depends(get_resource)

            @router.subscriber(rabbit_in, filter=RoutingKey("created"))
            @router.publisher(acks)
            @router.publisher(analytics)
            async def on_created(self, event: Event) -> ResultEvent:
                instances.append(self)
                return ResultEvent(item_id=event.item_id, handled_by=self.resource)

            @router.subscriber(nats_in, filter=SubjectPattern("alerts.>"))
            @router.publisher(acks)
            def on_alert(self, event: Event) -> ResultEvent:
                return ResultEvent(item_id=event.item_id, handled_by=self.resource)

        rabbit_broker = RabbitBroker()
        nats_broker = NatsBroker()
        exchange = RabbitExchange("items.events", type=ExchangeType.TOPIC)
        queue = RabbitQueue("items.q", routing_key="items.*")
        ack_queue = RabbitQueue("items.acks")
        analytics_queue = RabbitQueue("items.analytics")

        ack_results: list[ResultEvent] = []
        analytics_results: list[ResultEvent] = []

        @rabbit_broker.subscriber(ack_queue)
        async def collect_acks(result: ResultEvent) -> None:
            ack_results.append(result)

        @rabbit_broker.subscriber(analytics_queue)
        async def collect_analytics(result: ResultEvent) -> None:
            analytics_results.append(result)

        rabbit_router = RabbitRouter()
        r_sub = rabbit_router.subscriber(queue, exchange=exchange)
        ack_pub = rabbit_router.publisher(ack_queue)
        analytics_pub = rabbit_router.publisher(analytics_queue)
        rabbit_broker.include_router(rabbit_router)

        nats_router = NatsRouter()
        n_sub = nats_router.subscriber("ops.>")
        nats_broker.include_router(nats_router)

        router.wire(
            rabbit_in.bind(r_sub),
            acks.bind(ack_pub),
            analytics.bind(analytics_pub),
            prefix="items",
        )
        router.wire(
            nats_in.bind(n_sub),
            acks.bind(ack_pub),
            prefix="ops",
        )

        # Act
        async with (
            TestRabbitBroker(rabbit_broker) as r_br,
            TestNatsBroker(nats_broker) as n_br,
        ):
            await r_br.publish(
                Event(item_id=7, action="new"),
                routing_key="items.created",
                exchange=exchange,
            )
            await r_br.publish(
                Event(item_id=8, action="new"),
                routing_key="items.created",
                exchange=exchange,
            )
            await n_br.publish(
                Event(item_id=9, action="alert"),
                subject="ops.alerts.cpu",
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
        assert len(instances) == 2
        assert instances[0] is not instances[1]
        assert len(yield_cleaned) == 3


# ---------------------------------------------------------------------------
# Configuration Errors
# ---------------------------------------------------------------------------


class TestWiringConfigurationErrors:
    def test_unbound_outlet_raises(self) -> None:
        rabbit_router = RabbitRouter()
        sub = rabbit_router.subscriber("q")
        events_in = Inlet("events")
        analytics = Outlet("analytics")
        pub_router = CBVRouter()

        @cbv
        class MissingOutlet:
            @pub_router.subscriber(events_in, filter=RoutingKey("a"))
            @pub_router.publisher(analytics)
            async def handle(self, x: str) -> str:
                return x

        with pytest.raises(ConfigurationError, match=r"Outlet\('analytics'\)"):
            pub_router.wire(events_in.bind(sub))

    async def test_cbv_handler_wrapper_is_directly_callable(self) -> None:
        router = CBVRouter()
        events_in = Inlet("events")

        @router.subscriber(events_in)
        async def echo(value: str) -> str:
            return value

        assert await echo("ok") == "ok"
