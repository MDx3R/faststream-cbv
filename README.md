# faststream-cbv

Clean, strictly typed **Class-Based Views** and composable **class-based message filters** for **FastStream 0.7+**.

Keep broker infrastructure (queues, exchanges, channels, prefetch counts, prefixes, `ack_policy`) in your composition root while keeping presentation controllers clean and reusable.

Full API and behavioral documentation lives in [REFERENCE.md](REFERENCE.md) and [SPEC.md](SPEC.md).

## Installation

```bash
pip install faststream-cbv
# With broker-specific filters (rabbit, nats, kafka, confluent, redis, mqtt):
pip install "faststream-cbv[rabbit]"
```

Requires Python 3.11+ and FastStream 0.7+.

## Usage

### 1. Shared Subscriber + Filtered Dispatch (RabbitMQ / Topic Exchange)

Declare presentation controllers with zero broker infrastructure:

```python
from faststream import Context, Logger
from faststream.rabbit import RabbitMessage
from faststream_cbv import CBVRouter, Outlet, cbv
from faststream_cbv.rabbit import RoutingKey

sync_router = CBVRouter()
acks = Outlet("acks", default=True)
analytics = Outlet("analytics")


@cbv(sync_router)
class EventSyncController:
    logger: Logger = Context()
    create_handler: ICreateEventHandler = Context("create_requested_handler")
    update_handler: IUpdateEventHandler = Context("update_requested_handler")

    @sync_router.subscriber(filter=RoutingKey("create_requested"))
    @sync_router.publisher(acks)
    @sync_router.publisher(analytics)
    async def handle_create(self, event: CreateEvent) -> ResultEvent:
        return await self.create_handler.handle(event)

    @sync_router.subscriber(filter=RoutingKey("update_requested"))
    @sync_router.publisher
    async def handle_update(self, event: UpdateEvent) -> ResultEvent:
        return await self.update_handler.handle(event)

    @sync_router.subscriber
    async def handle_unknown(self, msg: RabbitMessage) -> None:
        self.logger.warning("Unhandled routing key: %s", msg.raw_message.routing_key)
```

Wire presentation routers onto your subscriber in the composition root:

```python
from faststream.middlewares import AckPolicy
from faststream.rabbit import Channel, RabbitRouter

router = RabbitRouter()
subscriber = router.subscriber(
    queue,
    exchange=bundle.exchange,
    channel=Channel(prefetch_count=module.prefetch_count),
    ack_policy=AckPolicy.REJECT_ON_ERROR,
)

sync_router.wire(
    subscriber,
    acks.bind(rabbit_ack_publisher),
    analytics.bind(kafka_analytics_publisher),
    prefix=module.routing_key_prefix,
)
lifecycle_router.wire(subscriber, prefix=module.routing_key_prefix)
broker.include_router(router)
```

### 2. Composable Class-Based Filters

Combine filters with `&`, `|`, `~`, or explicit combinators (`And`, `Or`, `Either`, `Not`). `CBVRouter` works with both `@cbv` controllers and standalone handler functions:

```python
from faststream_cbv import Header, Or
from faststream_cbv.rabbit import RoutingKey, RoutingKeyPattern

@sync_router.subscriber(
    filter=(
        RoutingKey("create_requested", "update_requested")
        & Header("x-source", "service-a")
        & ~Header("x-dry-run", "true")
    )
)
async def handle_upsert(event: SyncEvent) -> None: ...

@sync_router.subscriber(
    filter=Or(
        RoutingKey("delete_requested"),
        RoutingKeyPattern("legacy.*.deleted", use_prefix=False),
    )
)
async def handle_delete(event: DeleteEvent) -> None: ...
```

### 3. Native FastStream Routers & Brokers

Use `@cbv(router)` directly on any native FastStream `Registrator` (`RabbitRouter`, `KafkaRouter`, `NatsRouter`, `RedisRouter`, or a broker):

```python
from faststream import Depends
from faststream.rabbit import RabbitRouter
from faststream_cbv import cbv

router = RabbitRouter()


@cbv(router)
class OrderController:
    use_case: ICreateOrderUseCase = Depends(get_create_order_use_case)

    @router.subscriber("orders")
    async def on_order(self, event: OrderEvent) -> None:
        await self.use_case.execute(event)
```

## Development

```bash
poetry install
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy src tests
poetry run coverage run -m pytest
poetry run coverage report
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for development guidelines.

## License

MIT — see [LICENSE](LICENSE).
