# faststream-cbv

![Checks](https://github.com/MDx3R/faststream-cbv/actions/workflows/ci.yml/badge.svg)
![PyPI](https://img.shields.io/pypi/v/faststream-cbv.svg)
![Python 3.11+](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14%20%7C%203.15-blue.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)

Clean, strictly typed **Class-Based Views** (`@cbv`) and composable **class-based message filters** for **FastStream 0.7+**.

Works directly with native FastStream brokers, routers, and subscribers — including multi-broker controllers — with per-message dependency injection and zero extra router abstraction.

Full API and behavioral documentation live in [REFERENCE.md](REFERENCE.md) and [SPEC.md](SPEC.md).

## Installation

```bash
pip install faststream-cbv
# With broker-specific filters (rabbit, nats, kafka, confluent, redis, mqtt):
pip install "faststream-cbv[rabbit]"
```

Requires Python 3.11+ and FastStream 0.7+.

## Usage

### 1. Class-Based Views on Native FastStream Routers (Multi-Broker Ready)

Decorate any controller class with `@cbv` — works across one or multiple FastStream routers, brokers, and subscribers simultaneously:

```python
from faststream import Context, Depends, Logger
from faststream.nats import NatsRouter
from faststream.rabbit import RabbitRouter
from faststream.redis import RedisRouter
from faststream_cbv import cbv

rabbit_router = RabbitRouter()
nats_router = NatsRouter()
redis_router = RedisRouter()


@cbv
class OrderController:
    logger: Logger
    use_case: ICreateOrderUseCase = Depends(get_create_order_use_case)
    env: str = Context("env")

    @rabbit_router.subscriber("orders.create")
    @redis_router.publisher("orders:created")
    async def on_create(self, event: OrderCreated) -> OrderResult:
        self.logger.info("[%s] creating order %s", self.env, event.id)
        return await self.use_case.execute(event)

    @nats_router.subscriber("alerts.>")
    async def on_alert(self, event: AlertEvent) -> None:
        self.logger.warning("Alert: %s", event)
```

### 2. Shared Subscriber + Composable Class-Based Filters

Combine filters with `&`, `|`, `~`, or explicit combinators (`And`, `Or`, `Either`, `Not`). Use `.with_prefix(prefix)` for environment prefixes:

```python
from faststream import Context, Logger
from faststream.rabbit import RabbitMessage, RabbitRouter
from faststream_cbv import Header, Or, cbv
from faststream_cbv.rabbit import RoutingKey, RoutingKeyPattern

rabbit_router = RabbitRouter()
sub = rabbit_router.subscriber(queue, exchange=exchange)


@cbv
class EventSyncController:
    logger: Logger
    create_handler: ICreateEventHandler = Context("create_handler")

    @sub(
        filter=(
            RoutingKey("create_requested", "update_requested").with_prefix("svc")
            & Header("x-source", "service-a")
            & ~Header("x-dry-run", "true")
        )
    )
    async def handle_upsert(self, event: SyncEvent) -> None:
        await self.create_handler.handle(event)

    @sub(
        filter=Or(
            RoutingKey("delete_requested").with_prefix("svc"),
            RoutingKeyPattern("legacy.*.deleted", use_prefix=False),
        )
    )
    async def handle_delete(self, event: DeleteEvent) -> None: ...

    @sub
    async def handle_unknown(self, msg: RabbitMessage) -> None:
        self.logger.warning("Unhandled routing key: %s", msg.raw_message.routing_key)
```

### 3. Deferred Wiring with `CBVRouter`, `Inlet`, and `Outlet`

Decouple runtime subscriber/publisher setup (`prefetch_count`, `prefix`, broker instances) from top-level `@cbv` controllers:

```python
from faststream import Context, Logger
from faststream.rabbit import RabbitMessage
from faststream_cbv import CBVRouter, Inlet, Outlet, cbv
from faststream_cbv.rabbit import RoutingKey

sync_router = CBVRouter()
events_in = Inlet("events")
acks_out = Outlet("acks")


@cbv
class SyncController:
    logger: Logger
    create_handler: ICreateEventHandler = Context("create_handler")

    @sync_router.subscriber(events_in, filter=RoutingKey("create_requested"))
    @sync_router.publisher(acks_out)
    async def handle_create(self, event: Event) -> ResultEvent:
        return await self.create_handler.handle(event)

    @sync_router.subscriber(events_in)
    async def handle_unknown(self, msg: RabbitMessage) -> None:
        self.logger.warning("Unhandled: %s", msg.raw_message.routing_key)


# Composition root:
sync_router.wire(
    events_in.bind(rabbit_sub),
    acks_out.bind(ack_pub),
    prefix=settings.prefix,
)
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
