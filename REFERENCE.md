# REFERENCE - DSL surface (faststream-cbv)

Catalog of the **public** DSL:

- **Core (`faststream_cbv`)**: `CBVRouter`, `Inlet`, `InletBinding`, `Outlet`, `OutletBinding`, `cbv`
- **Core Filters (`faststream_cbv`)**: `MessageFilter`, `Always`, `Never`, `Header`, `ContentType`, `MatchedBy`, `And`, `Or`, `Either`, `Not`
- **Broker Filters (optional subpackages)**:
  - `faststream_cbv.rabbit`: `RoutingKey`, `RoutingKeyPattern`, `RoutingKeyRegex`
  - `faststream_cbv.nats`: `Subject`, `SubjectPattern`, `SubjectRegex`
  - `faststream_cbv.kafka`: `Topic`, `TopicRegex`, `MessageKey`
  - `faststream_cbv.confluent`: `Topic`, `TopicRegex`, `MessageKey`
  - `faststream_cbv.redis`: `Channel`, `ChannelPattern`, `ChannelRegex`
  - `faststream_cbv.mqtt`: `Topic`, `TopicPattern`, `TopicRegex`
- **Exceptions (`faststream_cbv`)**: `FastStreamCBVError`, `ConfigurationError`, `RegistrationError`

## Core

### `CBVRouter()`

Constructs an empty, broker-agnostic presentation router. `CBVRouter` stores deferred route declarations without binding to any concrete broker, queue, exchange, channel, or prefix. Wiring via `wire(...)` does not mutate the router, so the same instance can be wired repeatedly across environments or tests.

**Usage sketch (shared subscriber):**

```python
from faststream import Context, Logger
from faststream.rabbit import RabbitMessage, RabbitRouter
from faststream_cbv import CBVRouter, cbv
from faststream_cbv.rabbit import RoutingKey

sync_router = CBVRouter()


@cbv(sync_router)
class EventSyncController:
    logger: Logger = Context()
    create_handler: ICreateEventHandler = Context("create_requested_handler")

    @sync_router.subscriber(filter=RoutingKey("create_requested"))
    async def handle_create(self, event: CreateEvent) -> None:
        await self.create_handler.handle(event)

    @sync_router.subscriber()
    async def handle_unknown(self, msg: RabbitMessage) -> None:
        self.logger.warning("Unhandled: %s", msg.raw_message.routing_key)


# Composition root:
rabbit_router = RabbitRouter()
subscriber = rabbit_router.subscriber(queue, exchange=exchange)
sync_router.wire(subscriber, prefix=module.routing_key_prefix)
broker.include_router(rabbit_router)
```

---

### `router.subscriber(...)`

Decorator declaring a subscriber handler on `CBVRouter`. Returns the decorated function unchanged.

- Accepts an optional positional `inlet: Inlet | None = None` (symmetric with `router.publisher(outlet)`), plus keyword-only `filter=`, `parser=`, `decoder=`, and `dependencies=`.
- Bare `@router.subscriber`, `@router.subscriber()`, and `@router.subscriber(filter=Always())` are equivalent: they match all messages (catch-all).

**Examples:**

```python
dlq = Inlet("dlq")

@sync_router.subscriber(filter=RoutingKey("create_requested"))
async def handle_create(self, event: Event) -> None: ...

@sync_router.subscriber(dlq, filter=RoutingKeyPattern("legacy.*"))
async def handle_dlq(self, event: Event) -> None: ...

@sync_router.subscriber
async def handle_unknown(self, event: Event) -> None: ...
```

---

### `router.publisher(...)`

Decorator attaching a publisher declaration to the decorated handler. May be stacked above or below `@router.subscriber(...)`. Returns the decorated function unchanged.

- `@router.publisher(outlet)` — publishes to the `PublisherUsecase` bound via `outlet.bind(pub)`. Multiple `@router.publisher(...)` decorators may be stacked on one handler to publish to multiple brokers (RabbitMQ, Kafka, Redis, NATS, etc.).
- `@router.publisher` or `@router.publisher()` (bare) — publishes to all bare `PublisherUsecase`s and all `Outlet(default=True)` bindings passed to `wire(...)`.
- Raises `ConfigurationError` at `wire(...)` time if an `Outlet` is not bound or if bare `@router.publisher` has no default publisher bound.

**Examples:**

```python
acks = Outlet("acks", default=True)
analytics = Outlet("analytics")

@sync_router.subscriber(filter=RoutingKey("create_requested"))
@sync_router.publisher(acks)
@sync_router.publisher(analytics)
async def handle_create(self, event: Event) -> ResultEvent: ...

@sync_router.subscriber(filter=RoutingKey("update_requested"))
@sync_router.publisher
async def handle_update(self, event: Event) -> ResultEvent: ...
```

---

### `Inlet(name="", /, *, default=False)` and `InletBinding`

Typed logical subscriber channel declared in the presentation layer.

- `inlet.bind(subscriber: SubscriberUsecase[Any], /) -> InletBinding` — binds `inlet` to a concrete FastStream `SubscriberUsecase` from any broker for passing into `router.wire(inlet.bind(sub), ...)`.
- `default=True` — also wires routes declared without an explicit `inlet=` when this inlet is bound.

---

### `Outlet(name="", /, *, default=False)` and `OutletBinding`

Typed logical publisher channel declared in the presentation layer.

- `outlet.bind(publisher: PublisherUsecase, /) -> OutletBinding` — binds `outlet` to a concrete FastStream `PublisherUsecase` from any broker for passing into `router.wire(subscriber, ...)`.
- `default=True` — includes this outlet as a target for bare `@router.publisher` / `@router.publisher()` handlers.

---

### `router.wire(target, /, *publishers, prefix="")`

Attaches matching routes declared on `CBVRouter` directly onto a FastStream `SubscriberUsecase` in declaration order without mutating `router`.

- `target` is either a bare `SubscriberUsecase` (wires routes with `inlet=None`) or an `InletBinding` created by `inlet.bind(subscriber)` (wires routes for `inlet`, plus `inlet=None` if `inlet.default=True`).
- Registers each matching handler natively on the subscriber with its bound filter, `parser`, `decoder`, `dependencies`, and resolved publishers.
- Applies `prefix` to all prefix-aware filters (`RoutingKey`, `RoutingKeyPattern`, and combinators containing them).
- Resolves `@router.publisher(outlet)` against `outlet.bind(pub)` bindings, and bare `@router.publisher` / `@router.publisher()` against bare `PublisherUsecase`s and `Outlet(default=True)` bindings.
- For native FastStream `Registrator`s (`RabbitRouter`, `KafkaRouter`, `Broker`, etc.), decorate the controller directly with `@cbv(native_router)`.

Raises `ConfigurationError` if an `Outlet` or bare `@router.publisher` has no bound publisher.

---

### `@cbv(router)`

Class decorator turning a class into a FastStream Class-Based View. Returns the decorated class unchanged.

- Accepts a `CBVRouter` (deferred wiring via `router.wire(...)`) or any native FastStream `Registrator` (patches handlers already registered on `router` in place).
- Class-level FastStream dependencies (`Depends`, `Context`, `Header`, `Path`, `Logger`, `ContextRepo`, `Annotated[T, ...]`) are injected per incoming message onto a fresh instance of the class.
- `ClassVar` and plain attributes without DI markers are ignored.
- Defining a custom `__init__` on a CBV controller or inheriting from another `@cbv` controller raises `ConfigurationError` (inheriting from plain non-`@cbv` base classes/mixins is allowed).

**Usage sketch (native FastStream router):**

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

---

## Filters (`MessageFilter`)

All filters inherit from `MessageFilter(ABC, Generic[MsgT_contra])` and implement `matches(self, message, /) -> bool | Awaitable[bool]`. Instances are directly callable (`flt(msg)` delegates to `flt.matches(msg)`), support `with_prefix(prefix)`, and compose via `&` (`And`), `|` (`Or`), and `~` (`Not`).

### Broker-agnostic filters (`faststream_cbv`)

| Filter | Signature | Role |
| --- | --- | --- |
| `MessageFilter` | `class MessageFilter(ABC, Generic[MsgT_contra])` | Abstract base class for custom and built-in filters. |
| `Always` | `Always()` | Matches every message. |
| `Never` | `Never()` | Matches no message. |
| `Header` | `Header(name, /)` / `Header(name, predicate, /)` / `Header(name, value, /)` | Matches presence of `name` in `message.headers`, exact equality with `value`, or a predicate `(val) -> bool`. |
| `ContentType` | `ContentType(*types)` | Exact match on `message.content_type in types`. |
| `MatchedBy` | `MatchedBy(predicate, /)` | Wraps any sync or async callable `(message) -> bool` into a `MessageFilter`. |
| `And` | `And(*filters)` / `a & b` | Logical AND (short-circuiting, sync & async, propagates `with_prefix`). |
| `Or` | `Or(*filters)` / `a \| b` | Logical OR (short-circuiting, sync & async, propagates `with_prefix`). |
| `Either` | `Either(*filters)` | Logical XOR: matches when **exactly one** child matches (sync & async, propagates `with_prefix`). |
| `Not` | `Not(flt, /)` / `~a` | Logical NOT (sync & async, propagates `with_prefix`). |

### Broker-specific filters (optional subpackages)

| Subpackage | Extra | Filters |
| --- | --- | --- |
| `faststream_cbv.rabbit` | `faststream-cbv[rabbit]` | `RoutingKey(*keys, use_prefix=True, separator=".")`, `RoutingKeyPattern(*patterns, use_prefix=True, separator=".")`, `RoutingKeyRegex(pattern, /, *, flags=0)` |
| `faststream_cbv.nats` | `faststream-cbv[nats]` | `Subject(*subjects, use_prefix=True, separator=".")`, `SubjectPattern(*patterns, use_prefix=True, separator=".")`, `SubjectRegex(pattern, /, *, flags=0)` |
| `faststream_cbv.kafka` | `faststream-cbv[kafka]` | `Topic(*topics, use_prefix=True, separator=".")`, `TopicRegex(pattern, /, *, flags=0)`, `MessageKey(*keys, encoding="utf-8")` |
| `faststream_cbv.confluent` | `faststream-cbv[confluent]` | `Topic(*topics, use_prefix=True, separator=".")`, `TopicRegex(pattern, /, *, flags=0)`, `MessageKey(*keys, encoding="utf-8")` |
| `faststream_cbv.redis` | `faststream-cbv[redis]` | `Channel(*channels, use_prefix=True, separator=":")`, `ChannelPattern(*patterns, use_prefix=True, separator=":")`, `ChannelRegex(pattern, /, *, flags=0)` |
| `faststream_cbv.mqtt` | `faststream-cbv[mqtt]` | `Topic(*topics, use_prefix=True, separator="/")`, `TopicPattern(*patterns, use_prefix=True, separator="/")`, `TopicRegex(pattern, /, *, flags=0)` |

**Examples:**

```python
from faststream_cbv import Either, Header, Or
from faststream_cbv.rabbit import RoutingKey, RoutingKeyPattern

upsert_filter = (
    RoutingKey("create_requested", "update_requested")
    & Header("x-source", "service-a")
    & ~Header("x-dry-run", "true")
)

delete_filter = Or(
    RoutingKey("delete_requested"),
    RoutingKeyPattern("legacy.*.deleted", use_prefix=False),
)

exclusive_filter = Either(
    Header("x-channel", "web"),
    Header("x-channel", "mobile"),
)
```

---

## Exceptions

All library exceptions inherit from `FastStreamCBVError`:

| Exception | Base | When raised |
| --- | --- | --- |
| `FastStreamCBVError` | `Exception` | Base class for all `faststream-cbv` errors. |
| `ConfigurationError` | `FastStreamCBVError` | Custom `__init__` on a CBV controller, unbound `Outlet`, or bare `@router.publisher` without a default publisher. |
| `RegistrationError` | `FastStreamCBVError` | Invalid CBV handler method signature (for example, a method accepting no `self` parameter). |
