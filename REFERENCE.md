# REFERENCE - DSL surface (faststream-cbv)

Catalog of the **public** DSL:

- **Core (`faststream_cbv`)**: `CBVRouter`, `Inlet`, `InletBinding`, `Outlet`, `OutletBinding`, `cbv`
- **Core Filters (`faststream_cbv`)**: `MessageFilter`, `Always`, `Never`, `Header`, `ContentType`, `MatchedBy`, `Args`, `And`, `Or`, `Either`, `Not`
- **Broker Filters (optional subpackages)**:
  - `faststream_cbv.rabbit`: `RoutingKey`, `RoutingKeyPattern`, `RoutingKeyRegex`
  - `faststream_cbv.nats`: `Subject`, `SubjectPattern`, `SubjectRegex`
  - `faststream_cbv.kafka`: `Topic`, `TopicRegex`, `MessageKey`
  - `faststream_cbv.confluent`: `Topic`, `TopicRegex`, `MessageKey`
  - `faststream_cbv.redis`: `Channel`, `ChannelPattern`, `ChannelRegex`
  - `faststream_cbv.mqtt`: `Topic`, `TopicPattern`, `TopicRegex`
- **Exceptions (`faststream_cbv`)**: `FastStreamCBVError`, `ConfigurationError`, `RegistrationError`

## Core

### `@cbv`

Bare class decorator turning a class into a FastStream Class-Based View. Returns the decorated class unchanged.

- Finds all FastStream `HandlerCallWrapper` methods with registered subscribers on `cls` (across any FastStream brokers, routers, or shared `SubscriberUsecase`s) and binds `self` via `Depends(cls)`.
- Class-level FastStream dependencies (`Depends`, `Context`, `Header`, `Path`, `Logger`, `ContextRepo`, `Annotated[T, ...]`, and unannotated `Depends`/`Context` attributes) are injected per incoming message onto a fresh instance of the class.
- `ClassVar` and plain attributes without DI markers are ignored.
- Defining a custom `__init__` on a CBV controller or inheriting from another `@cbv` controller raises `ConfigurationError` (inheriting from plain non-`@cbv` base classes/mixins is allowed).

**Usage sketch (multi-broker controller):**

```python
from faststream import Depends, Logger
from faststream.nats import NatsRouter
from faststream.rabbit import RabbitRouter
from faststream.redis import RedisRouter
from faststream_cbv import cbv

rabbit_router = RabbitRouter()
nats_router = NatsRouter()
redis_router = RedisRouter()


@cbv
class BridgeController:
    logger: Logger
    use_case: IOrderUseCase = Depends(get_order_use_case)

    @rabbit_router.subscriber("orders.create")
    @redis_router.publisher("orders:created")
    async def on_create(self, event: OrderEvent) -> ResultEvent:
        return await self.use_case.execute(event)

    @nats_router.subscriber("alerts.>")
    async def on_alert(self, event: AlertEvent) -> None:
        self.logger.warning("Alert: %s", event)
```

---

### `CBVRouter`, `Inlet`, `Outlet`

Deferred presentation router for decoupling runtime subscriber/publisher wiring (`prefetch_count`, `prefix`, `queue`, `exchange`) from controller classes. Works with bare `@cbv`:

- `Inlet(name="")` — logical subscriber channel; `inlet.bind(subscriber) -> InletBinding`.
- `Outlet(name="")` — logical publisher channel; `outlet.bind(publisher) -> OutletBinding`.
- `@router.subscriber(inlet, /, *, filter=None, parser=None, decoder=None, dependencies=())` — declares a route for `inlet` (defaults to `Always()`).
- `@router.publisher(outlet, /)` — attaches an `Outlet` to the decorated handler (stackable).
- `router.wire(inlet.bind(subscriber), /, *outlets, prefix="")` — wires all routes for `inlet` onto `subscriber` in declaration order. Raises `ConfigurationError` if a matched handler references an unbound `Outlet`.

---

## Filters (`MessageFilter`)

All filters inherit from `MessageFilter(ABC, Generic[MsgT_contra])` and implement `matches(self, message, /) -> bool | Awaitable[bool]`. Calling an instance (`await flt(msg)`) evaluates asynchronously so every filter passes directly to native FastStream `filter=`. Filters also support `with_prefix(prefix)` and compose via `&` (`And`), `|` (`Or`), and `~` (`Not`).

### Broker-agnostic filters (`faststream_cbv`)

| Filter | Signature | Role |
| --- | --- | --- |
| `MessageFilter` | `class MessageFilter(ABC, Generic[MsgT_contra])` | Abstract base class for custom and built-in filters (`matches`, `__call__`, `with_prefix`). |
| `Always` | `Always()` | Matches every message. |
| `Never` | `Never()` | Matches no message. |
| `Header` | `Header(name, /)` / `Header(name, predicate, /)` / `Header(name, value, /)` | Matches presence of `name` in `message.headers`, exact equality with `value`, or a predicate `(val) -> bool`. |
| `ContentType` | `ContentType(*types)` | Exact match on `message.content_type in types`. |
| `MatchedBy` | `MatchedBy(predicate, /)` | Wraps any sync or async callable `(message) -> bool` into a `MessageFilter`. |
| `Args` | `Args(*filters)` | Shared base for multi-argument combinators. |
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
| `ConfigurationError` | `FastStreamCBVError` | Custom `__init__` on a CBV controller, inheriting from another `@cbv` controller, or an unbound `Outlet` during `CBVRouter.wire(...)`. |
| `RegistrationError` | `FastStreamCBVError` | Invalid CBV handler method signature (for example, a method accepting no `self` parameter). |
