# SPEC - behavioral specification (faststream-cbv)

This document describes **what** the library must do from a user's perspective. It does not prescribe internal implementation.

## Purpose

The library provides a **declarative, typed Class-Based Views (CBV)** layer and **composable class-based message filters** for **FastStream 0.7+**. It separates presentation-layer controllers (`CBVRouter`, `@cbv`) from broker infrastructure (queues, exchanges, channels, prefetch counts, prefixes, `ack_policy`, dead-letter configuration), so controllers stay pure, broker-agnostic, and reusable across environments and tests while wiring happens exclusively at the composition root.

## Core principles

1. **Presentation is infrastructure-free (`CBVRouter`)** - a `CBVRouter` declares logical handler routes (`subscriber`, `publisher`) without referencing any concrete broker, queue, exchange, channel, prefetch count, or runtime prefix. All broker assembly stays in native FastStream code at the composition root.
2. **Immutable blueprint** - calling `CBVRouter.wire(...)` never mutates the `CBVRouter` or any `MessageFilter` stored on it. Prefix-aware filters produce bound copies via `with_prefix(prefix)`. The same `CBVRouter` may be wired repeatedly into different brokers, subscribers, or isolated tests with different prefixes.
3. **Per-message dependency injection (`@cbv`)** - class-level FastStream dependencies (`Depends`, `Context`, `Header`, `Path`, `Logger`, `ContextRepo`, and `Annotated[T, ...]` carrying `fast_depends` markers) are resolved by `fast_depends` on every incoming message. Each message receives a fresh controller instance; state is never shared across messages via `self`.
4. **Explicit, class-based filters (`MessageFilter`)** - all built-in message predicates are classes inheriting from `MessageFilter(ABC)`, composable with `&` (`And`), `|` (`Or`), and `~` (`Not`). There are no helper factory functions for filters.
5. **Sync and async** - both `async def` and synchronous `def` controller handler methods are supported identically. Both synchronous and asynchronous `MessageFilter` predicates (and plain callables wrapped via `MatchedBy` or operators) are supported seamlessly in every combinator.
6. **Zero global state** - wiring onto a `SubscriberUsecase` registers handlers directly on FastStream's native subscriber call chain without global registries, `WeakKeyDictionary`, monkey-patching FastStream classes, or mutating foreign attributes on FastStream objects.

## Class-Based View binding (`@cbv`)

- `@cbv(router)` is a class decorator returning the decorated class unchanged.
- `router` is either a `CBVRouter` or a native FastStream `Registrator` (`RabbitRouter`, `KafkaRouter`, `NatsRouter`, `RedisRouter`, `ConfluentRouter`, `MqttRouter`, or a `Broker`).
- **Field classification**:
  - `ClassVar[...]` annotations are ignored.
  - Attributes whose default value is a `fast_depends` `Dependant` (`Depends(...)`) or `CustomField` (`Context(...)`, `Header(...)`, `Path(...)`), or whose annotation is `Annotated[T, ...]` containing such a marker (including `faststream.Logger` and `faststream.ContextRepo`), are collected into a per-message DI factory as keyword-only parameters.
  - When both an `Annotated` marker and a default marker are present on the same attribute (for example `logger: Logger = Context()`), the marker is not duplicated in the synthetic signature, avoiding `fast_depends` duplicate-`CustomField` errors.
  - Plain annotated attributes without DI markers are left untouched on the class.
- **No custom `__init__`**: CBV controllers must declare all dependencies as class attributes. Defining a custom `__init__` raises `ConfigurationError`.
- **No `@cbv`-to-`@cbv` inheritance**: inheriting from a plain mixin/base class (without `@cbv`) is supported, but inheriting from another `@cbv`-decorated controller raises `ConfigurationError`.
- **Method wrapping**:
  - Every bound handler method must accept at least one parameter (`self`); otherwise `RegistrationError` is raised.
  - The first parameter (`self`) is bound to `Depends(di_factory)` with annotation `cls`. Subsequent positional parameters become `KEYWORD_ONLY`, while `fast_depends` still maps positional decoded message payloads onto the first non-dependency parameter.
  - Parameter and return type hints are resolved against the method's own module globals so `from __future__ import annotations` and Pydantic models work regardless of where the wrapper is constructed.
  - Handler metadata (`__name__`, `__qualname__`, `__doc__`, `__module__`, `__annotations__`) is preserved for FastStream logs and AsyncAPI schemas.
- **Native `Registrator` mode**: when `@cbv(native_router)` is applied to a FastStream `Registrator`, every handler registered on `native_router.subscribers` whose underlying callable or `HandlerCallWrapper` belongs to the decorated class is patched in place to use the CBV DI wrapper.

## Presentation router (`CBVRouter`)

- `CBVRouter()` creates an empty presentation router.
- `@router.subscriber` / `@router.subscriber(inlet=None, /, *, filter=None, parser=None, decoder=None, dependencies=())` registers a route entry on `router` and returns the decorated method unchanged.
  - Bare `@router.subscriber`, `@router.subscriber()`, and `@router.subscriber(filter=Always())` are equivalent — they match all messages (default catch-all).
- `@router.publisher` / `@router.publisher(outlet=None)` attaches a publisher declaration to the decorated method (works regardless of whether `@publisher` is stacked above or below `@subscriber`) and returns the method unchanged.
- Multiple `@router.subscriber(...)` or `@router.publisher(...)` decorators may be stacked on the same method.

## Wiring (`CBVRouter.wire`)

`cbv_router.wire(target, /, *publishers, prefix="")` attaches matching routes of `cbv_router` directly onto a FastStream `SubscriberUsecase` in declaration order (e.g., a RabbitMQ topic-exchange consumer). For native FastStream `Registrator`s (`RabbitRouter`, `KafkaRouter`, `Broker`, etc.), use `@cbv(native_router)` directly.

- **Multi-subscriber / multi-broker inputs via `Inlet`**:
  - Presentation may declare typed `Inlet()` markers (optionally `Inlet("main", default=True)`) and pass `inlet` positionally to `@router.subscriber(inlet, ...)`.
  - Wiring with a bare `SubscriberUsecase` attaches routes declared with `inlet=None`.
  - Wiring with `inlet.bind(subscriber)` (`InletBinding`) attaches routes declared for that `inlet` (plus `inlet=None` routes when `inlet.default=True`).
  - Publishers are validated and resolved only for handlers that match the target inlet of that `wire(...)` call.

- Prefix-aware filters (`RoutingKey`, `RoutingKeyPattern`, and combinators containing them) are bound via `with_prefix(prefix)` at wire time without mutating the original filter.
- Handlers are registered natively on `subscriber` in wiring and declaration order: FastStream evaluates each handler's filter in order, executes the first matching handler with its own `parser`, `decoder`, `dependencies`, and publishes its return value to all bound publishers (preserving native `reply_to`, `correlation_id`, middlewares, and AsyncAPI schemas). If no handler matches, FastStream natively raises `SubscriberNotFound`.
- Multiple `CBVRouter`s may be wired sequentially onto the same `subscriber` (e.g. `sync_router.wire(sub, prefix=...)` followed by `lifecycle_router.wire(sub, prefix=...)`).
- **Heterogeneous multi-broker publishing via `Outlet`**:
  - Presentation declares typed `Outlet()` markers (optionally `Outlet("acks", default=True)`) and decorates handlers with `@router.publisher(outlet)` (stackable for multiple brokers) or bare `@router.publisher` / `@router.publisher()`.
  - At the composition root, `wire(subscriber, *publishers, prefix=...)` accepts any combination of:
    - `outlet.bind(pub)` (`OutletBinding`) — binds `outlet` to a concrete `PublisherUsecase` from any broker (RabbitMQ, Kafka, Redis, NATS, etc.);
    - bare `PublisherUsecase` — acts as a default publisher for bare `@router.publisher` / `@router.publisher()` handlers.
  - Bare `@router.publisher` / `@router.publisher()` publishes to all bare `PublisherUsecase`s and all `Outlet(default=True)` bindings passed to `wire(...)`.
  - Handlers without `@router.publisher` never publish, even if default outlets or bare publishers are passed to `wire(...)`.
- Validation errors (all raise `ConfigurationError`):
  - A route declares `@router.publisher(outlet)` whose `outlet` was not bound in `wire(...)`.
  - A route declares bare `@router.publisher` / `@router.publisher()` when neither a bare `PublisherUsecase` nor an `Outlet(default=True)` binding was passed to `wire(...)`.

## Message filters

Every filter subclasses `MessageFilter(ABC, Generic[MsgT_contra])` and implements `matches(self, message, /) -> bool | Awaitable[bool]`. Calling an instance delegates to `matches`.

- **Core (broker-agnostic, exported from `faststream_cbv`)**:
  - `Header`, `ContentType`, `MatchedBy`, `Always`, `Never`, `And`, `Or`, `Either`, `Not`.
- **Broker-specific subpackages (optional extras, strictly typed against each broker's `StreamMessage` subclass without `getattr`)**:
  - `faststream_cbv.rabbit` (`faststream-cbv[rabbit]`): `RoutingKey`, `RoutingKeyPattern` (AMQP `*`/`#`, sep `.`), `RoutingKeyRegex`.
  - `faststream_cbv.nats` (`faststream-cbv[nats]`): `Subject`, `SubjectPattern` (NATS `*`/`>`, sep `.`), `SubjectRegex`.
  - `faststream_cbv.kafka` (`faststream-cbv[kafka]`): `Topic`, `TopicRegex`, `MessageKey` (supports single and batch `KafkaMessage`).
  - `faststream_cbv.confluent` (`faststream-cbv[confluent]`): `Topic`, `TopicRegex`, `MessageKey` (supports single and batch `KafkaMessage`).
  - `faststream_cbv.redis` (`faststream-cbv[redis]`): `Channel`, `ChannelPattern` (glob `*`/`?`/`[seq]`, sep `:`), `ChannelRegex`.
  - `faststream_cbv.mqtt` (`faststream-cbv[mqtt]`): `Topic`, `TopicPattern` (MQTT `+`/`#`, sep `/`), `TopicRegex`.
  - Importing a broker subpackage without its underlying driver installed raises an actionable `ImportError`.
- **Operators**:
  - `a & b` produces `And(a, b)` (supports plain sync/async callables on either side).
  - `a | b` produces `Or(a, b)` (supports plain sync/async callables on either side).
  - `~a` produces `Not(a)`.
- **Prefix binding (`with_prefix(prefix)`)**:
  - Prefix-aware broker filters (`RoutingKey`, `RoutingKeyPattern`, `Subject`, `SubjectPattern`, `Topic`, `TopicPattern`, `Channel`, `ChannelPattern`) prepend `prefix` separated by `separator` (trimming duplicate leading/trailing separators) when `prefix` is non-empty and `use_prefix=True`; otherwise they return `self`.
  - Combinators (`And`, `Or`, `Either`, `Not`) recursively apply `with_prefix(prefix)` to their children and return a new combinator instance.
  - Filters independent of prefix (`*Regex`, `MessageKey`, `Header`, `ContentType`, `MatchedBy`, `Always`, `Never`) return `self`.
- **Short-circuiting & async evaluation**:
  - `And` short-circuits on the first falsy result.
  - `Or` short-circuits on the first truthy result.
  - `Either` returns `True` if and only if **exactly one** child matches, short-circuiting as soon as a second child matches.
  - `Not` negates its child's result.
  - All combinators evaluate synchronously when all evaluated children return `bool`, and seamlessly transition to returning an awaitable when any child returns an awaitable.

## Edge cases (must be defined and tested)

- Empty filter arguments follow natural boolean identities: `And()` returns `True`, `Or()` returns `False`, `Either()` returns `False`, and `RoutingKey()` / `RoutingKeyPattern()` / `ContentType()` return `False`.
- `RoutingKey`, `RoutingKeyPattern`, and `RoutingKeyRegex` return `False` when `raw_message` or `raw_message.routing_key` is missing or `None`.
- `Header` distinguishes omitted `value` (existence check) from `value=None` (header present with value `None`), and supports callable predicates `(val) -> bool`.
- `ContentType` returns `False` when `message.content_type` is `None`.
- Wiring the same `CBVRouter` twice with different prefixes does not leak the first prefix into the second wiring.
- Wiring multiple `CBVRouter`s onto the same `SubscriberUsecase` delegates non-matching messages from earlier routers to later routers via FastStream's native filter chain.

## Non-goals

- No broker-specific queue/exchange/channel builders or `ConfigRef` / env-var loaders inside `faststream-cbv` (use native FastStream at the composition root).
- No recursive `CBVRouter.include(CBVRouter)` nesting tree (wire routers directly onto subscribers or use FastStream's native `include_router`).
- No dynamic inheritance from FastStream router classes (avoids `Registrator.config` attribute collision and PEP 681 typing limitations).
- Not thread-safe during wiring (wiring happens at startup before consuming messages).
