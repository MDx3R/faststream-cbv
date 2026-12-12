# SPEC - behavioral specification (faststream-cbv)

This document describes **what** the library must do from a user's perspective. It does not prescribe internal implementation.

## Purpose

The library provides a **declarative, typed Class-Based Views (CBV)** decorator (`@cbv`) and **composable class-based message filters** (`MessageFilter` + typed broker subpackages) for **FastStream 0.7+**. It works directly with native FastStream brokers, routers, and subscribers — including multi-broker controllers — with zero extra router abstraction or global state.

## Core principles

1. **100% native FastStream** - handlers are declared using native FastStream decorators (`@router.subscriber(...)`, `@router.publisher(...)`, `@sub(filter=...)`) with full native typing for queues, exchanges, channels, topics, subjects, ack policies, middlewares, and AsyncAPI schemas.
2. **Per-message dependency injection (`@cbv`)** - class-level FastStream dependencies (`Depends`, `Context`, `Header`, `Path`, `Logger`, `ContextRepo`, `Annotated[T, ...]` carrying `fast_depends` markers, and unannotated `Dependant`/`CustomField` defaults) are resolved by `fast_depends` on every incoming message. Each message receives a fresh controller instance; state is never shared across messages via `self`.
3. **Multi-broker controllers** - bare `@cbv` inspects the decorated class for FastStream `HandlerCallWrapper` methods with attached subscribers, so a single controller class can consume from and publish to multiple brokers, routers, or subscribers simultaneously.
4. **Explicit, class-based filters (`MessageFilter`)** - all built-in message predicates are classes inheriting from `MessageFilter(ABC, Generic[MsgT_contra])`, composable with `&` (`And`), `|` (`Or`), and `~` (`Not`). Broker-specific filters live in optional subpackages (`faststream_cbv.rabbit`, `faststream_cbv.nats`, `faststream_cbv.kafka`, `faststream_cbv.confluent`, `faststream_cbv.redis`, `faststream_cbv.mqtt`) with exact FastStream message typing and zero `getattr`.
5. **Sync and async** - both `async def` and synchronous `def` controller handler methods are supported identically. `flt.matches(message)` evaluates synchronously when possible, while `await flt(message)` (`async def __call__`) makes every filter (including mixed sync/async combinators) directly compatible with FastStream's native `filter=`.
6. **Zero global state** - no global registries, `WeakKeyDictionary`, or monkey-patching of FastStream classes.

## Class-Based View binding (`@cbv`)

- `@cbv` is a bare class decorator returning the decorated class unchanged.
- Every attribute on `cls` (walking `__mro__`) that is a FastStream `HandlerCallWrapper` with at least one registered subscriber is bound via `DependencyBinder(cls).wrap(...)`. Non-subscriber helper methods are left untouched.
- **Field classification**:
  - `ClassVar[...]` annotations are ignored.
  - Attributes whose default value is a `fast_depends` `Dependant` (`Depends(...)`) or `CustomField` (`Context(...)`, `Header(...)`, `Path(...)`), or whose annotation is `Annotated[T, ...]` containing such a marker (including `faststream.Logger` and `faststream.ContextRepo`), are collected into a per-message DI signature as keyword-only parameters (whether annotated or unannotated).
  - When both an `Annotated` marker and a default marker are present on the same attribute (for example `logger: Logger = Context()`), the marker is not duplicated in the synthetic signature, avoiding `fast_depends` duplicate-`CustomField` errors.
  - Plain attributes without DI markers are left untouched on the class.
- **No custom `__init__`**: CBV controllers must declare all dependencies as class attributes. Defining a custom `__init__` raises `ConfigurationError`.
- **No `@cbv`-to-`@cbv` inheritance**: inheriting from a plain mixin/base class (without `@cbv`) is supported, but inheriting from another `@cbv`-decorated controller raises `ConfigurationError`.
- **Method wrapping**:
  - Every bound handler method must accept at least one parameter (`self`); otherwise `RegistrationError` is raised.
  - The first parameter (`self`) is bound to `Depends(cls)` with annotation `cls`. Subsequent positional parameters become `KEYWORD_ONLY`, while `fast_depends` still maps positional decoded message payloads onto the first non-dependency parameter.
  - Handler metadata (`__name__`, `__qualname__`, `__doc__`, `__module__`, `__annotations__`) is preserved for FastStream logs and AsyncAPI schemas.

## Deferred presentation router (`CBVRouter`, `Inlet`, `Outlet`)

- `CBVRouter()` creates an empty presentation router for decoupling runtime subscriber/publisher configuration (such as `prefetch_count`, `queue`, `exchange`, `prefix`) from controller classes.
- `Inlet(name="")` and `Outlet(name="")` declare typed logical subscriber and publisher channels.
- `@router.subscriber(inlet, /, *, filter=None, parser=None, decoder=None, dependencies=())` declares a route bound to `inlet` (default filter `Always()`), marks the method for bare `@cbv`, and returns the method unchanged.
- `@router.publisher(outlet, /)` attaches an `Outlet` declaration to the decorated method (stackable above or below `@router.subscriber(...)`) and returns the method unchanged.
- `router.wire(inlet.bind(subscriber), /, *outlet_bindings, prefix="")` attaches all routes matching `inlet` directly onto `subscriber` in declaration order without mutating `router` or its filters:
  - Prefix-aware filters are bound via `with_prefix(prefix)`.
  - Required `Outlet`s are resolved only for handlers matching `inlet`; any unbound `Outlet` raises `ConfigurationError`.

## Message filters

Every filter subclasses `MessageFilter(ABC, Generic[MsgT_contra])` and implements `matches(self, message, /) -> bool | Awaitable[bool]`. Calling an instance (`await flt(msg)`) evaluates asynchronously so every filter — including mixed sync/async combinators — passes directly to native FastStream `filter=` without threadpool overhead or mypy casts.

- **Core (broker-agnostic, exported from `faststream_cbv`)**:
  - `Header`, `ContentType`, `MatchedBy`, `Always`, `Never`, `Args`, `And`, `Or`, `Either`, `Not`.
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
  - Prefix-aware broker filters (`RoutingKey`, `RoutingKeyPattern`, `Subject`, `SubjectPattern`, `Topic`, `TopicPattern`, `Channel`, `ChannelPattern`) prepend `prefix` separated by `separator` (trimming leading/trailing separators; empty trimmed prefix returns `self`) when `use_prefix=True`; otherwise they return `self`.
  - Combinators (`And`, `Or`, `Either`, `Not`) recursively apply `with_prefix(prefix)` to their children and return a new combinator instance.
  - Filters independent of prefix (`*Regex`, `MessageKey`, `Header`, `ContentType`, `MatchedBy`, `Always`, `Never`) return `self`.
- **Short-circuiting & async evaluation**:
  - `And` short-circuits on the first falsy result.
  - `Or` short-circuits on the first truthy result.
  - `Either` returns `True` if and only if **exactly one** child matches, short-circuiting as soon as a second child matches.
  - `Not` negates its child's result.
  - All combinators evaluate synchronously when all evaluated children return `bool`, and seamlessly transition to returning an awaitable when any child returns an awaitable.

## Edge cases (must be defined and tested)

- Empty filter arguments follow natural boolean identities: `And()` returns `True`, `Or()` returns `False`, `Either()` returns `False`, and `RoutingKey()` / `RoutingKeyPattern()` / `ContentType()` / `Subject()` / `SubjectPattern()` / `TopicPattern()` return `False`.
- `RoutingKey`, `RoutingKeyPattern`, and `RoutingKeyRegex` return `False` when `raw_message.routing_key` is `None`.
- `Header` distinguishes omitted `value` (existence check) from `value=None` (header present with value `None`), and supports callable predicates `(val) -> bool`.
- `ContentType` returns `False` when `message.content_type` is `None`.
- Defining a custom `__init__` or inheriting from another `@cbv` controller raises `ConfigurationError`.
- Binding a handler method with no `self` parameter raises `RegistrationError`.

## Non-goals

- No custom router abstraction duplicating FastStream's broker APIs.
- No dynamic inheritance from FastStream router classes.
