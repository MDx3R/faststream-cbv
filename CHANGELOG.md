# Changelog

All notable changes to this project are documented in this file.

## [0.1.0] - 2026-12-12

First release: typed Class-Based Views (`@cbv`), deferred multi-broker routing (`CBVRouter`, `Inlet`, `Outlet`), and composable class-based message filters for FastStream 0.7+.

- Bare `@cbv` class decorator with per-message `fast_depends` dependency injection (`Depends`, `Context`, `Header`, `Path`, `Logger`, `ContextRepo`, `Annotated[...]`, and unannotated `Depends` / `Context` attributes). Works directly on native FastStream brokers, routers, shared subscribers, and `CBVRouter` — including multi-broker controllers in a single class.
- Rejects custom `__init__` and `@cbv`-to-`@cbv` inheritance with `ConfigurationError`, while allowing plain non-`@cbv` mixins; rejects handlers without `self` with `RegistrationError`.
- Deferred presentation router (`CBVRouter`) with typed `Inlet` / `InletBinding` and `Outlet` / `OutletBinding` channels, `CBVHandler` wrapper, and non-mutating `wire(inlet.bind(subscriber), *outlets, prefix=...)` for decoupling runtime subscriber/publisher settings from controller classes.
- Broker-agnostic composable `MessageFilter` hierarchy (`Always`, `Never`, `Header`, `ContentType`, `MatchedBy`, `Args`, `And`, `Or`, `Either`, `Not`) with `&`, `|`, `~` operators, short-circuiting sync/async evaluation, `with_prefix()`, and `async def __call__` directly compatible with FastStream `filter=`.
- Six optional, strictly typed broker filter subpackages with `find_spec` import guards and zero `getattr`:
  - `faststream_cbv.rabbit` (`RoutingKey`, `RoutingKeyPattern`, `RoutingKeyRegex`)
  - `faststream_cbv.nats` (`Subject`, `SubjectPattern`, `SubjectRegex`)
  - `faststream_cbv.kafka` (`Topic`, `TopicRegex`, `MessageKey`)
  - `faststream_cbv.confluent` (`Topic`, `TopicRegex`, `MessageKey`)
  - `faststream_cbv.redis` (`Channel`, `ChannelPattern`, `ChannelRegex`)
  - `faststream_cbv.mqtt` (`Topic`, `TopicPattern`, `TopicRegex`)
- Strict typing (`py.typed`, `mypy --strict`), Python 3.11–3.15, FastStream `>=0.7.0,<0.8.0` (`mqtt` extra `>=0.7.9,<0.8.0`).
