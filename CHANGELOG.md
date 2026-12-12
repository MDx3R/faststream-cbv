# Changelog

All notable changes to this project are documented in this file.

## [0.1.0] - 2026-12-12

First release: typed Class-Based Views (`@cbv`), deferred multi-broker routing (`CBVRouter`, `Inlet`, `Outlet`), and composable message filters for FastStream 0.7+.

- `@cbv` class decorator with per-message dependency injection (`Depends`, `Context`, `Header`, `Path`, `Logger`, `ContextRepo`, `Annotated[...]`, and unannotated attributes) across native FastStream brokers, routers, shared subscribers, and multi-broker controllers.
- `CBVRouter` with typed `Inlet` and `Outlet` channels and non-mutating `wire(...)` to separate controller declarations from runtime subscriber/publisher setup.
- Composable `MessageFilter` classes (`Always`, `Never`, `Header`, `ContentType`, `MatchedBy`, `And`, `Or`, `Either`, `Not`) with `&`, `|`, and `~` operators.
- Optional typed broker filter subpackages: `rabbit`, `nats`, `kafka`, `confluent`, `redis`, and `mqtt`.
- Strict typing (`py.typed`), Python 3.11–3.15, FastStream `>=0.7.0,<0.8.0`.
