"""Unit tests for faststream_cbv.rabbit filters."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

from faststream_cbv import Either, Header
from faststream_cbv.rabbit import RoutingKey, RoutingKeyPattern, RoutingKeyRegex


def _msg(routing_key: str | None, *, headers: dict[str, Any] | None = None) -> Any:
    return cast(
        "Any",
        SimpleNamespace(
            raw_message=SimpleNamespace(routing_key=routing_key),
            headers=headers if headers is not None else {},
        ),
    )


class TestRabbitRoutingKey:
    def test_matches_exact_keys_and_prefix(self) -> None:
        # Arrange
        base = RoutingKey("create_requested", "update_requested")
        no_prefix = RoutingKey("global.event", use_prefix=False)

        # Act
        prefixed = base.with_prefix("svc.sync.")

        # Assert
        assert base(_msg("create_requested")) is True
        assert base(_msg("delete_requested")) is False
        assert base(_msg(None)) is False
        assert base.with_prefix("") is base
        assert prefixed(_msg("svc.sync.create_requested")) is True
        assert prefixed(_msg("create_requested")) is False
        assert no_prefix.with_prefix("svc") is no_prefix
        assert RoutingKey()(_msg("a")) is False
        assert repr(RoutingKey("a", "b")) == "RoutingKey('a', 'b')"

    def test_combines_with_generic_filters_and_propagates_prefix(self) -> None:
        # Arrange
        msg = _msg("svc.create", headers={"x-source": "svc"})
        and_flt = (RoutingKey("create") & Header("x-source", "svc")).with_prefix("svc")
        either_flt = Either(
            RoutingKey("create"), Header("x-source", "other")
        ).with_prefix("svc")

        # Act & Assert
        assert and_flt(msg) is True
        assert either_flt(msg) is True


class TestRabbitRoutingKeyPattern:
    def test_star_and_hash_wildcards_and_prefix(self) -> None:
        # Arrange
        star = RoutingKeyPattern("orders.*.created")
        trailing = RoutingKeyPattern("events.#")
        middle = RoutingKeyPattern("a.#.z")
        leading = RoutingKeyPattern("#.z")
        no_prefix = RoutingKeyPattern("legacy.#", use_prefix=False)

        # Act
        prefixed = RoutingKeyPattern("*.requested").with_prefix("svc")

        # Assert
        assert star(_msg("orders.eu.created")) is True
        assert star(_msg("orders.eu.v2.created")) is False
        assert star(_msg(None)) is False
        assert trailing(_msg("events")) is True
        assert trailing(_msg("events.a.b")) is True
        assert middle(_msg("a.z")) is True
        assert middle(_msg("a.b.c.z")) is True
        assert middle(_msg("a.b.y")) is False
        assert leading(_msg("z")) is True
        assert leading(_msg("a.b.z")) is True
        assert prefixed(_msg("svc.create.requested")) is True
        assert prefixed.with_prefix("") is prefixed
        assert no_prefix.with_prefix("svc") is no_prefix
        assert RoutingKeyPattern()(_msg("a")) is False
        assert repr(star) == "RoutingKeyPattern('orders.*.created')"


class TestRabbitRoutingKeyRegex:
    def test_matches_string_and_compiled_pattern(self) -> None:
        # Arrange
        by_str = RoutingKeyRegex(r"^orders\.v\d+\.created$")
        by_compiled = RoutingKeyRegex(re.compile(r"sync"))

        # Act & Assert
        assert by_str(_msg("orders.v12.created")) is True
        assert by_str(_msg("orders.vX.created")) is False
        assert by_str(_msg(None)) is False
        assert by_compiled(_msg("svc.sync.ok")) is True
        assert by_compiled.with_prefix("ignored") is by_compiled
        assert repr(by_compiled) == "RoutingKeyRegex('sync')"
