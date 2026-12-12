"""Unit tests for broker-agnostic faststream_cbv._filters."""

from __future__ import annotations

import inspect
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

from faststream import StreamMessage

from faststream_cbv import (
    Always,
    And,
    ContentType,
    Either,
    Header,
    Inlet,
    MatchedBy,
    Never,
    Not,
    Or,
    Outlet,
)
from faststream_cbv._filters import _MISSING  # pyright: ignore[reportPrivateUsage]


if TYPE_CHECKING:
    from collections.abc import Awaitable, Mapping


def _msg(
    *,
    headers: Mapping[str, Any] | None = None,
    content_type: str | None = None,
    body: bytes = b"",
) -> Any:
    return cast(
        "Any",
        SimpleNamespace(
            headers=headers if headers is not None else {},
            content_type=content_type,
            body=body,
        ),
    )


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------


class TestHeader:
    def test_matches_presence_exact_none_and_predicate(self) -> None:
        # Arrange
        presence = Header("x-source")
        exact = Header("x-source", "svc")
        exact_none = Header("x-empty", None)
        pred = Header("x-retry", lambda v: isinstance(v, int) and v >= 3)

        # Act & Assert
        assert presence(_msg(headers={"x-source": "svc"})) is True
        assert presence(_msg(headers={})) is False
        assert exact(_msg(headers={"x-source": "svc"})) is True
        assert exact(_msg(headers={"x-source": "other"})) is False
        assert exact_none(_msg(headers={"x-empty": None})) is True
        assert exact_none(_msg(headers={"x-empty": "val"})) is False
        assert pred(_msg(headers={"x-retry": 3})) is True
        assert pred(_msg(headers={"x-retry": 1})) is False

    def test_repr(self) -> None:
        assert repr(Header("x-source")) == "Header('x-source')"
        assert repr(Header("x-source", "svc")) == "Header('x-source', 'svc')"


# ---------------------------------------------------------------------------
# ContentType
# ---------------------------------------------------------------------------


class TestContentType:
    def test_matches_allowed_types(self) -> None:
        # Arrange
        flt = ContentType("application/json", "application/msgpack")

        # Act & Assert
        assert flt(_msg(content_type="application/json")) is True
        assert flt(_msg(content_type="text/plain")) is False
        assert flt(_msg(content_type=None)) is False
        assert repr(flt) == "ContentType('application/json', 'application/msgpack')"


# ---------------------------------------------------------------------------
# MatchedBy
# ---------------------------------------------------------------------------


class TestMatchedBy:
    def test_wraps_predicate(self) -> None:
        # Arrange
        def has_body(msg: Any) -> bool:
            return bool(msg.body)

        flt = MatchedBy(has_body)

        # Act & Assert
        assert flt(_msg(body=b"1")) is True
        assert flt(_msg(body=b"")) is False
        assert repr(flt) == "MatchedBy(has_body)"


# ---------------------------------------------------------------------------
# Combinators & Operators
# ---------------------------------------------------------------------------


class TestFilterCombinators:
    def test_and_or_not_either(self) -> None:
        # Arrange
        msg = _msg(headers={"x-source": "svc"}, content_type="application/json")
        and_flt = Header("x-source", "svc") & ContentType("application/json")
        or_flt = Header("x-source", "other") | ContentType("application/json")
        not_flt = ~Header("x-source", "other")
        either_both = Either(Header("x-source", "svc"), ContentType("application/json"))
        either_one = Either(Header("x-source", "svc"), ContentType("text/plain"))
        either_none = Either(Header("x-source", "other"), ContentType("text/plain"))

        # Act & Assert
        assert and_flt(msg) is True
        assert or_flt(msg) is True
        assert not_flt(msg) is True
        assert either_both(msg) is False
        assert either_one(msg) is True
        assert either_none(msg) is False

    def test_plain_callables_on_left_and_right_of_operators(self) -> None:
        # Arrange
        def and_func(m: StreamMessage[Any]) -> bool:
            return m.headers.get("x-source") == "svc"

        def or_func(_: StreamMessage[Any]) -> bool:
            return False

        msg = _msg(headers={"x-source": "svc"}, content_type="application/json")
        left_and = and_func & ContentType("application/json")
        left_or = or_func | ContentType("application/json")

        # Act & Assert
        assert left_and(msg) is True
        assert left_or(msg) is True

    def test_combinator_reprs(self) -> None:
        h = Header("a")
        assert repr(And(h)).startswith("And(")
        assert repr(Or(h)).startswith("Or(")
        assert repr(Either(h)).startswith("Either(")
        assert repr(Not(h)).startswith("Not(")
        assert repr(Not(h).with_prefix("svc")) == "Not(Header('a'))"
        assert h.__rand__(h) is NotImplemented
        assert h.__ror__(h) is NotImplemented
        assert repr(_MISSING) == "<MISSING>"


# ---------------------------------------------------------------------------
# Async Filters
# ---------------------------------------------------------------------------


class TestAsyncFilters:
    async def test_async_combinators_and_short_circuiting(self) -> None:
        # Arrange
        async def async_true(_msg_obj: Any) -> bool:
            return True

        async def async_false(_msg_obj: Any) -> bool:
            return False

        async def resolve(result: bool | Awaitable[bool]) -> bool:
            assert inspect.isawaitable(result)
            return await result

        msg = _msg(headers={"x": "a"})

        # Act
        and_ok = await resolve(And(Header("x", "a"), async_true)(msg))
        and_async_first_ok = await resolve(And(async_true, Header("x", "a"))(msg))
        and_first_fail = await resolve(And(async_false, Header("x", "a"))(msg))
        and_tail_fail = await resolve(And(async_true, async_false)(msg))
        or_tail_ok = await resolve(Or(async_false, async_true)(msg))
        or_first_ok = await resolve(Or(async_true, async_false)(msg))
        or_fail = await resolve(Or(async_false, Header("x", "b"))(msg))
        either_one = await resolve(Either(async_true, Header("x", "b"))(msg))
        either_false_first = await resolve(Either(async_false, Header("x", "a"))(msg))
        either_two_mixed = await resolve(Either(Header("x", "a"), async_true)(msg))
        either_two_async = await resolve(Either(async_true, async_true)(msg))
        not_true = await resolve(Not(async_true)(msg))
        not_false = await resolve(Not(async_false)(msg))

        # Assert
        assert and_ok is True
        assert and_async_first_ok is True
        assert and_first_fail is False
        assert and_tail_fail is False
        assert or_tail_ok is True
        assert or_first_ok is True
        assert or_fail is False
        assert either_one is True
        assert either_false_first is True
        assert either_two_mixed is False
        assert either_two_async is False
        assert not_true is False
        assert not_false is True


# ---------------------------------------------------------------------------
# Empty Filters
# ---------------------------------------------------------------------------


class TestEmptyFilters:
    def test_empty_filters_follow_boolean_identities(self) -> None:
        msg = _msg(content_type="application/json")

        assert And()(msg) is True
        assert Or()(msg) is False
        assert Either()(msg) is False
        assert ContentType()(msg) is False


# ---------------------------------------------------------------------------
# Always & Never
# ---------------------------------------------------------------------------


class TestAlwaysAndNever:
    def test_always_and_never_match_repr_prefix_and_composition(self) -> None:
        # Arrange
        always = Always()
        never = Never()
        msg = _msg()

        # Act & Assert
        assert always(msg) is True
        assert never(msg) is False
        assert always.with_prefix("svc") is always
        assert never.with_prefix("svc") is never
        assert repr(always) == "Always()"
        assert repr(never) == "Never()"
        assert (~always)(msg) is False
        assert (~never)(msg) is True
        assert (always & never)(msg) is False
        assert (always | never)(msg) is True

    def test_inlet_and_outlet_reprs(self) -> None:
        assert repr(Inlet()) == "Inlet()"
        assert repr(Inlet(default=True)) == "Inlet(default=True)"
        assert repr(Outlet()) == "Outlet()"
        assert repr(Outlet(default=True)) == "Outlet(default=True)"
