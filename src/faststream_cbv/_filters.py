"""Composable class-based message filters for FastStream subscribers."""

from __future__ import annotations

import inspect
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Generic, cast, overload

from typing_extensions import TypeVar


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from typing import Self, TypeAlias

    from faststream.message import StreamMessage

    HeaderPredicate: TypeAlias = Callable[[object], bool]


MsgT_contra = TypeVar(
    "MsgT_contra",
    bound="StreamMessage[Any]",
    default="StreamMessage[Any]",
    contravariant=True,
)
WrapMsgT = TypeVar(
    "WrapMsgT",
    bound="StreamMessage[Any]",
    default="StreamMessage[Any]",
)

if TYPE_CHECKING:
    SyncFilter: TypeAlias = Callable[[MsgT_contra], bool]
    AsyncFilter: TypeAlias = Callable[[MsgT_contra], Awaitable[bool]]
    Filter: TypeAlias = SyncFilter[MsgT_contra] | AsyncFilter[MsgT_contra]


class _MissingSentinel:
    """Sentinel distinguishing an omitted value from ``None``."""

    def __repr__(self) -> str:
        return "<MISSING>"


_MISSING = _MissingSentinel()


class MessageFilter(ABC, Generic[MsgT_contra]):
    """Abstract base class for composable FastStream message filters.

    Implement :meth:`matches` to add a custom filter. Built-in filters already
    satisfy this contract. Combine filters with ``&`` (:class:`And`), ``|``
    (:class:`Or`), and ``~`` (:class:`Not`).

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import ContentType, Header
        >>> flt = Header("x-env", "prod") & ContentType("application/json")
        >>> msg = SimpleNamespace(
        ...     headers={"x-env": "prod"},
        ...     content_type="application/json",
        ... )
        >>> flt.matches(msg)
        True
    """

    @abstractmethod
    def matches(self, message: MsgT_contra, /) -> bool | Awaitable[bool]:
        """Return whether `message` satisfies this filter."""

    async def __call__(self, message: MsgT_contra, /) -> bool:
        """Evaluate this filter asynchronously for FastStream ``filter=``."""
        result = self.matches(message)
        if inspect.isawaitable(result):
            return bool(await result)

        return bool(result)

    def with_prefix(self, prefix: str, /) -> Self:
        """Return a copy of this filter bound to `prefix`.

        Filters that do not depend on a prefix return ``self``.

        Args:
            prefix: Key/subject/topic prefix supplied at wire time.

        Returns:
            A prefix-bound filter, or ``self`` when prefix does not apply.
        """
        del prefix
        return self

    def __and__(self, other: MessageFilter[Any] | Filter[Any]) -> And[Any]:
        """Return a filter that requires both sides to match.

        A plain callable `other` is wrapped via :meth:`MatchedBy.wrap`.

        Args:
            other: :class:`MessageFilter` or sync/async predicate callable.

        Returns:
            An :class:`And` filter.

        Examples:
            >>> from types import SimpleNamespace
            >>> from faststream_cbv import ContentType, Header
            >>> flt = Header("x", "1") & ContentType("application/json")
            >>> flt
            And(Header('x', '1'), ContentType('application/json'))
            >>> msg = SimpleNamespace(
            ...     headers={"x": "1"},
            ...     content_type="application/json",
            ... )
            >>> flt.matches(msg)
            True
        """
        return And(self, MatchedBy.wrap(other))

    def __rand__(self, other: MessageFilter[Any] | Filter[Any]) -> And[Any]:
        """Return a filter that requires both sides to match.

        Used when the left operand is a plain callable. A :class:`MessageFilter`
        on the left is handled by :meth:`__and__`.

        Args:
            other: Plain sync/async predicate callable.

        Returns:
            An :class:`And` filter, or ``NotImplemented`` when `other` is
            already a :class:`MessageFilter`.
        """
        if not isinstance(other, MessageFilter):
            return And(MatchedBy(other), self)

        return NotImplemented

    def __or__(self, other: MessageFilter[Any] | Filter[Any]) -> Or[Any]:
        """Return a filter that matches when either side matches.

        A plain callable `other` is wrapped via :meth:`MatchedBy.wrap`.

        Args:
            other: :class:`MessageFilter` or sync/async predicate callable.

        Returns:
            An :class:`Or` filter.

        Examples:
            >>> from types import SimpleNamespace
            >>> from faststream_cbv import Header
            >>> flt = Header("x", "1") | Header("x", "2")
            >>> flt.matches(SimpleNamespace(headers={"x": "2"}))
            True
        """
        return Or(self, MatchedBy.wrap(other))

    def __ror__(self, other: MessageFilter[Any] | Filter[Any]) -> Or[Any]:
        """Return a filter that matches when either side matches.

        Used when the left operand is a plain callable. A :class:`MessageFilter`
        on the left is handled by :meth:`__or__`.

        Args:
            other: Plain sync/async predicate callable.

        Returns:
            An :class:`Or` filter, or ``NotImplemented`` when `other` is
            already a :class:`MessageFilter`.
        """
        if not isinstance(other, MessageFilter):
            return Or(MatchedBy(other), self)

        return NotImplemented

    def __invert__(self) -> Not[MsgT_contra]:
        """Return a filter that matches when this filter does not.

        Returns:
            A :class:`Not` filter.

        Examples:
            >>> from types import SimpleNamespace
            >>> from faststream_cbv import Header
            >>> flt = ~Header("x-dry-run", "true")
            >>> flt.matches(SimpleNamespace(headers={}))
            True
        """
        return Not(self)


class Header(MessageFilter):
    """Matches a message header by presence, predicate, or exact value.

    Args:
        name: Header name in ``message.headers``.
        value: Optional predicate ``(val) -> bool`` or expected value. When
            omitted, only presence of `name` is checked.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import Header
        >>> msg = SimpleNamespace(headers={"x-source": "svc", "x-retry": 3})
        >>> Header("x-source").matches(msg)
        True
        >>> Header("x-source", "svc").matches(msg)
        True
        >>> Header("x-retry", lambda v: isinstance(v, int) and v >= 3).matches(msg)
        True
        >>> Header("x-source", "other").matches(msg)
        False
    """

    @overload
    def __init__(self, name: str, /) -> None: ...

    @overload
    def __init__(self, name: str, predicate: HeaderPredicate, /) -> None: ...

    @overload
    def __init__(self, name: str, value: object, /) -> None: ...

    def __init__(self, name: str, value: object = _MISSING, /) -> None:
        self._name = name
        self._value = value

    def matches(self, message: StreamMessage[Any], /) -> bool:
        if self._name not in message.headers:
            return False

        if isinstance(self._value, _MissingSentinel):
            return True

        actual = message.headers[self._name]
        if callable(self._value):
            return bool(self._value(actual))

        return bool(actual == self._value)

    def __repr__(self) -> str:
        if isinstance(self._value, _MissingSentinel):
            return f"Header({self._name!r})"

        return f"Header({self._name!r}, {self._value!r})"


class ContentType(MessageFilter):
    """Matches ``message.content_type`` against one or more MIME types.

    Args:
        *types: Allowed MIME content-type strings. Empty matches nothing.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import ContentType
        >>> msg = SimpleNamespace(content_type="application/json")
        >>> ContentType("application/json").matches(msg)
        True
        >>> ContentType("text/plain").matches(msg)
        False
    """

    def __init__(self, *types: str) -> None:
        self._types = types
        self._allowed = frozenset(types)

    def matches(self, message: StreamMessage[Any], /) -> bool:
        return (
            message.content_type is not None and message.content_type in self._allowed
        )

    def __repr__(self) -> str:
        args = ", ".join(repr(t) for t in self._types)
        return f"ContentType({args})"


class MatchedBy(MessageFilter[MsgT_contra]):
    """Adapts any sync or async predicate ``(message) -> bool`` into a filter.

    Args:
        predicate: Callable accepting a ``StreamMessage`` and returning a bool
            or an awaitable bool.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import MatchedBy
        >>> has_body = MatchedBy(lambda m: bool(m.body))
        >>> has_body.matches(SimpleNamespace(body=b"ok"))
        True
    """

    def __init__(self, predicate: Filter[MsgT_contra], /) -> None:
        self._predicate = predicate

    @classmethod
    def wrap(
        cls: type[MatchedBy[Any]],
        flt: MessageFilter[WrapMsgT] | Filter[WrapMsgT],
        /,
    ) -> MessageFilter[WrapMsgT]:
        """Return `flt` unchanged if already a :class:`MessageFilter`, else wrap it."""
        if isinstance(flt, MessageFilter):
            return cast("MessageFilter[WrapMsgT]", flt)

        return MatchedBy(flt)

    def matches(self, message: MsgT_contra, /) -> bool | Awaitable[bool]:
        return self._predicate(message)

    def __repr__(self) -> str:
        name = getattr(self._predicate, "__name__", repr(self._predicate))
        return f"MatchedBy({name})"


class Args(MessageFilter[MsgT_contra]):
    """Shared constructor for :class:`And`, :class:`Or`, and :class:`Either`.

    Args:
        *filters: :class:`MessageFilter` instances or plain sync/async
            predicate callables.
    """

    def __init__(
        self, /, *filters: MessageFilter[MsgT_contra] | Filter[MsgT_contra]
    ) -> None:
        self._filters: tuple[MessageFilter[MsgT_contra], ...] = tuple(
            MatchedBy.wrap(f) for f in filters
        )

    def with_prefix(self, prefix: str, /) -> Self:
        return type(self)(*(f.with_prefix(prefix) for f in self._filters))

    def __repr__(self) -> str:
        inner = ", ".join(repr(f) for f in self._filters)
        return f"{type(self).__name__}({inner})"


class And(Args[MsgT_contra]):
    """Matches when every child filter matches (short-circuiting).

    Supports both synchronous and asynchronous child filters. ``And()`` with no
    children returns ``True``.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import And, ContentType, Header
        >>> msg = SimpleNamespace(
        ...     headers={"x": "1"},
        ...     content_type="application/json",
        ... )
        >>> And(Header("x", "1"), ContentType("application/json")).matches(msg)
        True
    """

    def matches(self, message: MsgT_contra, /) -> bool | Awaitable[bool]:
        for index, flt in enumerate(self._filters):
            result = flt.matches(message)
            if inspect.isawaitable(result):
                return self._matches_async(result, index + 1, message)

            if not result:
                return False

        return True

    async def _matches_async(
        self,
        first: Awaitable[bool],
        next_index: int,
        message: MsgT_contra,
    ) -> bool:
        if not bool(await first):
            return False

        for flt in self._filters[next_index:]:
            result = flt.matches(message)
            matched = (
                bool(await result) if inspect.isawaitable(result) else bool(result)
            )
            if not matched:
                return False

        return True


class Or(Args[MsgT_contra]):
    """Matches when at least one child filter matches (short-circuiting).

    Supports both synchronous and asynchronous child filters. ``Or()`` with no
    children returns ``False``.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import Header, Or
        >>> msg = SimpleNamespace(headers={"x": "b"})
        >>> Or(Header("x", "a"), Header("x", "b")).matches(msg)
        True
    """

    def matches(self, message: MsgT_contra, /) -> bool | Awaitable[bool]:
        for index, flt in enumerate(self._filters):
            result = flt.matches(message)
            if inspect.isawaitable(result):
                return self._matches_async(result, index + 1, message)

            if result:
                return True

        return False

    async def _matches_async(
        self,
        first: Awaitable[bool],
        next_index: int,
        message: MsgT_contra,
    ) -> bool:
        if bool(await first):
            return True

        for flt in self._filters[next_index:]:
            result = flt.matches(message)
            matched = (
                bool(await result) if inspect.isawaitable(result) else bool(result)
            )
            if matched:
                return True

        return False


class Either(Args[MsgT_contra]):
    """Matches when **exactly one** child filter matches (XOR).

    Supports both synchronous and asynchronous child filters. ``Either()`` with
    no children returns ``False``.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import ContentType, Either, Header
        >>> msg = SimpleNamespace(
        ...     headers={"x": "1"},
        ...     content_type="application/json",
        ... )
        >>> Either(Header("x", "1"), ContentType("application/json")).matches(msg)
        False
        >>> Either(Header("x", "1"), ContentType("text/plain")).matches(msg)
        True
    """

    def matches(self, message: MsgT_contra, /) -> bool | Awaitable[bool]:
        matched_count = 0
        for index, flt in enumerate(self._filters):
            result = flt.matches(message)
            if inspect.isawaitable(result):
                return self._matches_async(result, matched_count, index + 1, message)

            if result:
                matched_count += 1

            if matched_count > 1:
                return False

        return matched_count == 1

    async def _matches_async(
        self,
        first: Awaitable[bool],
        matched_count: int,
        next_index: int,
        message: MsgT_contra,
    ) -> bool:
        if bool(await first):
            matched_count += 1
            if matched_count > 1:
                return False

        for flt in self._filters[next_index:]:
            result = flt.matches(message)
            matched = (
                bool(await result) if inspect.isawaitable(result) else bool(result)
            )
            if matched:
                matched_count += 1

            if matched_count > 1:
                return False

        return matched_count == 1


class Not(MessageFilter[MsgT_contra]):
    """Matches when the wrapped filter does not match.

    Supports both synchronous and asynchronous child filters. ``~flt`` builds a
    :class:`Not`.

    Args:
        flt: :class:`MessageFilter` or plain sync/async predicate callable.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import Header, Not
        >>> msg = SimpleNamespace(headers={"x": "b"})
        >>> Not(Header("x", "a")).matches(msg)
        True
    """

    def __init__(
        self, flt: MessageFilter[MsgT_contra] | Filter[MsgT_contra], /
    ) -> None:
        self._filter: MessageFilter[MsgT_contra] = MatchedBy.wrap(flt)

    def with_prefix(self, prefix: str, /) -> Not[MsgT_contra]:
        return Not(self._filter.with_prefix(prefix))

    def matches(self, message: MsgT_contra, /) -> bool | Awaitable[bool]:
        result = self._filter.matches(message)
        if inspect.isawaitable(result):
            return self._matches_async(result)

        return not result

    async def _matches_async(self, awaited: Awaitable[bool]) -> bool:
        return not bool(await awaited)

    def __repr__(self) -> str:
        return f"Not({self._filter!r})"


class Always(MessageFilter):
    """Filter that matches every message.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import Always
        >>> flt = Always()
        >>> flt.matches(SimpleNamespace())
        True
        >>> flt
        Always()
    """

    def matches(self, message: StreamMessage[Any], /) -> bool:
        del message
        return True

    def __repr__(self) -> str:
        return "Always()"


class Never(MessageFilter):
    """Filter that never matches any message.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv import Never
        >>> flt = Never()
        >>> flt.matches(SimpleNamespace())
        False
        >>> flt
        Never()
    """

    def matches(self, message: StreamMessage[Any], /) -> bool:
        del message
        return False

    def __repr__(self) -> str:
        return "Never()"
