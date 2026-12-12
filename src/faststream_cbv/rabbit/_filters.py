"""RabbitMQ (AMQP) message filters."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from faststream.rabbit.message import RabbitMessage

from faststream_cbv._filters import MessageFilter


if TYPE_CHECKING:
    from collections.abc import Sequence


class RoutingKey(MessageFilter[RabbitMessage]):
    """Matches ``message.raw_message.routing_key`` against exact AMQP keys.

    Args:
        *keys: Exact routing keys to match. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Delimiter between prefix and key.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.rabbit import RoutingKey
        >>> flt = RoutingKey("create_requested", "update_requested")
        >>> msg = SimpleNamespace(
        ...     raw_message=SimpleNamespace(routing_key="create_requested")
        ... )
        >>> flt.matches(msg)
        True
        >>> flt.with_prefix("svc").matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(routing_key="svc.create_requested")
        ...     )
        ... )
        True
    """

    def __init__(
        self,
        *keys: str,
        use_prefix: bool = True,
        separator: str = ".",
    ) -> None:
        self._keys = keys
        self._allowed = frozenset(keys)
        self._use_prefix = use_prefix
        self._separator = separator

    def with_prefix(self, prefix: str, /) -> RoutingKey:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{k.lstrip(sep)}" for k in self._keys)
        return RoutingKey(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: RabbitMessage, /) -> bool:
        key = message.raw_message.routing_key
        return key is not None and key in self._allowed

    def __repr__(self) -> str:
        args = ", ".join(repr(k) for k in self._keys)
        return f"RoutingKey({args})"


class RoutingKeyPattern(MessageFilter[RabbitMessage]):
    """Matches ``message.raw_message.routing_key`` with AMQP topic wildcards.

    ``*`` matches exactly one word and ``#`` matches zero or more words
    separated by `separator`.

    Args:
        *patterns: AMQP topic wildcard patterns. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Word delimiter.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.rabbit import RoutingKeyPattern
        >>> flt = RoutingKeyPattern("orders.*.created", "events.#")
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(routing_key="orders.eu.created")
        ...     )
        ... )
        True
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(routing_key="events"))
        ... )
        True
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(routing_key="orders.eu.v2.created")
        ...     )
        ... )
        False
    """

    def __init__(
        self,
        *patterns: str,
        use_prefix: bool = True,
        separator: str = ".",
    ) -> None:
        self._patterns = patterns
        self._use_prefix = use_prefix
        self._separator = separator
        self._tokenized = tuple(
            tuple(p.split(separator)) if p else () for p in patterns
        )

    def with_prefix(self, prefix: str, /) -> RoutingKeyPattern:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{p.lstrip(sep)}" for p in self._patterns)
        return RoutingKeyPattern(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: RabbitMessage, /) -> bool:
        key = message.raw_message.routing_key
        if key is None:
            return False

        words = key.split(self._separator) if key else []
        return any(self._match_tokens(tokens, words) for tokens in self._tokenized)

    def _match_tokens(self, pattern: Sequence[str], words: Sequence[str]) -> bool:
        if not pattern:
            return not words

        head, *tail = pattern
        if head == "#":
            return any(
                self._match_tokens(tail, words[i:]) for i in range(len(words) + 1)
            )

        if not words:
            return False

        return head in {"*", words[0]} and self._match_tokens(tail, words[1:])

    def __repr__(self) -> str:
        args = ", ".join(repr(p) for p in self._patterns)
        return f"RoutingKeyPattern({args})"


class RoutingKeyRegex(MessageFilter[RabbitMessage]):
    r"""Matches ``message.raw_message.routing_key`` via ``re.search``.

    Not affected by :meth:`~faststream_cbv.MessageFilter.with_prefix`.

    Args:
        pattern: Regular expression string or pre-compiled :class:`re.Pattern`.
        flags: Regex flags passed to :func:`re.compile` when `pattern` is a string.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.rabbit import RoutingKeyRegex
        >>> flt = RoutingKeyRegex(r"^orders\.v\d+\.created$")
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(routing_key="orders.v2.created")
        ...     )
        ... )
        True
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(routing_key="orders.vX.created")
        ...     )
        ... )
        False
    """

    def __init__(self, pattern: str | re.Pattern[str], /, *, flags: int = 0) -> None:
        self._regex: re.Pattern[str] = (
            pattern
            if isinstance(pattern, re.Pattern)
            else re.compile(pattern, flags=flags)
        )

    def matches(self, message: RabbitMessage, /) -> bool:
        key = message.raw_message.routing_key
        return key is not None and self._regex.search(key) is not None

    def __repr__(self) -> str:
        return f"RoutingKeyRegex({self._regex.pattern!r})"
