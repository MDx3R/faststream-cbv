"""Redis message filters."""

from __future__ import annotations

import re
from fnmatch import fnmatchcase

from faststream.redis.message import RedisMessage

from faststream_cbv._filters import MessageFilter


class Channel(MessageFilter[RedisMessage]):
    """Matches ``message.raw_message["channel"]`` against exact Redis channel names.

    Args:
        *channels: Exact Redis channel, list, or stream names. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Delimiter between prefix and channel name (default ``":"``).

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.redis import Channel
        >>> flt = Channel("orders:created", "orders:updated")
        >>> flt.matches(SimpleNamespace(raw_message={"channel": "orders:created"}))
        True
        >>> flt.with_prefix("svc").matches(
        ...     SimpleNamespace(raw_message={"channel": "svc:orders:created"})
        ... )
        True
    """

    def __init__(
        self,
        *channels: str,
        use_prefix: bool = True,
        separator: str = ":",
    ) -> None:
        self._channels = channels
        self._allowed = frozenset(channels)
        self._use_prefix = use_prefix
        self._separator = separator

    def with_prefix(self, prefix: str, /) -> Channel:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{c.lstrip(sep)}" for c in self._channels)
        return Channel(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: RedisMessage, /) -> bool:
        return message.raw_message["channel"] in self._allowed

    def __repr__(self) -> str:
        args = ", ".join(repr(c) for c in self._channels)
        return f"Channel({args})"


class ChannelPattern(MessageFilter[RedisMessage]):
    """Matches ``message.raw_message["channel"]`` with Redis glob patterns.

    Supports ``*``, ``?``, and ``[seq]`` glob syntax (same as Redis
    ``PSUBSCRIBE``).

    Args:
        *patterns: Redis glob channel patterns. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Delimiter between prefix and pattern (default ``":"``).

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.redis import ChannelPattern
        >>> flt = ChannelPattern("orders:*:created")
        >>> flt.matches(SimpleNamespace(raw_message={"channel": "orders:eu:created"}))
        True
        >>> flt.matches(SimpleNamespace(raw_message={"channel": "orders:eu:deleted"}))
        False
    """

    def __init__(
        self,
        *patterns: str,
        use_prefix: bool = True,
        separator: str = ":",
    ) -> None:
        self._patterns = patterns
        self._use_prefix = use_prefix
        self._separator = separator

    def with_prefix(self, prefix: str, /) -> ChannelPattern:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{p.lstrip(sep)}" for p in self._patterns)
        return ChannelPattern(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: RedisMessage, /) -> bool:
        channel = message.raw_message["channel"]
        return any(fnmatchcase(channel, p) for p in self._patterns)

    def __repr__(self) -> str:
        args = ", ".join(repr(p) for p in self._patterns)
        return f"ChannelPattern({args})"


class ChannelRegex(MessageFilter[RedisMessage]):
    r"""Matches ``message.raw_message["channel"]`` via ``re.search``.

    Not affected by :meth:`~faststream_cbv.MessageFilter.with_prefix`.

    Args:
        pattern: Regular expression string or pre-compiled :class:`re.Pattern`.
        flags: Regex flags passed to :func:`re.compile` when `pattern` is a string.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.redis import ChannelRegex
        >>> flt = ChannelRegex(r"^orders:v\d+:created$")
        >>> flt.matches(SimpleNamespace(raw_message={"channel": "orders:v2:created"}))
        True
    """

    def __init__(self, pattern: str | re.Pattern[str], /, *, flags: int = 0) -> None:
        self._regex: re.Pattern[str] = (
            pattern
            if isinstance(pattern, re.Pattern)
            else re.compile(pattern, flags=flags)
        )

    def matches(self, message: RedisMessage, /) -> bool:
        return self._regex.search(message.raw_message["channel"]) is not None

    def __repr__(self) -> str:
        return f"ChannelRegex({self._regex.pattern!r})"
