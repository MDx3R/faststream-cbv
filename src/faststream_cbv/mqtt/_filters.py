"""MQTT message filters."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from faststream.mqtt.message import MQTTMessage

from faststream_cbv._filters import MessageFilter


if TYPE_CHECKING:
    from collections.abc import Sequence


class Topic(MessageFilter[MQTTMessage]):
    """Matches ``message.raw_message.topic`` against exact MQTT topic names.

    Args:
        *topics: Exact MQTT topic names to match. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Topic level delimiter (default ``"/"``).

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.mqtt import Topic
        >>> flt = Topic("sensors/temp", "sensors/humidity")
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(topic="sensors/temp"))
        ... )
        True
        >>> flt.with_prefix("home").matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(topic="home/sensors/temp"))
        ... )
        True
    """

    def __init__(
        self,
        *topics: str,
        use_prefix: bool = True,
        separator: str = "/",
    ) -> None:
        self._topics = topics
        self._allowed = frozenset(topics)
        self._use_prefix = use_prefix
        self._separator = separator

    def with_prefix(self, prefix: str, /) -> Topic:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{t.lstrip(sep)}" for t in self._topics)
        return Topic(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: MQTTMessage, /) -> bool:
        return message.raw_message.topic in self._allowed

    def __repr__(self) -> str:
        args = ", ".join(repr(t) for t in self._topics)
        return f"Topic({args})"


class TopicPattern(MessageFilter[MQTTMessage]):
    """Matches ``message.raw_message.topic`` with MQTT topic wildcards.

    ``+`` matches exactly one level and trailing ``#`` matches zero or more
    levels separated by `separator` (default ``"/"``).

    Args:
        *patterns: MQTT wildcard topic filters. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Topic level delimiter (default ``"/"``).

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.mqtt import TopicPattern
        >>> flt = TopicPattern("sensors/+/temp", "alerts/#")
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(topic="sensors/room1/temp"))
        ... )
        True
        >>> flt.matches(SimpleNamespace(raw_message=SimpleNamespace(topic="alerts")))
        True
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(topic="alerts/fire/floor2"))
        ... )
        True
    """

    def __init__(
        self,
        *patterns: str,
        use_prefix: bool = True,
        separator: str = "/",
    ) -> None:
        self._patterns = patterns
        self._use_prefix = use_prefix
        self._separator = separator
        self._tokenized = tuple(
            tuple(p.split(separator)) if p else () for p in patterns
        )

    def with_prefix(self, prefix: str, /) -> TopicPattern:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{p.lstrip(sep)}" for p in self._patterns)
        return TopicPattern(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: MQTTMessage, /) -> bool:
        topic = message.raw_message.topic
        words = topic.split(self._separator) if topic else []
        return any(self._match_tokens(tokens, words) for tokens in self._tokenized)

    def _match_tokens(self, pattern: Sequence[str], words: Sequence[str]) -> bool:
        if not pattern:
            return not words

        head, *tail = pattern
        if head == "#":
            return not tail

        if not words:
            return False

        return head in {"+", words[0]} and self._match_tokens(tail, words[1:])

    def __repr__(self) -> str:
        args = ", ".join(repr(p) for p in self._patterns)
        return f"TopicPattern({args})"


class TopicRegex(MessageFilter[MQTTMessage]):
    r"""Matches ``message.raw_message.topic`` via ``re.search``.

    Not affected by :meth:`~faststream_cbv.MessageFilter.with_prefix`.

    Args:
        pattern: Regular expression string or pre-compiled :class:`re.Pattern`.
        flags: Regex flags passed to :func:`re.compile` when `pattern` is a string.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.mqtt import TopicRegex
        >>> flt = TopicRegex(r"^sensors/room\d+/temp$")
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(topic="sensors/room42/temp")
        ...     )
        ... )
        True
    """

    def __init__(self, pattern: str | re.Pattern[str], /, *, flags: int = 0) -> None:
        self._regex: re.Pattern[str] = (
            pattern
            if isinstance(pattern, re.Pattern)
            else re.compile(pattern, flags=flags)
        )

    def matches(self, message: MQTTMessage, /) -> bool:
        return self._regex.search(message.raw_message.topic) is not None

    def __repr__(self) -> str:
        return f"TopicRegex({self._regex.pattern!r})"
