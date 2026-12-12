"""Confluent Kafka message filters."""

from __future__ import annotations

import re

from faststream.confluent.message import KafkaMessage

from faststream_cbv._filters import MessageFilter


class Topic(MessageFilter[KafkaMessage]):
    """Matches ``message.raw_message.topic()`` against exact Kafka topic names.

    Supports both single-record and batch ``KafkaMessage`` instances (inspecting
    the first record's topic for batches).

    Args:
        *topics: Exact Kafka topic names to match. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Delimiter between prefix and topic name.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.confluent import Topic
        >>> flt = Topic("orders.created")
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(topic=lambda: "orders.created")
        ...     )
        ... )
        True
    """

    def __init__(
        self,
        *topics: str,
        use_prefix: bool = True,
        separator: str = ".",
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

    def matches(self, message: KafkaMessage, /) -> bool:
        raw = message.raw_message
        if isinstance(raw, tuple):
            if not raw:
                return False

            topic = raw[0].topic()
        else:
            topic = raw.topic()

        return topic is not None and topic in self._allowed

    def __repr__(self) -> str:
        args = ", ".join(repr(t) for t in self._topics)
        return f"Topic({args})"


class TopicRegex(MessageFilter[KafkaMessage]):
    r"""Matches ``message.raw_message.topic()`` via ``re.search``.

    Not affected by :meth:`~faststream_cbv.MessageFilter.with_prefix`.

    Args:
        pattern: Regular expression string or pre-compiled :class:`re.Pattern`.
        flags: Regex flags passed to :func:`re.compile` when `pattern` is a string.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.confluent import TopicRegex
        >>> flt = TopicRegex(r"^orders\.v\d+$")
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(topic=lambda: "orders.v2"))
        ... )
        True
    """

    def __init__(self, pattern: str | re.Pattern[str], /, *, flags: int = 0) -> None:
        self._regex: re.Pattern[str] = (
            pattern
            if isinstance(pattern, re.Pattern)
            else re.compile(pattern, flags=flags)
        )

    def matches(self, message: KafkaMessage, /) -> bool:
        raw = message.raw_message
        if isinstance(raw, tuple):
            if not raw:
                return False

            topic = raw[0].topic()
        else:
            topic = raw.topic()

        return topic is not None and self._regex.search(topic) is not None

    def __repr__(self) -> str:
        return f"TopicRegex({self._regex.pattern!r})"


class MessageKey(MessageFilter[KafkaMessage]):
    """Matches ``message.raw_message.key()`` against expected Kafka record keys.

    String keys are encoded with `encoding` (UTF-8 by default) before comparing.

    Args:
        *keys: Allowed record keys as ``bytes`` or ``str``. Empty matches nothing.
        encoding: Encoding used to convert ``str`` keys to ``bytes``.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.confluent import MessageKey
        >>> flt = MessageKey("order-1", b"order-2")
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(key=lambda: b"order-1"))
        ... )
        True
        >>> flt.matches(SimpleNamespace(raw_message=SimpleNamespace(key=lambda: None)))
        False
    """

    def __init__(self, *keys: bytes | str, encoding: str = "utf-8") -> None:
        self._keys = keys
        self._allowed = frozenset(
            k.encode(encoding) if isinstance(k, str) else k for k in keys
        )

    def matches(self, message: KafkaMessage, /) -> bool:
        raw = message.raw_message
        if isinstance(raw, tuple):
            return bool(raw) and raw[0].key() in self._allowed

        return raw.key() in self._allowed

    def __repr__(self) -> str:
        args = ", ".join(repr(k) for k in self._keys)
        return f"MessageKey({args})"
