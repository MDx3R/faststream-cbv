"""NATS message filters."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from faststream.nats.message import NatsMessage

from faststream_cbv._filters import MessageFilter


if TYPE_CHECKING:
    from collections.abc import Sequence


class Subject(MessageFilter[NatsMessage]):
    """Matches ``message.raw_message.subject`` against exact NATS subjects.

    Args:
        *subjects: Exact NATS subjects to match. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Token delimiter between prefix and subject.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.nats import Subject
        >>> flt = Subject("orders.created", "orders.updated")
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(subject="orders.created"))
        ... )
        True
        >>> flt.with_prefix("svc").matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(subject="svc.orders.created")
        ...     )
        ... )
        True
    """

    def __init__(
        self,
        *subjects: str,
        use_prefix: bool = True,
        separator: str = ".",
    ) -> None:
        self._subjects = subjects
        self._allowed = frozenset(subjects)
        self._use_prefix = use_prefix
        self._separator = separator

    def with_prefix(self, prefix: str, /) -> Subject:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{s.lstrip(sep)}" for s in self._subjects)
        return Subject(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: NatsMessage, /) -> bool:
        return message.raw_message.subject in self._allowed

    def __repr__(self) -> str:
        args = ", ".join(repr(s) for s in self._subjects)
        return f"Subject({args})"


class SubjectPattern(MessageFilter[NatsMessage]):
    """Matches ``message.raw_message.subject`` with NATS subject wildcards.

    ``*`` matches exactly one token and trailing ``>`` matches one or more
    tokens separated by `separator`.

    Args:
        *patterns: NATS wildcard subject patterns. Empty matches nothing.
        use_prefix: Whether :meth:`with_prefix` prepends the wire-time prefix.
        separator: Token delimiter.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.nats import SubjectPattern
        >>> flt = SubjectPattern("orders.*.created", "events.>")
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(subject="orders.eu.created")
        ...     )
        ... )
        True
        >>> flt.matches(
        ...     SimpleNamespace(raw_message=SimpleNamespace(subject="events.a.b"))
        ... )
        True
        >>> flt.matches(SimpleNamespace(raw_message=SimpleNamespace(subject="events")))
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

    def with_prefix(self, prefix: str, /) -> SubjectPattern:
        sep = self._separator
        clean_prefix = prefix.strip(sep)
        if not clean_prefix or not self._use_prefix:
            return self

        prefixed = tuple(f"{clean_prefix}{sep}{p.lstrip(sep)}" for p in self._patterns)
        return SubjectPattern(
            *prefixed,
            use_prefix=self._use_prefix,
            separator=sep,
        )

    def matches(self, message: NatsMessage, /) -> bool:
        subject = message.raw_message.subject
        words = subject.split(self._separator) if subject else []
        return any(self._match_tokens(tokens, words) for tokens in self._tokenized)

    def _match_tokens(self, pattern: Sequence[str], words: Sequence[str]) -> bool:
        if not pattern:
            return not words

        head, *tail = pattern
        if head == ">":
            return bool(words) and not tail

        if not words:
            return False

        return head in {"*", words[0]} and self._match_tokens(tail, words[1:])

    def __repr__(self) -> str:
        args = ", ".join(repr(p) for p in self._patterns)
        return f"SubjectPattern({args})"


class SubjectRegex(MessageFilter[NatsMessage]):
    r"""Matches ``message.raw_message.subject`` via ``re.search``.

    Not affected by :meth:`~faststream_cbv.MessageFilter.with_prefix`.

    Args:
        pattern: Regular expression string or pre-compiled :class:`re.Pattern`.
        flags: Regex flags passed to :func:`re.compile` when `pattern` is a string.

    Examples:
        >>> from types import SimpleNamespace
        >>> from faststream_cbv.nats import SubjectRegex
        >>> flt = SubjectRegex(r"^orders\.v\d+\.created$")
        >>> flt.matches(
        ...     SimpleNamespace(
        ...         raw_message=SimpleNamespace(subject="orders.v2.created")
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

    def matches(self, message: NatsMessage, /) -> bool:
        return self._regex.search(message.raw_message.subject) is not None

    def __repr__(self) -> str:
        return f"SubjectRegex({self._regex.pattern!r})"
