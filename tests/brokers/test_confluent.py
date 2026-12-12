"""Unit tests for faststream_cbv.confluent filters."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

from faststream_cbv.confluent import MessageKey, Topic, TopicRegex


def _msg(topic: str | None, key: bytes | None = None) -> Any:
    raw = SimpleNamespace(topic=lambda: topic, key=lambda: key)
    return cast("Any", SimpleNamespace(raw_message=raw))


def _batch(*records: tuple[str | None, bytes | None]) -> Any:
    raw = tuple(
        SimpleNamespace(topic=lambda t=t: t, key=lambda k=k: k) for t, k in records
    )
    return cast("Any", SimpleNamespace(raw_message=raw))


class TestConfluentKafkaFilters:
    def test_topic_exact_prefix_and_batch(self) -> None:
        # Arrange
        base = Topic("orders.created")
        no_prefix = Topic("global", use_prefix=False)

        # Act
        prefixed = base.with_prefix("svc")

        # Assert
        assert base.matches(_msg("orders.created")) is True
        assert base.matches(_msg(None)) is False
        assert base.matches(_batch(("orders.created", None))) is True
        assert base.matches(_batch()) is False
        assert base.with_prefix("") is base
        assert prefixed.matches(_msg("svc.orders.created")) is True
        assert no_prefix.with_prefix("svc") is no_prefix
        assert repr(base) == "Topic('orders.created')"

    def test_topic_regex_and_message_key(self) -> None:
        # Arrange
        regex = TopicRegex(r"^orders\.v\d+$")
        compiled = TopicRegex(re.compile(r"sync"))
        key_flt = MessageKey("k1", b"k2")

        # Act & Assert
        assert regex.matches(_msg("orders.v1")) is True
        assert regex.matches(_msg(None)) is False
        assert regex.matches(_batch(("orders.v2", None))) is True
        assert regex.matches(_batch()) is False
        assert compiled.matches(_msg("svc.sync")) is True
        assert repr(compiled) == "TopicRegex('sync')"
        assert key_flt.matches(_msg("t", b"k1")) is True
        assert key_flt.matches(_msg("t", b"k2")) is True
        assert key_flt.matches(_msg("t", None)) is False
        assert key_flt.matches(_batch(("t", b"k1"))) is True
        assert key_flt.matches(_batch()) is False
        assert repr(key_flt) == "MessageKey('k1', b'k2')"
