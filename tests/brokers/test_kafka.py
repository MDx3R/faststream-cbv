"""Unit tests for faststream_cbv.kafka filters."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

from faststream_cbv.kafka import MessageKey, Topic, TopicRegex


def _msg(topic: str, key: bytes | None = None) -> Any:
    return cast(
        "Any", SimpleNamespace(raw_message=SimpleNamespace(topic=topic, key=key))
    )


def _batch(*records: tuple[str, bytes | None]) -> Any:
    raw = tuple(SimpleNamespace(topic=t, key=k) for t, k in records)
    return cast("Any", SimpleNamespace(raw_message=raw))


class TestAioKafkaFilters:
    def test_topic_exact_prefix_and_batch(self) -> None:
        # Arrange
        base = Topic("orders.created")
        no_prefix = Topic("global", use_prefix=False)

        # Act
        prefixed = base.with_prefix("svc")

        # Assert
        assert base(_msg("orders.created")) is True
        assert base(_msg("orders.deleted")) is False
        assert base(_batch(("orders.created", None))) is True
        assert base(_batch()) is False
        assert base.with_prefix("") is base
        assert prefixed(_msg("svc.orders.created")) is True
        assert no_prefix.with_prefix("svc") is no_prefix
        assert repr(base) == "Topic('orders.created')"

    def test_topic_regex_and_message_key(self) -> None:
        # Arrange
        regex = TopicRegex(r"^orders\.v\d+$")
        compiled = TopicRegex(re.compile(r"sync"))
        key_flt = MessageKey("k1", b"k2")

        # Act & Assert
        assert regex(_msg("orders.v1")) is True
        assert regex(_batch(("orders.v2", None))) is True
        assert regex(_batch()) is False
        assert compiled(_msg("svc.sync")) is True
        assert repr(compiled) == "TopicRegex('sync')"
        assert key_flt(_msg("t", b"k1")) is True
        assert key_flt(_msg("t", b"k2")) is True
        assert key_flt(_msg("t", None)) is False
        assert key_flt(_batch(("t", b"k1"))) is True
        assert key_flt(_batch()) is False
        assert repr(key_flt) == "MessageKey('k1', b'k2')"
