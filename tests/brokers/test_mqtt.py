"""Unit tests for faststream_cbv.mqtt filters."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

from faststream_cbv.mqtt import Topic, TopicPattern, TopicRegex


def _msg(topic: str) -> Any:
    return cast("Any", SimpleNamespace(raw_message=SimpleNamespace(topic=topic)))


class TestMqttFilters:
    def test_topic_pattern_and_regex(self) -> None:
        # Arrange
        exact = Topic("sensors/temp")
        no_prefix = Topic("global/ping", use_prefix=False)
        plus = TopicPattern("sensors/+/temp")
        multi = TopicPattern("alerts/#")
        no_prefix_pat = TopicPattern("legacy/#", use_prefix=False)
        regex = TopicRegex(r"^sensors/room\d+/temp$")
        compiled = TopicRegex(re.compile(r"sync"))

        # Act
        prefixed = exact.with_prefix("home/")
        prefixed_pat = plus.with_prefix("home")

        # Assert
        assert exact.matches(_msg("sensors/temp")) is True
        assert exact.matches(_msg("sensors/humidity")) is False
        assert exact.with_prefix("") is exact
        assert prefixed.matches(_msg("home/sensors/temp")) is True
        assert no_prefix.with_prefix("home") is no_prefix
        assert repr(exact) == "Topic('sensors/temp')"

        assert plus.matches(_msg("sensors/room1/temp")) is True
        assert plus.matches(_msg("sensors/a/b/temp")) is False
        assert plus.matches(_msg("sensors")) is False
        assert multi.matches(_msg("alerts")) is True
        assert multi.matches(_msg("alerts/fire/floor2")) is True
        assert multi.with_prefix("") is multi
        assert prefixed_pat.matches(_msg("home/sensors/room1/temp")) is True
        assert no_prefix_pat.with_prefix("home") is no_prefix_pat
        assert TopicPattern().matches(_msg("a")) is False
        assert repr(plus) == "TopicPattern('sensors/+/temp')"

        assert regex.matches(_msg("sensors/room42/temp")) is True
        assert compiled.matches(_msg("home/sync")) is True
        assert repr(compiled) == "TopicRegex('sync')"
