"""Unit tests for faststream_cbv.redis filters."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

from faststream_cbv.redis import Channel, ChannelPattern, ChannelRegex


def _msg(channel: str) -> Any:
    return cast("Any", SimpleNamespace(raw_message={"channel": channel}))


class TestRedisFilters:
    def test_channel_pattern_and_regex(self) -> None:
        # Arrange
        exact = Channel("orders:created")
        no_prefix = Channel("global", use_prefix=False)
        pattern = ChannelPattern("orders:*:created")
        no_prefix_pat = ChannelPattern("legacy:*", use_prefix=False)
        regex = ChannelRegex(r"^orders:v\d+:created$")
        compiled = ChannelRegex(re.compile(r"sync"))

        # Act
        prefixed = exact.with_prefix("svc:")
        prefixed_pat = pattern.with_prefix("svc")

        # Assert
        assert exact.matches(_msg("orders:created")) is True
        assert exact.matches(_msg("orders:deleted")) is False
        assert exact.with_prefix("") is exact
        assert prefixed.matches(_msg("svc:orders:created")) is True
        assert no_prefix.with_prefix("svc") is no_prefix
        assert repr(exact) == "Channel('orders:created')"

        assert pattern.matches(_msg("orders:eu:created")) is True
        assert pattern.matches(_msg("orders:eu:deleted")) is False
        assert pattern.with_prefix("") is pattern
        assert prefixed_pat.matches(_msg("svc:orders:eu:created")) is True
        assert no_prefix_pat.with_prefix("svc") is no_prefix_pat
        assert repr(pattern) == "ChannelPattern('orders:*:created')"

        assert regex.matches(_msg("orders:v2:created")) is True
        assert compiled.matches(_msg("svc:sync")) is True
        assert repr(compiled) == "ChannelRegex('sync')"
