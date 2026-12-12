"""Unit tests for faststream_cbv.nats filters."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

from faststream_cbv.nats import Subject, SubjectPattern, SubjectRegex


def _msg(subject: str) -> Any:
    return cast("Any", SimpleNamespace(raw_message=SimpleNamespace(subject=subject)))


class TestNatsSubject:
    def test_matches_exact_subjects_and_prefix(self) -> None:
        # Arrange
        base = Subject("orders.created", "orders.updated")
        no_prefix = Subject("global.ping", use_prefix=False)

        # Act
        prefixed = base.with_prefix("svc")

        # Assert
        assert base.matches(_msg("orders.created")) is True
        assert base.matches(_msg("orders.deleted")) is False
        assert base.with_prefix("") is base
        assert prefixed.matches(_msg("svc.orders.created")) is True
        assert no_prefix.with_prefix("svc") is no_prefix
        assert Subject().matches(_msg("a")) is False
        assert repr(Subject("a", "b")) == "Subject('a', 'b')"


class TestNatsSubjectPattern:
    def test_nats_star_and_gt_wildcards_and_prefix(self) -> None:
        # Arrange
        star = SubjectPattern("orders.*.created")
        gt = SubjectPattern("events.>")
        no_prefix = SubjectPattern("legacy.>", use_prefix=False)

        # Act
        prefixed = SubjectPattern("*.created").with_prefix("svc")

        # Assert
        assert star.matches(_msg("orders.eu.created")) is True
        assert star.matches(_msg("orders.eu.v2.created")) is False
        assert star.matches(_msg("orders")) is False
        assert gt.matches(_msg("events.a")) is True
        assert gt.matches(_msg("events.a.b.c")) is True
        assert gt.matches(_msg("events")) is False
        assert prefixed.matches(_msg("svc.orders.created")) is True
        assert prefixed.with_prefix("") is prefixed
        assert no_prefix.with_prefix("svc") is no_prefix
        assert SubjectPattern().matches(_msg("a")) is False
        assert repr(star) == "SubjectPattern('orders.*.created')"


class TestNatsSubjectRegex:
    def test_matches_string_and_compiled_pattern(self) -> None:
        # Arrange
        by_str = SubjectRegex(r"^orders\.v\d+\.created$")
        by_compiled = SubjectRegex(re.compile(r"sync"))

        # Act & Assert
        assert by_str.matches(_msg("orders.v3.created")) is True
        assert by_str.matches(_msg("orders.vX.created")) is False
        assert by_compiled.matches(_msg("svc.sync.ok")) is True
        assert repr(by_compiled) == "SubjectRegex('sync')"
