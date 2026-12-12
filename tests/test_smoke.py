"""Smoke tests for the faststream_cbv package."""

from __future__ import annotations

import faststream_cbv


def test_package_importable() -> None:
    assert faststream_cbv.__doc__ is not None
