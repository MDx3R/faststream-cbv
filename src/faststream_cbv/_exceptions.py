"""Exceptions raised by faststream-cbv."""

from __future__ import annotations


class FastStreamCBVError(Exception):
    """Base exception for all ``faststream-cbv`` errors."""


class ConfigurationError(FastStreamCBVError):
    """Invalid CBV router, filter, or wiring configuration."""


class RegistrationError(FastStreamCBVError):
    """Invalid CBV handler method signature or registration."""
