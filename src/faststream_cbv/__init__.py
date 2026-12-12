"""Clean, typed Class-Based Views and composable message filters for FastStream."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from faststream_cbv._cbv import cbv
from faststream_cbv._exceptions import (
    ConfigurationError,
    FastStreamCBVError,
    RegistrationError,
)
from faststream_cbv._filters import (
    Always,
    And,
    Args,
    ContentType,
    Either,
    Header,
    MatchedBy,
    MessageFilter,
    Never,
    Not,
    Or,
)
from faststream_cbv._inlet import Inlet, InletBinding
from faststream_cbv._outlet import Outlet, OutletBinding
from faststream_cbv._router import CBVRouter


try:
    __version__ = version("faststream-cbv")
except PackageNotFoundError:  # pragma: no cover
    __version__ = "0.0.0+unknown"


__all__ = [
    "Always",
    "And",
    "Args",
    "CBVRouter",
    "ConfigurationError",
    "ContentType",
    "Either",
    "FastStreamCBVError",
    "Header",
    "Inlet",
    "InletBinding",
    "MatchedBy",
    "MessageFilter",
    "Never",
    "Not",
    "Or",
    "Outlet",
    "OutletBinding",
    "RegistrationError",
    "cbv",
]
