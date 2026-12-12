"""NATS message filters for ``faststream-cbv``."""

from __future__ import annotations

from importlib.util import find_spec


try:
    from faststream_cbv.nats._filters import (
        Subject,
        SubjectPattern,
        SubjectRegex,
    )
except ImportError as exc:  # pragma: no cover
    if find_spec("nats") is not None:
        raise

    msg = (
        "Install 'faststream-cbv[nats]' (or 'faststream[nats]') "
        "to use faststream_cbv.nats."
    )
    raise ImportError(msg) from exc


__all__ = [
    "Subject",
    "SubjectPattern",
    "SubjectRegex",
]
