"""Feeder plugins shipped with gubbins (DX-ADR-006)."""

from __future__ import annotations

__all__ = [
    "StaticFeederArgs",
    "static_feeder",
]

from .static import StaticFeederArgs, static_feeder
