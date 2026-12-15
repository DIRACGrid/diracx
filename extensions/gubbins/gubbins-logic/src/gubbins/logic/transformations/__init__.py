"""Transformation System plugins of the gubbins extension (DX-ADR-006)."""

from __future__ import annotations

__all__ = [
    "StaticFeederArgs",
    "TrivialPackerArgs",
    "static_feeder",
    "trivial_packer",
]

from .feeders import StaticFeederArgs, static_feeder
from .packers import TrivialPackerArgs, trivial_packer
