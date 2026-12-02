"""Monotonic integer feeder plugin (DX-ADR-006)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from typing import TYPE_CHECKING

from pydantic import JsonValue, PositiveInt

from diracx.core.models.transformation import (
    Feeder,
    FeederInput,
    FeederProposal,
    NoMoreFeederInputs,
    PluginArgs,
    SetFeederState,
)


class IntegerFeederArgs(PluginArgs):
    """Arguments of the monotonic integer feeder."""

    max_count: PositiveInt
    """Exclusive upper bound on seeds; exhaustion when ``next_seed >= max_count``.

    Required: without it the feeder would issue nothing and disable itself.
    """


async def integer_feeder(
    *,
    feeder_args: IntegerFeederArgs,
    feeder_state: Mapping[str, JsonValue],
    scouting: bool,
) -> AsyncGenerator[FeederProposal, None]:
    """Yield consecutive integer seeds until ``max_count`` is reached.

    The bookmark is ``next_seed``: the next integer to issue.

    Args:
        feeder_args: The feeder's arguments.
        feeder_state: The bookmark last stored; ``{}`` before the first run.
        scouting: Part of the feeder contract, unused: scouting issues the
            same seeds as a full run.

    Yields:
        ``FeederInput`` proposals, a final ``SetFeederState``, then
        ``NoMoreFeederInputs`` once the range is covered. If already exhausted,
        only ``NoMoreFeederInputs``.

    Raises:
        ValueError: If the stored bookmark is not of the expected shape.
    """
    next_seed = feeder_state.get("next_seed", 0)
    # bool is a subclass of int, but not a seed
    if not isinstance(next_seed, int) or isinstance(next_seed, bool):
        raise ValueError(f"Unexpected bookmark: {feeder_state!r}")
    if next_seed >= feeder_args.max_count:
        yield NoMoreFeederInputs()
        return

    for seed in range(next_seed, feeder_args.max_count):
        yield FeederInput(descriptor={"seed": seed})
    yield SetFeederState(state={"next_seed": feeder_args.max_count})
    yield NoMoreFeederInputs()


if TYPE_CHECKING:
    # Only mypy reads this: it fails if the feeder stops matching the contract
    _: Feeder[IntegerFeederArgs] = integer_feeder
