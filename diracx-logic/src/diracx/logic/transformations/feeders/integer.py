"""Monotonic integer feeder plugin (DX-ADR-006)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from typing import TYPE_CHECKING

from pydantic import JsonValue, PositiveInt

from diracx.core.exceptions import InvalidFeederStateError
from diracx.core.models.transformation import (
    Feeder,
    FeederInput,
    FeederProposal,
    NoMoreFeederInputs,
    PluginArgs,
    SetFeederState,
)

# Seeds issued between two stored bookmarks. This is how much a restart
# repeats at worst, and is unrelated to how many inputs the core commits at once.
BOOKMARK_INTERVAL = 1000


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

    The bookmark is ``next_seed``: the next integer to issue. It is stored
    every ``BOOKMARK_INTERVAL`` seeds, so a run interrupted half way
    through a large range resumes close to where it stopped.

    Args:
        feeder_args: The feeder's arguments.
        feeder_state: The bookmark last stored; ``{}`` before the first run.
        scouting: Part of the feeder contract, unused: scouting issues the
            same seeds as a full run.

    Yields:
        ``FeederInput`` proposals with a ``SetFeederState`` after every
        multiple of ``BOOKMARK_INTERVAL``, a final ``SetFeederState``,
        then ``NoMoreFeederInputs`` once the range is covered. If already
        exhausted, only ``NoMoreFeederInputs``.

    Raises:
        InvalidFeederStateError: If the stored bookmark is not of the expected
            shape.
    """
    next_seed = feeder_state.get("next_seed", 0)
    # bool is a subclass of int, but not a seed
    if not isinstance(next_seed, int) or isinstance(next_seed, bool):
        raise InvalidFeederStateError(feeder_state, "'next_seed' is not an integer")
    if next_seed >= feeder_args.max_count:
        yield NoMoreFeederInputs()
        return

    for seed in range(next_seed, feeder_args.max_count):
        yield FeederInput(descriptor={"seed": seed})
        issued = seed + 1
        # The final bookmark below covers the end of the range
        if issued % BOOKMARK_INTERVAL == 0 and issued < feeder_args.max_count:
            yield SetFeederState(state={"next_seed": issued})
    yield SetFeederState(state={"next_seed": feeder_args.max_count})
    yield NoMoreFeederInputs()


if TYPE_CHECKING:
    # Only mypy reads this: it fails if the feeder stops matching the contract
    _: Feeder[IntegerFeederArgs] = integer_feeder
