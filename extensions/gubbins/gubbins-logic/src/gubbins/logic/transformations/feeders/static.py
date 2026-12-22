"""Feeder for a finite list of identifiers supplied by the workgraph author."""

from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncGenerator, Mapping
from typing import TYPE_CHECKING

from diracx.core.exceptions import InvalidFeederStateError
from diracx.core.models.transformation import (
    Feeder,
    FeederInput,
    FeederProposal,
    NoMoreFeederInputs,
    PluginArgs,
    SetFeederState,
)
from pydantic import JsonValue, field_validator

BOOKMARK_INTERVAL = 1000


class StaticFeederArgs(PluginArgs):
    """Arguments of the static feeder."""

    items: list[str]
    """Ordered input identifiers. Each must be nonblank and unique."""

    @field_validator("items")
    @classmethod
    def _validate_items(cls, items: list[str]) -> list[str]:
        if any(not item.strip() for item in items):
            raise ValueError("items must not contain blank identifiers")
        if len(set(items)) != len(items):
            raise ValueError("items must not contain duplicate identifiers")
        return items


async def static_feeder(
    *,
    feeder_args: StaticFeederArgs,
    feeder_state: Mapping[str, JsonValue],
    scouting: bool,
) -> AsyncGenerator[FeederProposal, None]:
    """Propose one descriptor-only input per item, in the configured order.

    An empty bookmark starts at index zero. Subsequent bookmarks record the
    next list index and a fingerprint of the ordered list. Scouting uses the
    same list as a full run.

    Raises:
        InvalidFeederStateError: If the bookmark is malformed or refers to a
            different list.
    """
    items = feeder_args.items
    # Compact, ASCII-escaped JSON preserves both identifier spelling and order.
    encoded_items = json.dumps(items, ensure_ascii=True, separators=(",", ":"))
    items_sha256 = hashlib.sha256(encoded_items.encode("utf-8")).hexdigest()

    next_index = 0
    if feeder_state:
        if feeder_state.keys() != {"next_index", "items_sha256"}:
            raise InvalidFeederStateError(
                feeder_state, "expected 'next_index' and 'items_sha256'"
            )
        cursor = feeder_state["next_index"]
        # bool is a subclass of int, so reject JSON booleans explicitly.
        if (
            not isinstance(cursor, int)
            or isinstance(cursor, bool)
            or not 0 <= cursor <= len(items)
        ):
            raise InvalidFeederStateError(
                feeder_state, "'next_index' must be an integer within the list bounds"
            )
        if feeder_state["items_sha256"] != items_sha256:
            raise InvalidFeederStateError(
                feeder_state, "'items_sha256' does not match the configured items"
            )
        next_index = cursor

    for index in range(next_index, len(items)):
        yield FeederInput(descriptor={"item": items[index]})
        issued = index + 1
        if issued % BOOKMARK_INTERVAL == 0 or issued == len(items):
            yield SetFeederState(
                state={"next_index": issued, "items_sha256": items_sha256}
            )
    yield NoMoreFeederInputs()


if TYPE_CHECKING:
    _: Feeder[StaticFeederArgs] = static_feeder
