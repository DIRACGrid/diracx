"""Materialisation of feeder proposals into TransformationDB rows."""

from __future__ import annotations

from collections.abc import AsyncIterable
from typing import Any

from diracx.core.exceptions import ConfigurationError
from diracx.core.models.transformation import (
    FeederInput,
    FeederProposal,
    NoMoreFeederInputs,
    SetFeederState,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import AnyUUID

# Default insert chunk size when a feeder yields many ``FeederInput``s before a
# ``SetFeederState``. Hash dedup makes early commits safe on restart.
DEFAULT_INPUT_BATCH_SIZE = 1000


async def _commit_batch(
    transformation_db: TransformationDB,
    transformation_id: AnyUUID,
    pending: list[FeederInput],
    *,
    feeder_state: dict[str, Any] | None = None,
    update_feeder_state: bool = False,
    feeder_enabled: bool | None = None,
) -> None:
    """Write one batch in a single transaction and commit."""
    async with transformation_db:
        if pending:
            await transformation_db.insert_unassigned_inputs(transformation_id, pending)
        if update_feeder_state:
            await transformation_db.set_feeder_state(transformation_id, feeder_state)
        if feeder_enabled is not None:
            await transformation_db.set_feeder_enabled(
                transformation_id, feeder_enabled
            )


async def materialise_feeder_yields(
    transformation_id: AnyUUID,
    yields: AsyncIterable[FeederProposal],
    transformation_db: TransformationDB,
    *,
    input_batch_size: int = DEFAULT_INPUT_BATCH_SIZE,
) -> None:
    """Consume feeder proposals and write them through ``TransformationDB``.

    Owns transaction boundaries. ``FeederInput`` proposals are inserted in
    chunks of ``input_batch_size`` so a long run does not hold every row in
    memory or in one transaction. A full chunk is written when the next
    ``FeederInput`` arrives. ``SetFeederState`` flushes any pending inputs,
    including a full chunk, and updates the bookmark in the same transaction.
    ``NoMoreFeederInputs`` flushes any remainder, clears ``FeederEnabled``,
    then stops. A trailing remainder when the iterable ends is flushed as an
    insert-only commit (bookmark unchanged).

    Inserting ahead of the bookmark is safe: ``InputHash`` deduplication drops
    repeats if the feeder is restarted before the next ``SetFeederState``.

    Args:
        transformation_id: Transformation being fed.
        yields: Async iterable of proposal objects from a feeder plugin.
        transformation_db: DB instance; must not already be in a transaction
            (this function opens one per batch). A task obtains it with
            ``Annotated[TransformationDB, NoTransaction()]``.
        input_batch_size: Max ``FeederInput`` rows per commit; a full chunk
            followed by another ``FeederInput`` is committed insert-only.
            Must be >= 1.

    Raises:
        ConfigurationError: If the feeder yields something other than a
            ``FeederProposal``, which breaks the feeder contract.
        ValueError: If ``input_batch_size`` is < 1.
    """
    if input_batch_size < 1:
        raise ValueError("input_batch_size must be >= 1")

    pending: list[FeederInput] = []

    async for item in yields:
        if isinstance(item, FeederInput):
            # Flush a full chunk only once more inputs follow, so a
            # SetFeederState right after it commits in the same transaction
            if len(pending) >= input_batch_size:
                await _commit_batch(transformation_db, transformation_id, pending)
                pending = []
            pending.append(item)
            continue

        if isinstance(item, SetFeederState):
            await _commit_batch(
                transformation_db,
                transformation_id,
                pending,
                feeder_state=item.state,
                update_feeder_state=True,
            )
            pending = []
            continue

        if isinstance(item, NoMoreFeederInputs):
            await _commit_batch(
                transformation_db,
                transformation_id,
                pending,
                feeder_enabled=False,
            )
            return

        raise ConfigurationError(
            f"Feeder yielded an unsupported type: {type(item).__name__}"
        )

    # Remainder without a trailing SetFeederState / NoMoreFeederInputs: persist.
    # Bookmark may lag; InputHash dedup covers a later re-yield.
    if pending:
        await _commit_batch(transformation_db, transformation_id, pending)
