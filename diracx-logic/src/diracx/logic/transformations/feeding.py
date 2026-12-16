"""Running transformation feeders and writing what they propose (DX-ADR-006).

The feeder plugin only proposes; this module loads and runs it, and is the
only thing that writes its proposals to the TransformationDB.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterable
from typing import Any

from pydantic import ValidationError
from uuid_utils import UUID

from diracx.core.exceptions import ConfigurationError
from diracx.core.models.transformation import (
    FeederInput,
    FeederProposal,
    NoMoreFeederInputs,
    SetFeederState,
    TransformationStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import AnyUUID

from .plugins import FEEDER_KIND, load_plugin, validate_plugin_args

logger = logging.getLogger(__name__)

# Default insert chunk size when a feeder yields many ``FeederInput``s before a
# ``SetFeederState``. Hash dedup makes early commits safe on restart.
DEFAULT_INPUT_BATCH_SIZE = 1000


async def list_feedable_transformation_ids(
    transformation_db: TransformationDB,
) -> list[UUID]:
    """Return the IDs of the transformations whose feeder may run.

    A transformation is feedable when it is ``Active``, has a feeder, and that
    feeder is enabled.

    Args:
        transformation_db: Database, already in a transaction.

    Returns:
        The IDs of the feedable transformations.
    """
    return await transformation_db.list_feedable_transformation_ids()


async def feed_transformation(
    transformation_db: TransformationDB,
    transformation_id: AnyUUID,
    *,
    input_batch_size: int = DEFAULT_INPUT_BATCH_SIZE,
) -> bool:
    """Run a transformation's feeder once and write what it proposes.

    The transformation is read first, since it may have changed since it was
    found feedable: one that is no longer ``Active``, or whose feeder is
    unset or disabled, is skipped. Otherwise its feeder plugin
    is loaded, called with the transformation's validated arguments and
    stored bookmark, and its proposals are written by
    ``write_feeder_proposals``.

    Runs for one transformation must not overlap, since each starts from the
    stored bookmark; the task that calls this holds a mutex for it.

    Args:
        transformation_db: Database, not entered by the caller: the
            transformation is read in a transaction of its own, and proposals
            are written in one transaction per batch.
        transformation_id: The transformation to feed.
        input_batch_size: Max ``FeederInput`` rows per commit.

    Returns:
        True if the feeder ran, False if the transformation was skipped.

    Raises:
        TransformationNotFoundError: If no transformation has this ID.
        ConfigurationError: If the feeder plugin cannot be loaded, or the
            transformation's feeder arguments do not match its model.
        InvalidFeederStateError: If the feeder cannot read its stored bookmark.
        TypeError: If the feeder yields something other than a proposal.
    """
    async with transformation_db:
        transformation = await transformation_db.get_transformation(transformation_id)

    feeder_name = transformation["feeder"]
    if (
        transformation["status"] != TransformationStatus.ACTIVE
        or not feeder_name
        or not transformation["feeder_enabled"]
    ):
        logger.info(
            "Transformation %s is no longer feedable, skipping", transformation_id
        )
        return False

    feeder, _ = load_plugin(FEEDER_KIND, feeder_name)
    try:
        feeder_args = validate_plugin_args(
            FEEDER_KIND, feeder_name, transformation["feeder_args"]
        )
    except ValidationError as e:
        raise ConfigurationError(
            f"Invalid arguments for feeder {feeder_name!r} "
            f"of transformation {transformation_id}: {e}"
        ) from e

    logger.info(
        "Running feeder %s for transformation %s", feeder_name, transformation_id
    )
    proposals = feeder(
        feeder_args=feeder_args,
        feeder_state=transformation["feeder_state"] or {},
        # TODO: pass whether the workgraph is scouting, once the
        # transformation's workgraph status can be read here
        scouting=False,
    )
    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        proposals,
        input_batch_size=input_batch_size,
    )
    return True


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


async def write_feeder_proposals(
    transformation_db: TransformationDB,
    transformation_id: AnyUUID,
    proposals: AsyncIterable[FeederProposal],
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
        transformation_db: Database, not entered by the caller (this function
            opens one transaction per batch).
        transformation_id: Transformation being fed.
        proposals: Async iterable of proposal objects from a feeder plugin.
        input_batch_size: Max ``FeederInput`` rows per commit; a full chunk
            followed by another ``FeederInput`` is committed insert-only.
            Must be >= 1.

    Raises:
        TypeError: If the feeder yields something other than a
            ``FeederProposal``, which breaks the feeder contract.
        ValueError: If ``input_batch_size`` is < 1.
    """
    if input_batch_size < 1:
        raise ValueError("input_batch_size must be >= 1")

    pending: list[FeederInput] = []

    async for item in proposals:
        match item:
            case FeederInput():
                # Flush a full chunk only once more inputs follow, so a
                # SetFeederState right after it commits in the same transaction
                if len(pending) >= input_batch_size:
                    await _commit_batch(transformation_db, transformation_id, pending)
                    pending = []
                pending.append(item)
            case SetFeederState():
                await _commit_batch(
                    transformation_db,
                    transformation_id,
                    pending,
                    feeder_state=item.state,
                    update_feeder_state=True,
                )
                pending = []
            case NoMoreFeederInputs():
                await _commit_batch(
                    transformation_db,
                    transformation_id,
                    pending,
                    feeder_enabled=False,
                )
                return
            case _:
                raise TypeError(f"Feeder yielded {item!r}, not a proposal")

    # Remainder without a trailing SetFeederState / NoMoreFeederInputs: persist.
    # Bookmark may lag; InputHash dedup covers a later re-yield.
    if pending:
        await _commit_batch(transformation_db, transformation_id, pending)
