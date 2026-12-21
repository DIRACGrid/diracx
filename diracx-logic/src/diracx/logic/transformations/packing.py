"""The core side of packing a transformation's inputs into parcels (DX-ADR-006).

The packer plugin only proposes; this module checks every proposal and is the
only thing that writes. It commits each batch of proposals on its own, so a
failure rolls back only the batch in progress: earlier batches stay, and the
inputs of the failed one stay ``Unassigned`` for the next run.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pydantic import ValidationError
from uuid_utils import UUID, uuid7

from diracx.core.exceptions import ConfigurationError
from diracx.core.hashing import hash_json
from diracx.core.models.transformation import (
    BadInput,
    ComputeParcel,
    DataParcel,
    DelayInput,
    PackerInput,
    PackerProposal,
    PackingSummary,
    TransformationKind,
    TransformationStatus,
)
from diracx.core.utils import recursive_merge
from diracx.db.sql.transformation.db import (
    AnyUUID,
    NewComputeParcel,
    TransformationDB,
)

from .plugins import PACKER_KIND, load_plugin, validate_plugin_args

logger = logging.getLogger(__name__)

# Inputs claimed from the database per query
CLAIM_BATCH_SIZE = 1000
# Parcels, problematic inputs and delays written per transaction
PARCEL_BATCH_SIZE = 500
# Author recorded on the log rows the packer writes
PACKER_AUTHOR = "TransformationPacker"


@dataclass
class _Batch:
    """Proposals written together, in one transaction."""

    parcels: list[NewComputeParcel] = field(default_factory=list)
    problematic: dict[AnyUUID, str] = field(default_factory=dict)
    # Requirement sets first used in this batch, by their hash
    requirements: dict[bytes, dict[str, Any]] = field(default_factory=dict)
    # Delays are written as they come, not buffered, but each is a statement
    # in the batch's transaction, so they count towards its size
    delays: int = 0

    def __len__(self) -> int:
        return len(self.parcels) + len(self.problematic) + self.delays


async def list_packable_transformation_ids(
    *, transformation_db: TransformationDB
) -> list[UUID]:
    """Return the IDs of the transformations whose packer may run.

    A transformation is packable when it is ``Active``.

    Args:
        transformation_db: Database, already in a transaction.

    Returns:
        The IDs of the packable transformations.
    """
    return await transformation_db.list_transformation_ids(TransformationStatus.ACTIVE)


async def pack_transformation(
    transformation_id: AnyUUID,
    *,
    transformation_db: TransformationDB,
    flush: bool = False,
    max_inputs: int,
) -> PackingSummary:
    """Run a transformation's packer once and apply what it proposes.

    Each batch of proposals is written in its own transaction (DX-ADR-006),
    opened here at ``READ COMMITTED``, so that locking reads and writes take
    no gap locks: a batch that fails is rolled back, the ones before it stay.

    Runs for one transformation must not overlap; the packer task holds a
    mutex for this. Inputs the packer holds back are locked only until the
    batch that claimed them commits, so a second run could take them, and the
    first would then fail when it writes them.

    Args:
        transformation_id: The transformation to pack.
        transformation_db: Database, not entered by the caller.
        flush: Ask the packer to also pack groups it would hold back as too
            small.
        max_inputs: Maximum number of inputs offered to the packer.

    Returns:
        Summary of what the packer did: the parcels created, and how many
        inputs ended up in each state.

    Raises:
        NotImplementedError: For data transformations and data parcels, which
            the core does not support yet.
        ValueError: If the packer proposes an input it was not offered, or the
            same input twice.
        TypeError: If the packer yields something that is not a proposal.
        ConfigurationError: If the packer cannot be loaded (see
            ``load_plugin``) or its arguments are invalid.
        InputStatusConflictError: If an input is no longer ``Unassigned``
            when its batch is written.
        TransformationNotFoundError: If the transformation does not exist.
    """
    async with transformation_db:
        await transformation_db.use_read_committed()
        transformation = await transformation_db.get_transformation(transformation_id)
        if transformation["status"] != TransformationStatus.ACTIVE:
            return PackingSummary(skipped=True)
        if transformation["kind"] != TransformationKind.COMPUTE:
            raise NotImplementedError(
                "Packing data transformations is not supported yet"
            )
        input_overview = await transformation_db.get_input_overview(transformation_id)
        process_id, template = await transformation_db.get_compute_facet(
            transformation_id
        )

    packer_name = transformation["packer"]
    plugin, _ = load_plugin(PACKER_KIND, packer_name)
    try:
        packer_args = validate_plugin_args(
            PACKER_KIND, packer_name, transformation["packer_args"]
        )
    except ValidationError as e:
        raise ConfigurationError(
            f"Invalid arguments for packer {packer_name!r} "
            f"of transformation {transformation_id}: {e}"
        ) from e
    feeder_active = (
        transformation["feeder"] is not None and transformation["feeder_enabled"]
    )

    now = datetime.now(tz=timezone.utc)
    claimed: set[AnyUUID] = set()

    async def claim() -> AsyncGenerator[PackerInput, None]:
        after = None
        while len(claimed) < max_inputs:
            limit = min(CLAIM_BATCH_SIZE, max_inputs - len(claimed))
            page = await transformation_db.claim_unassigned_inputs(
                transformation_id,
                now=now,
                after_input_id=after,
                limit=limit,
            )
            for packer_input in page:
                claimed.add(packer_input.input_id)
                yield packer_input
            if len(page) < limit:
                return
            after = page[-1].input_id

    proposals = plugin(
        packer_args=packer_args,
        inputs=claim(),
        flush=flush,
        feeder_active=feeder_active,
        input_overview=input_overview,
    )

    summary = PackingSummary()
    used: set[AnyUUID] = set()
    # Requirement sets inserted by an earlier batch
    stored_requirements: set[bytes] = set()

    def consume(input_ids: list[AnyUUID]) -> None:
        """Record the inputs a proposal uses, rejecting any it may not use.

        The plugin should only propose inputs it was offered, and each one at most
        once. A packer is extension code, so its proposals are not trusted: each
        input must be one offered in this run, and appear in one proposal only.

        Raises:
            ValueError: If an input was not offered, or was already used.
        """
        for input_id in input_ids:
            if input_id not in claimed:
                raise ValueError(f"Packer proposed input {input_id} it was not offered")
            if input_id in used:
                raise ValueError(f"Packer proposed input {input_id} twice")
            used.add(input_id)

    async def apply(batch: _Batch, proposal: PackerProposal) -> None:
        match proposal:
            case ComputeParcel():
                # Written only with its batch: copy it, so a packer changing
                # it after the yield cannot change what is written
                proposal = proposal.model_copy(deep=True)
                consume(proposal.input_ids)
                requirements = recursive_merge(template, proposal.requirements or {})
                requirements_id = hash_json(requirements) if requirements else None
                if requirements_id and requirements_id not in stored_requirements:
                    batch.requirements[requirements_id] = requirements
                batch.parcels.append(
                    NewComputeParcel(
                        parcel_id=uuid7(),
                        requirements_id=requirements_id,
                        parameters=proposal.parameters,
                        annotations=proposal.metadata,
                        input_ids=list(proposal.input_ids),
                    )
                )
            case BadInput():
                consume([proposal.input_id])
                batch.problematic[proposal.input_id] = proposal.reason
            case DelayInput():
                consume(proposal.input_ids)
                await transformation_db.delay_inputs(
                    transformation_id, proposal.input_ids, proposal.delay_until
                )
                batch.delays += 1
                summary.inputs_delayed += len(proposal.input_ids)
            case DataParcel():
                raise NotImplementedError("Data parcels are not supported yet")
            case _:
                raise TypeError(f"Packer yielded {proposal!r}, not a proposal")

    async def write(batch: _Batch) -> None:
        await transformation_db.insert_requirements(batch.requirements)
        stored_requirements.update(batch.requirements)
        await transformation_db.insert_compute_parcels(
            transformation_id, process_id, batch.parcels
        )
        await transformation_db.set_inputs_problematic(
            transformation_id, batch.problematic, author=PACKER_AUTHOR
        )
        summary.parcels_created += len(batch.parcels)
        summary.inputs_assigned += sum(len(p.input_ids) for p in batch.parcels)
        summary.inputs_problematic += len(batch.problematic)

    finished = False
    while not finished:
        # One transaction per batch: leaving the block commits it, which also
        # releases the row locks claimed so far, or rolls it back on an error.
        # It runs at READ COMMITTED, set before its first statement, which is
        # the last point at which the isolation level can still be changed.
        # Breaking out of the loop leaves the packer paused, and the next batch
        # resumes it where it stopped.
        async with transformation_db:
            await transformation_db.use_read_committed()
            batch = _Batch()
            finished = True
            async for proposal in proposals:
                await apply(batch, proposal)
                if len(batch) >= PARCEL_BATCH_SIZE:
                    finished = False
                    break
            await write(batch)

    # Inputs the packer held back stay Unassigned; their locks went at commit
    summary.inputs_left = len(claimed) - len(used)
    logger.info("Packed transformation %s: %s", transformation_id, summary)
    return summary
