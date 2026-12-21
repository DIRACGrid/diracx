"""What the dummy compute backend does to parcels (DX-ADR-003, DX-ADR-005).

The dummy backend pretends to run parcels, for demo deployments. It stands in
for the dispatcher, which claims ``Unassigned`` parcels and hands them to a
backend, and for a real compute backend, which runs the work and reports the
outcome. Every parcel succeeds and produces no output files.

The tasks of ``diracx.tasks.transformations`` decide when these functions run.
"""

from __future__ import annotations

import logging

from uuid_utils import UUID

from diracx.core.models.search import ScalarSearchOperator, SortDirection
from diracx.core.models.transformation import ParcelStatus, TransformationKind
from diracx.core.models.types import AnyUUID
from diracx.db.sql import TransformationDB

from .parcels import set_parcel_status

logger = logging.getLogger(__name__)

# Recorded in Parcels.Backend, so the dummy's parcels can be told apart from
# those of real backends
DUMMY_BACKEND_NAME = "dummy"


async def submit_to_dummy_backend(
    limit: int, *, transformation_db: TransformationDB
) -> list[UUID]:
    """Claim ``Unassigned`` compute parcels and "submit" them to the dummy backend.

    Up to ``limit`` parcels are claimed, oldest first, and moved
    ``Unassigned -> Reserved -> Assigned`` in one transaction, opened and
    committed here: when this returns, the parcels are visible as
    ``Assigned``, so the caller can schedule their completion.

    Args:
        limit: Maximum number of parcels to submit.
        transformation_db: Database, not entered by the caller.

    Returns:
        The parcels that were submitted.
    """
    async with transformation_db:
        # The oldest first: the parcel identifier is a UUIDv7, so key order
        # is creation order, the order the dispatcher claims in (DX-ADR-003)
        _, parcels = await transformation_db.search_parcels(
            ["ParcelID"],
            [
                {
                    "parameter": "Status",
                    "operator": ScalarSearchOperator.EQUAL,
                    "value": ParcelStatus.UNASSIGNED,
                },
                {
                    "parameter": "Kind",
                    "operator": ScalarSearchOperator.EQUAL,
                    "value": TransformationKind.COMPUTE,
                },
            ],
            [{"parameter": "ParcelID", "direction": SortDirection.ASC}],
            per_page=limit,
            page=1,
        )
        parcel_ids = [parcel["ParcelID"] for parcel in parcels]
        if not parcel_ids:
            return []

        # Claim: only the parcels still Unassigned are reserved, so a
        # concurrent caller cannot claim the same ones
        reserved = await set_parcel_status(
            parcel_ids,
            ParcelStatus.UNASSIGNED,
            ParcelStatus.RESERVED,
            transformation_db=transformation_db,
            backend=DUMMY_BACKEND_NAME,
        )
        # Submit: a real backend's submit() would run here, and Reserved
        # would be committed on its own beforehand to bound what a crash
        # can double-submit (DX-ADR-003). Submitting to the dummy cannot
        # fail and has no side effect, so both steps share a transaction.
        submitted = await set_parcel_status(
            reserved,
            ParcelStatus.RESERVED,
            ParcelStatus.ASSIGNED,
            transformation_db=transformation_db,
        )

    logger.info("Submitted %d parcel(s) to the dummy backend", len(submitted))
    return submitted


async def complete_on_dummy_backend(
    parcel_id: AnyUUID, *, transformation_db: TransformationDB
) -> bool:
    """Simulate the successful completion of one parcel.

    The parcel is walked through ``Assigned -> Completing -> Done``, the path
    a real backend reporting success takes (DX-ADR-005). Reaching ``Done``
    moves the parcel's inputs to ``Processed``. Both steps are taken in the
    caller's transaction, so a failure leaves the parcel ``Assigned``.

    Args:
        parcel_id: The parcel to complete.
        transformation_db: Database, in a transaction of the caller.

    Returns:
        True if the parcel was completed, False if it was no longer
        ``Assigned`` and was skipped.
    """
    logger.info("Simulating the completion of parcel %s", parcel_id)
    # The backend reports the work finished...
    completing = await set_parcel_status(
        [parcel_id],
        ParcelStatus.ASSIGNED,
        ParcelStatus.COMPLETING,
        transformation_db=transformation_db,
    )
    if not completing:
        # Already completed by an earlier run, or moved by someone else
        # (an operator, a cancellation): nothing left for the dummy to do
        logger.info("Parcel %s is no longer Assigned, skipping", parcel_id)
        return False
    # ...and, there being no outputs to register, the outcome is recorded
    await set_parcel_status(
        completing,
        ParcelStatus.COMPLETING,
        ParcelStatus.DONE,
        transformation_db=transformation_db,
    )
    return True
