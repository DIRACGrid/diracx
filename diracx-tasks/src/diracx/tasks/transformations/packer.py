"""Tasks that run transformation packers (DX-ADR-006).

* :class:`PackerSweepTask` runs periodically and schedules one
  :class:`PackTransformationTask` per transformation whose packer may run;
* :class:`PackTransformationTask` runs one transformation's packer once.

The packing itself is ``diracx.logic.transformations``'s: these tasks decide
when it runs, which locks it holds, and whether a failed run is retried.
"""

from __future__ import annotations

import dataclasses
import logging
from typing import Annotated, Any, ClassVar

from uuid_utils import UUID

from diracx.core.exceptions import TransformationNotFoundError
from diracx.core.models.transformation import PackingSummary
from diracx.db.sql import TransformationDB
from diracx.logic.transformations import (
    list_packable_transformation_ids,
    pack_transformation,
)
from diracx.tasks.plumbing.base_task import PeriodicBaseTask
from diracx.tasks.plumbing.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.schedules import IntervalSeconds

from .base import TransformationRunRetryPolicy, TransformationRunTask

logger = logging.getLogger(__name__)


class PackerRetryPolicy(TransformationRunRetryPolicy):
    """Extend `permanent_errors` to include ``ValueError`` and ``NotImplementedError``.

    The packing logic raises ``ValueError`` for an input that was not offered
    or was proposed twice, and ``NotImplementedError`` for an unsupported
    transformation or parcel kind. An input that changed status under the run
    raises neither, and is retried.
    """

    permanent_errors = (
        *TransformationRunRetryPolicy.permanent_errors,
        NotImplementedError,
        ValueError,
    )


@dataclasses.dataclass
class PackerSweepTask(PeriodicBaseTask):
    """Schedule one packer run per ``Active`` transformation.

    Each run holds its transformation's packer mutex, so different
    transformations, and a transformation's feeder, are worked on in
    parallel while two packer runs for one never overlap.

    Runs every 60 seconds. The schedule and whether the sweep runs are
    defaults that the configuration is meant to override (DX-ADR-001, #830).
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    default_schedule = IntervalSeconds(60)

    async def execute(
        self,
        # Only the listing needs the database: its transaction ends before
        # the runs are scheduled, so it is not held open while they are
        transformation_db: Annotated[TransformationDB, NoTransaction()],
    ) -> int:
        """Schedule a packer run for each packable transformation.

        Args:
            transformation_db: Transformation database, whose transaction is
                managed here.

        Returns:
            The number of packer runs scheduled.
        """
        async with transformation_db:
            transformation_ids = await list_packable_transformation_ids(
                transformation_db=transformation_db
            )
        for transformation_id in transformation_ids:
            await PackTransformationTask(
                transformation_id=str(transformation_id)
            ).schedule()
        return len(transformation_ids)


@dataclasses.dataclass
class PackTransformationTask(TransformationRunTask):
    """Run one transformation's packer once, with ``pack_transformation``.

    The transformation may have changed since the sweep listed it: a run for
    one that is no longer ``Active``, or that was deleted, does nothing.

    Attributes:
        flush: Ask the packer to also pack groups it would hold back.
        max_inputs_per_run: Maximum number of inputs offered to the packer
            in one run. Bounds a run's memory: about 200 bytes per input in
            the core, plus about 1 KB for each input the packer keeps.
    """

    flush: bool = False
    max_inputs_per_run: ClassVar[int] = 100_000
    role: ClassVar[str] = "packer"
    retry_policy = PackerRetryPolicy(base_delay_seconds=30, max_retries=3)

    async def execute(
        self,
        # pack_transformation opens one transaction per batch itself
        transformation_db: Annotated[TransformationDB, NoTransaction()],
    ) -> dict[str, Any]:
        """Run the packer and return what it did.

        Args:
            transformation_db: Transformation database, not entered: the
                packer opens its own transactions.

        Returns:
            The run's ``PackingSummary``, as a dict.
        """
        try:
            summary = await pack_transformation(
                UUID(self.transformation_id),
                transformation_db=transformation_db,
                flush=self.flush,
                max_inputs=self.max_inputs_per_run,
            )
        except TransformationNotFoundError:
            logger.info(
                "Transformation %s no longer exists, skipping", self.transformation_id
            )
            summary = PackingSummary(skipped=True)
        return summary.model_dump()
