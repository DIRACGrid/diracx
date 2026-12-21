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
from datetime import datetime
from typing import Annotated, Any, ClassVar

from uuid_utils import UUID

from diracx.core.exceptions import ConfigurationError, TransformationNotFoundError
from diracx.core.models.transformation import PackingSummary
from diracx.db.sql import TransformationDB
from diracx.logic.transformations import (
    list_packable_transformation_ids,
    pack_transformation,
)
from diracx.tasks.plumbing.base_task import PeriodicBaseTask
from diracx.tasks.plumbing.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.retry_policies import ExponentialBackoff
from diracx.tasks.plumbing.schedules import IntervalSeconds

from .base import TransformationRunTask

logger = logging.getLogger(__name__)


class PackerRetryPolicy(ExponentialBackoff):
    """Retry a packer run, unless retrying cannot change its outcome.

    A missing or broken plugin, invalid arguments, an unsupported
    transformation or parcel kind, and a packer yielding something other
    than a valid proposal fail the same way on every attempt: they need an
    operator, not a retry. Anything else, such as an input that changed
    status under the run, is retried with exponential backoff.
    """

    def schedule_retry(self, attempt: int, exception: Exception) -> datetime | None:
        """Schedule a retry with exponential backoff, or none for a permanent error.

        Args:
            attempt: The current retry attempt number (starting from 1).
            exception: The exception that made the run fail.

        Returns:
            The time of the next retry, or None if the run is not retried.
        """
        permanent = (ConfigurationError, NotImplementedError, TypeError, ValueError)
        if isinstance(exception, permanent):
            return None
        return super().schedule_retry(attempt, exception)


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
        transformation_id: The transformation to pack.
        flush: Ask the packer to also pack groups it would hold back.
    """

    role: ClassVar[str] = "packer"
    retry_policy = PackerRetryPolicy(base_delay_seconds=30, max_retries=3)

    max_inputs_per_run: ClassVar[int] = 100_000
    """Maximum number of inputs offered to the packer in one run.

    Bounds a run's memory: about 200 bytes per input in the core, plus about
    1 KB for each input the packer keeps.
    """

    flush: bool = False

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
