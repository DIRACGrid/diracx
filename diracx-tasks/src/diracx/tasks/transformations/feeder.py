"""Tasks that run transformation feeders (DX-ADR-006).

* :class:`FeederSweepTask` runs periodically and schedules one
  :class:`FeedTransformationTask` per transformation whose feeder may run;
* :class:`FeedTransformationTask` runs one transformation's feeder once.

The feeding itself is ``diracx.logic.transformations``'s: these tasks decide
when it runs, which locks it holds, and whether a failed run is retried.
"""

from __future__ import annotations

import dataclasses
import logging
from typing import Annotated, ClassVar

from uuid_utils import UUID

from diracx.core.exceptions import (
    InvalidFeederStateError,
    TransformationNotFoundError,
)
from diracx.db.sql import TransformationDB
from diracx.logic.transformations import (
    feed_transformation,
    list_feedable_transformation_ids,
)
from diracx.tasks.plumbing.base_task import PeriodicBaseTask
from diracx.tasks.plumbing.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.schedules import IntervalSeconds

from .base import TransformationRunRetryPolicy, TransformationRunTask

logger = logging.getLogger(__name__)


class FeederRetryPolicy(TransformationRunRetryPolicy):
    """Extend `permanent_errors` to include ``InvalidFeederStateError``.

    A feeder raises ``InvalidFeederStateError`` when it cannot read its stored
    bookmark, such as when ``feeder_state`` is not in the shape the feeder
    writes. The bookmark stays the same between attempts, so a retry would
    fail the same way.
    """

    permanent_errors = (
        *TransformationRunRetryPolicy.permanent_errors,
        InvalidFeederStateError,
    )


@dataclasses.dataclass
class FeederSweepTask(PeriodicBaseTask):
    """Schedule one feeder run per feedable transformation.

    A transformation is feedable when it is ``Active``, has a feeder, and that
    feeder is enabled. Each run holds a mutex on its transformation, so many
    transformations are fed in parallel while no two runs for one overlap.

    Runs every 60 seconds.
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    default_schedule = IntervalSeconds(60)

    async def execute(self, transformation_db: TransformationDB) -> int:
        """Schedule a feeder run for each feedable transformation.

        Args:
            transformation_db: Transformation database.

        Returns:
            The number of feeder runs scheduled.
        """
        transformation_ids = await list_feedable_transformation_ids(transformation_db)
        for transformation_id in transformation_ids:
            await FeedTransformationTask(
                transformation_id=str(transformation_id)
            ).schedule()
        return len(transformation_ids)


@dataclasses.dataclass
class FeedTransformationTask(TransformationRunTask):
    """Run one transformation's feeder once, with ``feed_transformation``.

    The transformation may have changed since the sweep listed it: a run for
    one that is no longer ``Active``, whose feeder is no longer enabled, or
    that no longer exists, does nothing.
    """

    retry_policy = FeederRetryPolicy(base_delay_seconds=30, max_retries=3)
    role: ClassVar[str] = "feeder"

    async def execute(
        self,
        # feed_transformation opens its own transactions
        transformation_db: Annotated[TransformationDB, NoTransaction()],
    ) -> bool:
        """Run the transformation's feeder once.

        Args:
            transformation_db: Transformation database, not in a transaction.

        Returns:
            True if the feeder ran, False if the transformation was skipped,
            including when it no longer exists.
        """
        try:
            return await feed_transformation(
                transformation_db, UUID(self.transformation_id)
            )
        except TransformationNotFoundError:
            logger.info(
                "Transformation %s no longer exists, skipping", self.transformation_id
            )
            return False
