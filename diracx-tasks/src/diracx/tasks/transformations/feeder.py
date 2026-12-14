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
from datetime import datetime
from typing import Annotated

from pydantic import PositiveInt
from uuid_utils import UUID

from diracx.core.exceptions import (
    ConfigurationError,
    InvalidFeederStateError,
    TransformationNotFoundError,
)
from diracx.core.settings import ServiceSettingsBase
from diracx.db.sql import TransformationDB
from diracx.logic.transformations import (
    feed_transformation,
    list_feedable_transformation_ids,
)
from diracx.tasks.plumbing.base_task import BaseTask, PeriodicBaseTask
from diracx.tasks.plumbing.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.lock_registry import TRANSFORMATION
from diracx.tasks.plumbing.locks import BaseLock, MutexLock, SharedRWLock
from diracx.tasks.plumbing.retry_policies import ExponentialBackoff
from diracx.tasks.plumbing.schedules import IntervalSeconds

logger = logging.getLogger(__name__)


class FeederSettings(ServiceSettingsBase):
    """Settings controlling the transformation feeders."""

    model_config = ServiceSettingsBase.model_config | {
        "env_prefix": "DIRACX_TASKS_FEEDER_",
        "use_attribute_docstrings": True,
    }

    enabled: bool = False
    """Whether the feeder sweep is scheduled automatically."""

    interval_seconds: PositiveInt = 60
    """How often the sweep schedules a feeder run for each feedable transformation."""


_settings = FeederSettings()


class FeederRetryPolicy(ExponentialBackoff):
    """Retry a feeder run, unless retrying cannot change its outcome.

    A missing or broken plugin, invalid arguments, an unreadable bookmark and
    a feeder yielding something other than a proposal fail the same way on
    every attempt: they need an operator, not a retry.
    """

    def schedule_retry(self, attempt: int, exception: Exception) -> datetime | None:
        """Schedule a retry with exponential backoff, or none for a permanent error.

        Args:
            attempt: The current retry attempt number (starting from 1).
            exception: The exception that made the run fail.

        Returns:
            The time of the next retry, or None if the run is not retried.
        """
        if isinstance(
            exception,
            (
                ConfigurationError,
                InvalidFeederStateError,
                TypeError,
            ),
        ):
            return None
        return super().schedule_retry(attempt, exception)


@dataclasses.dataclass
class FeederSweepTask(PeriodicBaseTask):
    """Schedule one feeder run per feedable transformation.

    A transformation is feedable when it is ``Active``, has a feeder, and that
    feeder is enabled. Each run holds a mutex on its transformation, so many
    transformations are fed in parallel while no two runs for one overlap.
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    _enabled = _settings.enabled
    default_schedule = IntervalSeconds(_settings.interval_seconds)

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
class FeedTransformationTask(BaseTask):
    """Run one transformation's feeder once, with ``feed_transformation``.

    The transformation may have changed since the sweep listed it: a run for
    one that is no longer ``Active``, whose feeder is no longer enabled, or
    that no longer exists, does nothing.
    """

    priority = Priority.NORMAL
    size = Size.MEDIUM
    retry_policy = FeederRetryPolicy(base_delay_seconds=30, max_retries=3)

    # Kept as a string: task arguments are serialised with msgpack, which
    # does not know UUIDs
    transformation_id: str

    def __post_init__(self) -> None:
        """Write ``transformation_id`` in the canonical form of its UUID.

        The lock keys are built from the string, so two spellings of one
        UUID, such as upper case or without hyphens, would otherwise take
        different locks on the same transformation.
        """
        self.transformation_id = str(UUID(self.transformation_id))

    @property
    def execution_locks(self) -> list[BaseLock]:
        """Return the locks a feeder run holds on its transformation.

        The mutex keeps two feeder runs for one transformation apart while
        letting its packer run alongside; the shared status lock holds off
        status changes, which take the exclusive side, until the run ends.

        Returns:
            The feeder mutex and the shared status lock.
        """
        return [
            MutexLock(TRANSFORMATION, self.transformation_id, "feeder"),
            SharedRWLock(TRANSFORMATION, self.transformation_id, "status"),
        ]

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
