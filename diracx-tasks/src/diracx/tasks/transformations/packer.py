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
from typing import Annotated, Any

from pydantic import PositiveInt
from uuid_utils import UUID

from diracx.core.exceptions import ConfigurationError, TransformationNotFoundError
from diracx.core.models.transformation import PackingSummary
from diracx.core.settings import ServiceSettingsBase
from diracx.db.sql import TransformationDB
from diracx.logic.transformations import (
    list_packable_transformation_ids,
    pack_transformation,
)
from diracx.tasks.plumbing.base_task import BaseTask, PeriodicBaseTask
from diracx.tasks.plumbing.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.lock_registry import TRANSFORMATION
from diracx.tasks.plumbing.locks import BaseLock, MutexLock, SharedRWLock
from diracx.tasks.plumbing.retry_policies import ExponentialBackoff
from diracx.tasks.plumbing.schedules import IntervalSeconds

logger = logging.getLogger(__name__)


class PackerSettings(ServiceSettingsBase):
    """Settings controlling the transformation packer."""

    model_config = ServiceSettingsBase.model_config | {
        "env_prefix": "DIRACX_TASKS_PACKER_",
        "use_attribute_docstrings": True,
    }

    enabled: bool = False
    """Whether the packer sweep is scheduled automatically."""

    interval_seconds: PositiveInt = 60
    """How often the sweep schedules a packer run for each active transformation."""

    max_inputs_per_invocation: PositiveInt = 100_000
    """Maximum number of inputs offered to a packer in one run.

    Bounds a run's memory: about 200 bytes per input in the core, plus about
    1 KB for each input the packer keeps.
    """


_settings = PackerSettings()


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
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    _enabled = _settings.enabled
    default_schedule = IntervalSeconds(_settings.interval_seconds)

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
class PackTransformationTask(BaseTask):
    """Run one transformation's packer once, with ``pack_transformation``.

    The transformation may have changed since the sweep listed it: a run for
    one that is no longer ``Active``, or that was deleted, does nothing.

    Attributes:
        transformation_id: The transformation to pack.
        flush: Ask the packer to also pack groups it would hold back.
    """

    priority = Priority.NORMAL
    size = Size.MEDIUM
    retry_policy = PackerRetryPolicy(base_delay_seconds=30, max_retries=3)

    # Kept as a string: task arguments are serialised with msgpack, which
    # does not know UUIDs
    transformation_id: str
    flush: bool = False

    def __post_init__(self) -> None:
        """Write ``transformation_id`` in the canonical form of its UUID.

        The lock keys are built from the string, so two spellings of one
        UUID, such as upper case or without hyphens, would otherwise take
        different locks on the same transformation.
        """
        self.transformation_id = str(UUID(self.transformation_id))

    @property
    def execution_locks(self) -> list[BaseLock]:
        """Return the locks a packer run holds on its transformation.

        The two locks guard different things, following the scheme agreed
        in https://github.com/DIRACGrid/diracx/pull/1102#discussion_r4349787615:

        - ``MutexLock(TRANSFORMATION, id, "packer")`` keeps two packer runs
          for one transformation apart: both would claim the same
          ``Unassigned`` inputs. It is scoped to the packer so that the
          transformation's feeder, which takes its own ``"feeder"`` mutex,
          runs alongside instead of waiting for it.
        - ``SharedRWLock(TRANSFORMATION, id, "status")`` keeps the
          transformation's status from changing under a run. The feeder
          takes the same shared side, and readers do not block each other.
          Code that changes the status (operations such as a Pause, hooks,
          drain or finalize sweeps, actions) is to take
          ``ExclusiveRWLock(TRANSFORMATION, id, "status")``, so it waits for
          runs in progress to end and new runs wait for it.

        Nothing takes the exclusive side yet. The first to take it will
        likely be the task that applies the operations the ``Active`` hooks
        return, such as a Pause (#1241); moving a drained transformation to
        ``Finalizing`` would take it too. ``SharedRWLock`` must first
        recover from a reader that crashed (#1142). Until then the status
        is read once, without locking the row, when a run starts, so a
        status change made during a run is seen only by the next one.

        Returns:
            The packer mutex and the shared side of the status lock.
        """
        return [
            MutexLock(TRANSFORMATION, self.transformation_id, "packer"),
            SharedRWLock(TRANSFORMATION, self.transformation_id, "status"),
        ]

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
                max_inputs=_settings.max_inputs_per_invocation,
            )
        except TransformationNotFoundError:
            logger.info(
                "Transformation %s no longer exists, skipping", self.transformation_id
            )
            summary = PackingSummary(skipped=True)
        return summary.model_dump()
