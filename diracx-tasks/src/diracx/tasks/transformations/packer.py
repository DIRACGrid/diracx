"""Tasks that run transformation packers (DX-ADR-006).

* :class:`PackerSweepTask` runs periodically and schedules one
  :class:`PackTransformationTask` per transformation whose packer may run;
* :class:`PackTransformationTask` runs one transformation's packer once.

The packing itself is ``diracx.logic.transformations``'s: these tasks decide
when it runs, which locks it holds, and whether a failed run is retried.
"""

from __future__ import annotations

import dataclasses
from datetime import datetime
from typing import Annotated, Any

from pydantic import PositiveInt
from uuid_utils import UUID

from diracx.core.exceptions import ConfigurationError, TransformationNotFoundError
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

    A missing transformation, a missing or broken plugin, invalid arguments,
    an unsupported transformation or parcel kind, and a packer yielding
    something other than a valid proposal fail the same way on every attempt:
    they need an operator, not a retry.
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
                NotImplementedError,
                TransformationNotFoundError,
                TypeError,
                ValueError,
            ),
        ):
            return None
        return super().schedule_retry(attempt, exception)


@dataclasses.dataclass
class PackerSweepTask(PeriodicBaseTask):
    """Schedule one packer run per ``Active`` transformation.

    Each run holds a mutex on its transformation, so many transformations
    are packed in parallel while no two runs for one overlap.
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    _enabled = _settings.enabled
    default_schedule = IntervalSeconds(_settings.interval_seconds)

    async def execute(self, transformation_db: TransformationDB) -> int:
        """Schedule a packer run for each packable transformation.

        Args:
            transformation_db: Transformation database.

        Returns:
            The number of packer runs scheduled.
        """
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
    one that is no longer ``Active`` does nothing.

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

    @property
    def execution_locks(self) -> list[BaseLock]:
        """Return the locks a packer run holds on its transformation.

        The mutex keeps two packer runs for one transformation apart while
        letting its feeder run alongside; the shared status lock holds off
        status changes, which take the exclusive side, until the run ends.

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
        summary = await pack_transformation(
            UUID(self.transformation_id),
            transformation_db=transformation_db,
            flush=self.flush,
            max_inputs=_settings.max_inputs_per_invocation,
        )
        return summary.model_dump()
