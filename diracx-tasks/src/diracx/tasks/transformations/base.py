"""Shared base for the tasks that run transformation plugins (DX-ADR-006).

* :class:`TransformationRunTask` holds what the feeder and packer run tasks
  have in common: the transformation id, the locks and the retry policy;
* :class:`TransformationRunRetryPolicy` decides whether a failed run is
  retried.
"""

from __future__ import annotations

import dataclasses
from datetime import datetime
from typing import ClassVar

from uuid_utils import UUID

from diracx.core.exceptions import (
    ConfigurationError,
    InvalidFeederStateError,
)
from diracx.tasks.plumbing.base_task import BaseTask
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.lock_registry import TRANSFORMATION
from diracx.tasks.plumbing.locks import BaseLock, MutexLock, SharedRWLock
from diracx.tasks.plumbing.retry_policies import ExponentialBackoff


class TransformationRunRetryPolicy(ExponentialBackoff):
    """Retry a transformation run, unless retrying cannot change its outcome.

    The errors in ``permanent_errors`` fail the same way on every attempt: they
    need an operator, not a retry. By default these are a missing or broken
    plugin, invalid arguments, an unreadable bookmark, and a plugin yielding
    something other than a proposal. Anything else is retried with exponential
    backoff. Subclasses can extend the tuple with permanent errors of their own.
    """

    permanent_errors: ClassVar[tuple[type[Exception], ...]] = (
        ConfigurationError,
        InvalidFeederStateError,
        TypeError,
    )

    def schedule_retry(self, attempt: int, exception: Exception) -> datetime | None:
        """Schedule a retry with exponential backoff, or none for a permanent error.

        Args:
            attempt: The current retry attempt number (starting from 1).
            exception: The exception that made the run fail.

        Returns:
            The time of the next retry, or None if the run is not retried.
        """
        if isinstance(exception, self.permanent_errors):
            return None
        return super().schedule_retry(attempt, exception)


@dataclasses.dataclass
class TransformationRunTask(BaseTask):
    """Base class for tasks that run one transformation's plugin once.

    Subclasses must define ``role`` and an ``async def execute(self, ...)``
    method, whose signature determines the dependencies the worker injects
    (see :class:`~diracx.tasks.plumbing.base_task.BaseTask`).

    The transformation may have changed, or been deleted, since the sweep
    listed it: ``execute`` must do nothing, rather than fail, for one that
    may no longer be run or no longer exists.

    Attributes:
        role: The kind of run, such as ``"feeder"`` or ``"packer"``. Runs with
            different roles can work on one transformation in parallel.
        transformation_id: The UUID of the transformation to run, as a string.
    """

    priority = Priority.NORMAL
    size = Size.MEDIUM
    retry_policy = TransformationRunRetryPolicy(base_delay_seconds=30, max_retries=3)

    # Scopes the mutex in execution_locks; set by each subclass
    role: ClassVar[str]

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
        """Return the locks a run holds on its transformation.

        The two locks guard different things, following the scheme agreed
        in https://github.com/DIRACGrid/diracx/pull/1102#discussion_r4349787615:

        - ``MutexLock(TRANSFORMATION, id, role)`` keeps two runs of the same
          role for one transformation apart: two packers would claim the same
          ``Unassigned`` inputs, and two feeders would resume from the same
          bookmark. It is scoped to the role so that a transformation's
          feeder and packer run alongside instead of waiting for each other.
        - ``SharedRWLock(TRANSFORMATION, id, "status")`` keeps the
          transformation's status from changing under a run. Every role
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
            The role's mutex and the shared side of the status lock.
        """
        return [
            MutexLock(TRANSFORMATION, self.transformation_id, self.role),
            SharedRWLock(TRANSFORMATION, self.transformation_id, "status"),
        ]
