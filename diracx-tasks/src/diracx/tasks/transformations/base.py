"""Shared base class for per-transformation run tasks (DX-ADR-006)."""

from __future__ import annotations

import dataclasses
from typing import ClassVar

from uuid_utils import UUID

from diracx.tasks.plumbing.base_task import BaseTask
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.lock_registry import TRANSFORMATION
from diracx.tasks.plumbing.locks import BaseLock, MutexLock, SharedRWLock


@dataclasses.dataclass
class TransformationRunTask(BaseTask):
    """Base class for tasks that run once against a single transformation.

    Subclasses declare a ``role`` (e.g. ``"feeder"`` or ``"packer"``), a
    ``retry_policy``, and their ``execute`` method.

    Attributes:
        role: Role name scoping the per-transformation mutex so different
            roles (feeder, packer) can run concurrently on one transformation.
        transformation_id: The transformation UUID, kept as a string for
            msgpack serialization and canonicalized in ``__post_init__``.
    """

    priority = Priority.NORMAL
    size = Size.MEDIUM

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
        """Return the locks a transformation run holds on its transformation.

        The two locks guard different things, following the scheme agreed
        in https://github.com/DIRACGrid/diracx/pull/1102#discussion_r4349787615:

        - ``MutexLock(TRANSFORMATION, id, self.role)`` keeps two runs of the
          same role for one transformation apart while letting other roles
          (e.g. feeder and packer) run alongside each other.
        - ``SharedRWLock(TRANSFORMATION, id, "status")`` keeps the
          transformation's status from changing under a run. All run roles
          take the same shared side, and readers do not block each other.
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
            The role-scoped mutex and the shared side of the status lock.
        """
        return [
            MutexLock(TRANSFORMATION, self.transformation_id, self.role),
            SharedRWLock(TRANSFORMATION, self.transformation_id, "status"),
        ]
