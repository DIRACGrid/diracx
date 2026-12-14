"""Tests for the transformation packer tasks."""

from __future__ import annotations

from typing import get_args, get_type_hints
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError
from uuid_utils import UUID, uuid7

from diracx.core.exceptions import (
    ConfigurationError,
    InputStatusConflictError,
    TransformationNotFoundError,
)
from diracx.core.models.transformation import PackingSummary, TransformationStatus
from diracx.tasks.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.factory import load_task_registry
from diracx.tasks.plumbing.lock_registry import TRANSFORMATION
from diracx.tasks.plumbing.locks import ExclusiveRWLock, MutexLock, SharedRWLock
from diracx.tasks.transformations import PackerSweepTask, PackTransformationTask
from diracx.tasks.transformations import packer as packer_module


def test_tasks_are_registered():
    registry = load_task_registry()
    assert registry["transformations:PackerSweepTask"] is PackerSweepTask
    assert registry["transformations:PackTransformationTask"] is PackTransformationTask


def test_task_metadata():
    assert PackerSweepTask.priority == Priority.BACKGROUND
    assert PackerSweepTask.size == Size.SMALL
    assert PackerSweepTask._enabled is False
    assert PackTransformationTask.retry_policy.max_retries == 3
    assert PackTransformationTask.dlq_eligible is False


def test_serialize_round_trip():
    task = PackTransformationTask(transformation_id=str(uuid7()), flush=True)
    assert PackTransformationTask(*task.serialize()) == task


def test_pack_task_takes_a_packer_mutex_and_a_shared_status_lock():
    first, second = str(uuid7()), str(uuid7())
    mutex, status = PackTransformationTask(transformation_id=first).execution_locks
    assert isinstance(mutex, MutexLock)
    assert mutex.redis_key == f"lock:mutex:transformation:{first}:packer"
    assert isinstance(status, SharedRWLock)
    assert status.redis_key == f"lock:rw:transformation:{first}:status"
    # A status change takes the exclusive side of the same lock
    assert ExclusiveRWLock(TRANSFORMATION, first, "status").redis_key == (
        status.redis_key
    )
    other_mutex, other_status = PackTransformationTask(
        transformation_id=second
    ).execution_locks
    assert other_mutex.redis_key != mutex.redis_key
    assert other_status.redis_key != status.redis_key


@pytest.mark.parametrize(
    "spelling",
    [str.upper, lambda s: s.replace("-", ""), lambda s: "{" + s + "}"],
)
def test_pack_task_locks_one_spelling_of_the_transformation_id(spelling):
    canonical = str(uuid7())
    task = PackTransformationTask(transformation_id=spelling(canonical))
    assert task.transformation_id == canonical
    assert [lock.redis_key for lock in task.execution_locks] == [
        lock.redis_key
        for lock in PackTransformationTask(transformation_id=canonical).execution_locks
    ]


def test_pack_task_rejects_an_id_that_is_not_a_uuid():
    with pytest.raises(ValueError):
        PackTransformationTask(transformation_id="not-a-uuid")


def test_settings_must_be_positive():
    with pytest.raises(ValidationError):
        packer_module.PackerSettings(interval_seconds=0)
    with pytest.raises(ValidationError):
        packer_module.PackerSettings(max_inputs_per_invocation=0)


async def test_sweep_schedules_one_task_per_active_transformation(monkeypatch):
    active = [uuid7(), uuid7()]
    scheduled = []

    async def fake_schedule(self, **kwargs):
        scheduled.append(self)
        return "task-id"

    monkeypatch.setattr(PackTransformationTask, "schedule", fake_schedule)
    transformation_db = AsyncMock()
    transformation_db.list_transformation_ids.return_value = active

    assert await PackerSweepTask().execute(transformation_db) == 2

    # Only Active transformations are listed
    transformation_db.list_transformation_ids.assert_awaited_once_with(
        TransformationStatus.ACTIVE
    )
    assert scheduled == [
        PackTransformationTask(transformation_id=str(transformation_id))
        for transformation_id in active
    ]


async def test_sweep_ends_its_transaction_before_scheduling(monkeypatch):
    """The sweep must not hold a transaction open while it talks to Redis."""
    hints = get_type_hints(PackerSweepTask.execute, include_extras=True)
    markers = get_args(hints["transformation_db"])[1:]
    assert any(isinstance(m, NoTransaction) for m in markers)

    transformation_db = AsyncMock()
    transformation_db.list_transformation_ids.return_value = [uuid7(), uuid7()]
    transactions_ended = []

    async def fake_schedule(self, **kwargs):
        transactions_ended.append(transformation_db.__aexit__.await_count)
        return "task-id"

    monkeypatch.setattr(PackTransformationTask, "schedule", fake_schedule)

    await PackerSweepTask().execute(transformation_db)

    transformation_db.__aenter__.assert_awaited_once()
    # The transaction had already ended when each run was scheduled
    assert transactions_ended == [1, 1]


async def test_pack_task_delegates_to_logic(monkeypatch):
    pack_transformation = AsyncMock(
        return_value=PackingSummary(parcels_created=1, inputs_assigned=2)
    )
    monkeypatch.setattr(packer_module, "pack_transformation", pack_transformation)
    transformation_db = AsyncMock()
    transformation_id = uuid7()

    result = await PackTransformationTask(
        transformation_id=str(transformation_id), flush=True
    ).execute(transformation_db)

    assert result["parcels_created"] == 1
    assert result["inputs_assigned"] == 2
    pack_transformation.assert_awaited_once_with(
        UUID(str(transformation_id)),
        transformation_db=transformation_db,
        flush=True,
        max_inputs=packer_module._settings.max_inputs_per_invocation,
    )


@pytest.mark.parametrize(
    "exception",
    [
        ConfigurationError("no such packer"),
        NotImplementedError("data transformations"),
        TypeError("not a proposal"),
        ValueError("input not offered"),
    ],
)
def test_permanent_errors_are_not_retried(exception):
    assert PackTransformationTask.retry_policy.schedule_retry(1, exception) is None


def test_conflicts_are_retried():
    exception = InputStatusConflictError(uuid7())
    assert PackTransformationTask.retry_policy.schedule_retry(1, exception) is not None


def test_pack_task_leaves_transactions_to_the_packer():
    """The worker must not open a transaction: pack_transformation opens its own."""
    hints = get_type_hints(PackTransformationTask.execute, include_extras=True)
    markers = get_args(hints["transformation_db"])[1:]
    assert any(isinstance(m, NoTransaction) for m in markers)


async def test_pack_task_skips_a_removed_transformation(monkeypatch):
    transformation_id = uuid7()
    pack_transformation = AsyncMock(
        side_effect=TransformationNotFoundError(transformation_id)
    )
    monkeypatch.setattr(packer_module, "pack_transformation", pack_transformation)

    result = await PackTransformationTask(
        transformation_id=str(transformation_id)
    ).execute(AsyncMock())

    assert result == PackingSummary(skipped=True).model_dump()
