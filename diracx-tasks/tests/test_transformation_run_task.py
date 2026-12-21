"""Tests for the shared TransformationRunTask base class."""

from __future__ import annotations

from uuid_utils import uuid7

from diracx.tasks.plumbing.locks import MutexLock, SharedRWLock
from diracx.tasks.transformations import (
    FeedTransformationTask,
    PackTransformationTask,
    TransformationRunTask,
)


def test_feeder_and_packer_share_base_and_status_lock_with_distinct_mutexes():
    transformation_id = str(uuid7())

    feed_task = FeedTransformationTask(transformation_id=transformation_id)
    pack_task = PackTransformationTask(transformation_id=transformation_id)

    assert isinstance(feed_task, TransformationRunTask)
    assert isinstance(pack_task, TransformationRunTask)

    feed_mutex, feed_status = feed_task.execution_locks
    pack_mutex, pack_status = pack_task.execution_locks

    assert isinstance(feed_mutex, MutexLock)
    assert isinstance(pack_mutex, MutexLock)
    assert isinstance(feed_status, SharedRWLock)
    assert isinstance(pack_status, SharedRWLock)

    assert feed_status.redis_key == pack_status.redis_key
    assert feed_mutex.redis_key != pack_mutex.redis_key
    assert (
        feed_mutex.redis_key == f"lock:mutex:transformation:{transformation_id}:feeder"
    )
    assert (
        pack_mutex.redis_key == f"lock:mutex:transformation:{transformation_id}:packer"
    )
