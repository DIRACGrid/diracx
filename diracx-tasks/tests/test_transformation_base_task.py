"""Tests for the Transformation Base Tasks."""

from __future__ import annotations

from uuid_utils import uuid7

from diracx.tasks.transformations import FeedTransformationTask, PackTransformationTask


def test_feeder_and_packer_share_only_the_status_lock():
    transformation_id = str(uuid7())
    feed_mutex, feed_status = FeedTransformationTask(transformation_id).execution_locks
    pack_mutex, pack_status = PackTransformationTask(transformation_id).execution_locks

    # Assert the mutex lock is different
    assert feed_mutex.redis_key != pack_mutex.redis_key

    # Assert the status lock is the same
    assert feed_status.redis_key == pack_status.redis_key
