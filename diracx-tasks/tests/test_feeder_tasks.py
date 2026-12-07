"""Tests for the transformation feeder tasks."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import event, func, insert, select
from uuid_utils import UUID, uuid7

from diracx.core.exceptions import ConfigurationError, InvalidFeederStateError
from diracx.core.models.transformation import (
    InputStatus,
    TransformationKind,
    TransformationStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.schema import Inputs, Ownership, Transformations
from diracx.tasks.transformations import FeederSweepTask, FeedTransformationTask
from diracx.tasks.transformations import feeder as feeder_module


@pytest.fixture
async def transformation_db():
    db = TransformationDB("sqlite+aiosqlite:///:memory:")
    async with db.engine_context():
        event.listen(
            db.engine.sync_engine,
            "connect",
            lambda dbapi_conn, _: dbapi_conn.cursor().execute("PRAGMA foreign_keys=ON"),
        )
        async with db.engine.begin() as conn:
            await conn.run_sync(db.metadata.create_all)
            await db.post_create(conn)
        yield db


async def add_transformation(
    db: TransformationDB,
    *,
    status: TransformationStatus = TransformationStatus.ACTIVE,
    feeder: str | None = "Integer",
    feeder_args: dict[str, Any] | None = None,
    feeder_state: dict[str, Any] | None = None,
    feeder_enabled: bool = True,
) -> UUID:
    """Insert a transformation fed by the ``Integer`` feeder, unless told otherwise."""
    ownership_id, transformation_id = uuid7(), uuid7()
    await db.conn.execute(
        insert(Ownership).values(ownership_id=ownership_id, vo="lhcb", sub="me")
    )
    await db.conn.execute(
        insert(Transformations).values(
            transformation_id=transformation_id,
            ownership_id=ownership_id,
            type="MCSimulation",
            kind=TransformationKind.COMPUTE,
            status=status,
            feeder=feeder,
            feeder_args={"max_count": 3} if feeder_args is None else feeder_args,
            feeder_state=feeder_state,
            feeder_enabled=feeder_enabled,
            packer="FixedSize",
        )
    )
    return transformation_id


async def count_inputs(db: TransformationDB, transformation_id: UUID) -> int:
    return await db.conn.scalar(
        select(func.count()).where(
            Inputs.transformation_id == transformation_id,
            Inputs.status == InputStatus.UNASSIGNED,
        )
    )


async def feed(transformation_db: TransformationDB, transformation_id: UUID) -> bool:
    task = FeedTransformationTask(transformation_id=str(transformation_id))
    return await task.execute(transformation_db)


@pytest.fixture
def scheduled(monkeypatch) -> list[str]:
    """Capture the feeder runs the sweep schedules."""
    calls: list[str] = []

    async def fake_schedule(self, *, at_time=None, labels=None):
        calls.append(self.transformation_id)
        return "task-id"

    monkeypatch.setattr(FeedTransformationTask, "schedule", fake_schedule)
    return calls


def test_settings_are_validated():
    with pytest.raises(ValidationError):
        feeder_module.FeederSettings(interval_seconds=0)


async def test_sweep_schedules_one_run_per_feedable_transformation(
    transformation_db: TransformationDB, scheduled
):
    async with transformation_db as db:
        feedable = await add_transformation(db)
        await add_transformation(db, status=TransformationStatus.NEW)
        await add_transformation(db, feeder_enabled=False)
        await add_transformation(db, feeder=None)

    async with transformation_db as db:
        assert await FeederSweepTask().execute(db) == 1
    assert scheduled == [str(feedable)]


async def test_sweep_does_nothing_without_feedable_transformations(
    transformation_db: TransformationDB, scheduled
):
    async with transformation_db as db:
        assert await FeederSweepTask().execute(db) == 0
    assert scheduled == []


def test_feed_locks_the_feeder_and_shares_the_status():
    transformation_id = str(uuid7())
    locks = FeedTransformationTask(transformation_id=transformation_id).execution_locks
    assert [lock.redis_key for lock in locks] == [
        f"lock:mutex:transformation:{transformation_id}:feeder",
        f"lock:rw:transformation:{transformation_id}:status",
    ]


async def test_feed_runs_the_feeder_until_exhausted(
    transformation_db: TransformationDB,
):
    async with transformation_db as db:
        transformation_id = await add_transformation(db)

    assert await feed(transformation_db, transformation_id) is True

    async with transformation_db as db:
        assert await count_inputs(db, transformation_id) == 3
        transformation = await db.get_transformation(transformation_id)
    assert transformation["feeder_state"] == {"next_seed": 3}
    assert transformation["feeder_enabled"] is False

    # A run scheduled before the feeder was disabled finds nothing to do
    assert await feed(transformation_db, transformation_id) is False
    async with transformation_db as db:
        assert await count_inputs(db, transformation_id) == 3


async def test_feed_resumes_from_the_bookmark(transformation_db: TransformationDB):
    async with transformation_db as db:
        transformation_id = await add_transformation(
            db, feeder_args={"max_count": 5}, feeder_state={"next_seed": 3}
        )

    assert await feed(transformation_db, transformation_id) is True

    async with transformation_db as db:
        assert await count_inputs(db, transformation_id) == 2
        transformation = await db.get_transformation(transformation_id)
    assert transformation["feeder_state"] == {"next_seed": 5}


@pytest.mark.parametrize(
    "columns",
    [
        {"status": TransformationStatus.PAUSED},
        {"feeder_enabled": False},
        {"feeder": None},
    ],
    ids=["not-active", "feeder-disabled", "no-feeder"],
)
async def test_feed_skips_a_transformation_no_longer_feedable(
    transformation_db: TransformationDB, columns
):
    async with transformation_db as db:
        transformation_id = await add_transformation(db, **columns)

    assert await feed(transformation_db, transformation_id) is False
    async with transformation_db as db:
        assert await count_inputs(db, transformation_id) == 0


async def test_feed_skips_a_missing_transformation(
    transformation_db: TransformationDB,
):
    assert await feed(transformation_db, uuid7()) is False


async def test_feed_unknown_feeder_is_a_configuration_error(
    transformation_db: TransformationDB,
):
    async with transformation_db as db:
        transformation_id = await add_transformation(db, feeder="DoesNotExist")

    with pytest.raises(ConfigurationError, match="No feeder named 'DoesNotExist'"):
        await feed(transformation_db, transformation_id)


async def test_feed_invalid_arguments_are_a_configuration_error(
    transformation_db: TransformationDB,
):
    async with transformation_db as db:
        transformation_id = await add_transformation(db, feeder_args={"max_count": 0})

    with pytest.raises(
        ConfigurationError, match="Invalid arguments for feeder 'Integer'"
    ) as e:
        await feed(transformation_db, transformation_id)
    assert isinstance(e.value.__cause__, ValidationError)


async def test_feed_unreadable_bookmark_is_reported(
    transformation_db: TransformationDB,
):
    async with transformation_db as db:
        transformation_id = await add_transformation(
            db, feeder_state={"next_seed": "3"}
        )

    with pytest.raises(InvalidFeederStateError):
        await feed(transformation_db, transformation_id)
    async with transformation_db as db:
        assert await count_inputs(db, transformation_id) == 0


@pytest.mark.parametrize(
    ("exception", "retried"),
    [
        (ConfigurationError("No feeder named 'Typo'"), False),
        (InvalidFeederStateError({"next_seed": "3"}), False),
        (RuntimeError("Database went away"), True),
    ],
    ids=["configuration", "bookmark", "transient"],
)
def test_feed_is_retried_only_after_a_transient_error(exception, retried):
    retry_at = FeedTransformationTask.retry_policy.schedule_retry(1, exception)
    assert (retry_at is not None) is retried
