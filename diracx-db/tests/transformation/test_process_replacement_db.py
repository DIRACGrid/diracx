"""Tests for the TransformationDB methods that replace a transformation's process."""

from __future__ import annotations

import pytest
from sqlalchemy import insert, select, update
from uuid_utils import uuid7

from diracx.core.hashing import hash_json
from diracx.core.models.transformation import (
    ParcelStatus,
    TransformationKind,
    TransformationStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import NewTransformation
from diracx.db.sql.transformation.schema import (
    ComputeParcels,
    ComputeTransformations,
    Parcels,
    TransformationLog,
    Transformations,
)

OLD_PROCESS = {"cwlVersion": "v1.2", "class": "CommandLineTool", "baseCommand": "a"}
NEW_PROCESS = {"cwlVersion": "v1.2", "class": "CommandLineTool", "baseCommand": "b"}
OLD, NEW = hash_json(OLD_PROCESS), hash_json(NEW_PROCESS)


async def add_paused_transformation(db: TransformationDB):
    """A paused transformation running OLD, with one parcel in each status."""
    transformation_id = uuid7()
    await db.insert_workgraph(
        workgraph_id=uuid7(),
        vo="lhcb",
        sub="lhcb:owner",
        type="MCSimulation",
        stripped_spec={},
        annotations=None,
        transformations=[
            NewTransformation(
                transformation_id=transformation_id,
                type="MCSimulation",
                packer="FixedSize",
                packer_args={"group_size": 1},
                feeder=None,
                feeder_args=None,
                annotations=None,
                process_id=OLD,
                requirements_template_id=None,
            )
        ],
    )
    await db.conn.execute(
        update(Transformations)
        .where(Transformations.transformation_id == transformation_id)
        .values(status=TransformationStatus.PAUSED)
    )
    parcels = {status: uuid7() for status in ParcelStatus}
    for status, parcel_id in parcels.items():
        await db.conn.execute(
            insert(Parcels).values(
                parcel_id=parcel_id,
                transformation_id=transformation_id,
                kind=TransformationKind.COMPUTE,
                status=status,
            )
        )
        await db.conn.execute(
            insert(ComputeParcels).values(parcel_id=parcel_id, process_id=OLD)
        )
    return transformation_id, parcels


@pytest.fixture
async def two_transformations(transformation_db: TransformationDB):
    async with transformation_db as db:
        await db.insert_processes({OLD: OLD_PROCESS, NEW: NEW_PROCESS})
        mine = await add_paused_transformation(db)
        other = await add_paused_transformation(db)
    return mine, other


async def test_lock_returns_status_and_process(
    transformation_db: TransformationDB, two_transformations
):
    (transformation_id, _), _ = two_transformations
    async with transformation_db as db:
        assert await db.lock_transformation_process(transformation_id) == (
            TransformationStatus.PAUSED,
            OLD,
        )
        assert await db.lock_transformation_process(uuid7()) is None


async def test_replacing_repoints_the_transformation_and_its_unassigned_parcels(
    transformation_db: TransformationDB, two_transformations
):
    (mine, parcels), (other, others) = two_transformations
    async with transformation_db as db:
        repointed = await db.replace_transformation_process(
            mine,
            OLD,
            NEW,
            author="an-operator",
            message="the fix",
            data={"note": 1},
        )
        processes = dict(
            (
                await db.conn.execute(
                    select(
                        ComputeTransformations.transformation_id,
                        ComputeTransformations.process_id,
                    )
                )
            ).all()
        )
        parcel_processes = dict(
            (
                await db.conn.execute(
                    select(ComputeParcels.parcel_id, ComputeParcels.process_id)
                )
            ).all()
        )
        (log,) = (await db.conn.execute(select(TransformationLog))).all()

    assert repointed == 1
    assert processes == {mine: NEW, other: OLD}
    for status, parcel_id in parcels.items():
        expected = NEW if status == ParcelStatus.UNASSIGNED else OLD
        assert parcel_processes[parcel_id] == expected, status
    assert all(parcel_processes[p] == OLD for p in others.values())
    assert log.TransformationID == mine
    assert (log.EventType, log.Author, log.Message, log.Data) == (
        "ProcessReplaced",
        "an-operator",
        "the fix",
        {"note": 1, "repointed_parcels": 1},
    )
    assert (log.OldStatus, log.NewStatus) == (None, None)


async def test_parcels_already_on_another_process_are_left_alone(
    transformation_db: TransformationDB, two_transformations
):
    (mine, parcels), _ = two_transformations
    async with transformation_db as db:
        await db.conn.execute(
            update(ComputeParcels)
            .where(ComputeParcels.parcel_id == parcels[ParcelStatus.UNASSIGNED])
            .values(process_id=NEW)
        )
        assert (
            await db.replace_transformation_process(
                mine, OLD, NEW, author="an-operator", message="again"
            )
            == 0
        )
