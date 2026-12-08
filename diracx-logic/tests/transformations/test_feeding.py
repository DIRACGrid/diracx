"""Tests for running feeders and writing their proposals (DX-ADR-006)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import func, insert, select
from uuid_utils import UUID, uuid7

from diracx.core.exceptions import (
    ConfigurationError,
    InvalidFeederStateError,
    TransformationNotFoundError,
)
from diracx.core.models.transformation import (
    FeederInput,
    InputStatus,
    NoMoreFeederInputs,
    SetFeederState,
    TransformationKind,
    TransformationStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import _input_hash
from diracx.db.sql.transformation.schema import Inputs, Ownership, Transformations
from diracx.logic.transformations import (
    feed_transformation,
    list_feedable_transformation_ids,
)
from diracx.logic.transformations import feeding as feeding_module
from diracx.logic.transformations.feeding import write_feeder_proposals


@pytest.fixture
async def transformation_id(transformation_db: TransformationDB) -> UUID:
    ownership_id, transformation_id = uuid7(), uuid7()
    async with transformation_db as db:
        await db.conn.execute(
            insert(Ownership).values(
                ownership_id=ownership_id,
                vo="lhcb",
                sub="feeder-owner",
                workgraph_id=None,
            )
        )
        await db.conn.execute(
            insert(Transformations).values(
                transformation_id=transformation_id,
                ownership_id=ownership_id,
                type="MCSimulation",
                kind=TransformationKind.COMPUTE,
                status=TransformationStatus.ACTIVE,
                feeder="Integer",
                feeder_args={"max_count": 10},
                feeder_state={"next_seed": 0},
                feeder_enabled=True,
                packer="Standard",
            )
        )
    return transformation_id


async def _aiter(items):
    """Wrap a list as an async iterable, as feeders are async generators."""
    for item in items:
        yield item


async def _fake_seed_feeder(*, start: int, stop: int, exhausted: bool = False):
    """Yield seeds in one batch, then optionally signal exhaustion."""
    for seed in range(start, stop):
        yield FeederInput(descriptor={"seed": seed})
    yield SetFeederState(state={"next_seed": stop})
    if exhausted:
        yield NoMoreFeederInputs()


async def test_write_commits_batch_with_feeder_state(
    transformation_db: TransformationDB, transformation_id: UUID
):
    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        _fake_seed_feeder(start=0, stop=3),
    )

    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )
        columns = await db.get_transformation(transformation_id)
        rows = (
            await db.conn.execute(
                select(
                    Inputs.descriptor.label("descriptor"),
                    Inputs.status.label("status"),
                    Inputs.input_hash.label("input_hash"),
                ).where(Inputs.transformation_id == transformation_id)
            )
        ).all()

    assert count == 3
    assert columns["feeder_state"] == {"next_seed": 3}
    assert columns["feeder_enabled"] is True
    assert {row.descriptor["seed"] for row in rows} == {0, 1, 2}
    assert all(row.status == InputStatus.UNASSIGNED for row in rows)
    assert {row.input_hash for row in rows} == {
        _input_hash(None, {"seed": 0}),
        _input_hash(None, {"seed": 1}),
        _input_hash(None, {"seed": 2}),
    }


async def test_write_no_more_inputs_disables_feeder(
    transformation_db: TransformationDB, transformation_id: UUID
):
    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        _fake_seed_feeder(start=0, stop=2, exhausted=True),
    )

    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )
        columns = await db.get_transformation(transformation_id)

    assert count == 2
    assert columns["feeder_state"] == {"next_seed": 2}
    assert columns["feeder_enabled"] is False


async def test_write_no_more_inputs_flushes_pending_without_state(
    transformation_db: TransformationDB, transformation_id: UUID
):
    delayed = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)

    async def _pending_then_done():
        yield FeederInput(
            lfn="/lhcb/a.dst",
            lfn_size=10,
            descriptor={"Mask": "1"},
            delayed_until=delayed,
        )
        yield NoMoreFeederInputs()

    await write_feeder_proposals(
        transformation_db, transformation_id, _pending_then_done()
    )

    async with transformation_db as db:
        row = (
            await db.conn.execute(
                select(
                    Inputs.lfn.label("lfn"),
                    Inputs.lfn_size.label("lfn_size"),
                    Inputs.delayed_until.label("delayed_until"),
                    Inputs.descriptor.label("descriptor"),
                ).where(Inputs.transformation_id == transformation_id)
            )
        ).one()
        columns = await db.get_transformation(transformation_id)

    assert row.lfn == "/lhcb/a.dst"
    assert row.lfn_size == 10
    assert row.delayed_until == delayed
    assert row.descriptor == {"Mask": "1"}
    assert columns["feeder_state"] == {"next_seed": 0}
    assert columns["feeder_enabled"] is False


async def test_write_deduplicates_on_refeed(
    transformation_db: TransformationDB, transformation_id: UUID
):
    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        _fake_seed_feeder(start=0, stop=2),
    )
    # Same hashes again must not raise or create extra rows
    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        _fake_seed_feeder(start=0, stop=2),
    )

    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )

    assert count == 2


async def test_write_flushes_remainder_without_feeder_state(
    transformation_db: TransformationDB, transformation_id: UUID
):
    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        _aiter([FeederInput(descriptor={"seed": 1})]),
    )

    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )
        columns = await db.get_transformation(transformation_id)

    assert count == 1
    assert columns["feeder_state"] == {"next_seed": 0}
    assert columns["feeder_enabled"] is True


async def test_write_flushes_full_input_batches_before_state(
    transformation_db: TransformationDB, transformation_id: UUID
):
    async def _gen():
        for seed in range(5):
            yield FeederInput(descriptor={"seed": seed})
        raise RuntimeError("stop before SetFeederState")

    with pytest.raises(RuntimeError, match="stop before SetFeederState"):
        await write_feeder_proposals(
            transformation_db,
            transformation_id,
            _gen(),
            input_batch_size=2,
        )

    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )
        columns = await db.get_transformation(transformation_id)

    # Two full batches of 2 committed; the 5th Input was still pending.
    assert count == 4
    assert columns["feeder_state"] == {"next_seed": 0}


async def test_write_commits_full_batch_with_following_state(
    transformation_db: TransformationDB, transformation_id: UUID, monkeypatch
):
    """A bookmark right after a full batch shares its transaction."""
    commits = []
    commit_batch = feeding_module._commit_batch

    async def _recording_commit_batch(db, tid, pending, **kwargs):
        commits.append((len(pending), kwargs.get("feeder_state")))
        await commit_batch(db, tid, pending, **kwargs)

    monkeypatch.setattr(feeding_module, "_commit_batch", _recording_commit_batch)

    await write_feeder_proposals(
        transformation_db,
        transformation_id,
        _fake_seed_feeder(start=0, stop=4),
        input_batch_size=2,
    )

    # The first full batch is flushed when seed 2 arrives; the second one
    # waits for the bookmark instead of being committed on its own
    assert commits == [(2, None), (2, {"next_seed": 4})]
    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )
        columns = await db.get_transformation(transformation_id)
    assert count == 4
    assert columns["feeder_state"] == {"next_seed": 4}


async def test_write_rejects_invalid_batch_size(
    transformation_db: TransformationDB, transformation_id: UUID
):
    with pytest.raises(ValueError, match="input_batch_size"):
        await write_feeder_proposals(
            transformation_db,
            transformation_id,
            _aiter([]),
            input_batch_size=0,
        )


async def test_write_rejects_unknown_yield_type(
    transformation_db: TransformationDB, transformation_id: UUID
):
    with pytest.raises(ConfigurationError, match="unsupported type: str"):
        await write_feeder_proposals(
            transformation_db,
            transformation_id,
            _aiter(["not-a-proposal"]),
        )


async def add_transformation(
    transformation_db: TransformationDB,
    *,
    status: TransformationStatus = TransformationStatus.ACTIVE,
    feeder: str | None = "Integer",
    feeder_args: dict[str, Any] | None = None,
    feeder_state: dict[str, Any] | None = None,
    feeder_enabled: bool = True,
) -> UUID:
    """Insert a transformation fed by the ``Integer`` feeder, unless told otherwise."""
    ownership_id, transformation_id = uuid7(), uuid7()
    async with transformation_db as db:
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


async def count_inputs(
    transformation_db: TransformationDB, transformation_id: UUID
) -> int:
    async with transformation_db as db:
        return await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )


async def test_list_feedable_transformation_ids(transformation_db: TransformationDB):
    feedable = await add_transformation(transformation_db)
    await add_transformation(transformation_db, status=TransformationStatus.NEW)
    await add_transformation(transformation_db, feeder_enabled=False)
    await add_transformation(transformation_db, feeder=None)

    async with transformation_db as db:
        assert await list_feedable_transformation_ids(db) == [feedable]


async def test_feed_runs_the_feeder_until_exhausted(
    transformation_db: TransformationDB,
):
    transformation_id = await add_transformation(transformation_db)

    assert await feed_transformation(transformation_db, transformation_id) is True

    assert await count_inputs(transformation_db, transformation_id) == 3
    async with transformation_db as db:
        transformation = await db.get_transformation(transformation_id)
    assert transformation["feeder_state"] == {"next_seed": 3}
    assert transformation["feeder_enabled"] is False

    # A run scheduled before the feeder was disabled finds nothing to do
    assert await feed_transformation(transformation_db, transformation_id) is False
    assert await count_inputs(transformation_db, transformation_id) == 3


async def test_feed_resumes_from_the_bookmark(transformation_db: TransformationDB):
    transformation_id = await add_transformation(
        transformation_db, feeder_args={"max_count": 5}, feeder_state={"next_seed": 3}
    )

    assert await feed_transformation(transformation_db, transformation_id) is True

    assert await count_inputs(transformation_db, transformation_id) == 2
    async with transformation_db as db:
        transformation = await db.get_transformation(transformation_id)
    assert transformation["feeder_state"] == {"next_seed": 5}


async def test_feed_passes_the_batch_size_on(
    transformation_db: TransformationDB, monkeypatch
):
    transformation_id = await add_transformation(transformation_db)
    batch_sizes = []
    write = feeding_module.write_feeder_proposals

    async def _recording_write(db, tid, proposals, *, input_batch_size):
        batch_sizes.append(input_batch_size)
        await write(db, tid, proposals, input_batch_size=input_batch_size)

    monkeypatch.setattr(feeding_module, "write_feeder_proposals", _recording_write)

    await feed_transformation(transformation_db, transformation_id, input_batch_size=2)

    assert batch_sizes == [2]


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
    transformation_id = await add_transformation(transformation_db, **columns)

    assert await feed_transformation(transformation_db, transformation_id) is False
    assert await count_inputs(transformation_db, transformation_id) == 0


async def test_feed_missing_transformation_is_not_found(
    transformation_db: TransformationDB,
):
    transformation_id = uuid7()

    with pytest.raises(TransformationNotFoundError) as e:
        await feed_transformation(transformation_db, transformation_id)
    assert e.value.transformation_id == transformation_id


async def test_feed_unknown_feeder_is_a_configuration_error(
    transformation_db: TransformationDB,
):
    transformation_id = await add_transformation(
        transformation_db, feeder="DoesNotExist"
    )

    with pytest.raises(ConfigurationError, match="No feeder named 'DoesNotExist'"):
        await feed_transformation(transformation_db, transformation_id)


async def test_feed_invalid_arguments_are_a_configuration_error(
    transformation_db: TransformationDB,
):
    transformation_id = await add_transformation(
        transformation_db, feeder_args={"max_count": 0}
    )

    with pytest.raises(
        ConfigurationError, match="Invalid arguments for feeder 'Integer'"
    ) as e:
        await feed_transformation(transformation_db, transformation_id)
    assert isinstance(e.value.__cause__, ValidationError)


async def test_feed_unreadable_bookmark_is_reported(
    transformation_db: TransformationDB,
):
    transformation_id = await add_transformation(
        transformation_db, feeder_state={"next_seed": "3"}
    )

    with pytest.raises(InvalidFeederStateError):
        await feed_transformation(transformation_db, transformation_id)
    assert await count_inputs(transformation_db, transformation_id) == 0
