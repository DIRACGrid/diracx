"""Tests for the core Integer feeder plugin."""

from __future__ import annotations

import pytest
from pydantic import ValidationError
from sqlalchemy import event, func, insert, select
from uuid_utils import UUID, uuid7

from diracx.core.models.transformation import (
    FeederInput,
    InputStatus,
    NoMoreFeederInputs,
    SetFeederState,
    TransformationKind,
    TransformationStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.schema import Inputs, Ownership, Transformations
from diracx.logic.transformations import (
    FEEDER_KIND,
    IntegerFeederArgs,
    integer_feeder,
    load_plugin,
    materialise_feeder_yields,
    validate_plugin_args,
)
from diracx.logic.transformations.feeders import integer as integer_module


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


async def _insert_integer_transformation(
    transformation_db: TransformationDB,
    *,
    max_count: int,
    next_seed: int = 0,
    feeder_enabled: bool = True,
) -> UUID:
    ownership_id, transformation_id = uuid7(), uuid7()
    async with transformation_db as db:
        await db.conn.execute(
            insert(Ownership).values(
                ownership_id=ownership_id,
                vo="lhcb",
                sub="integer-feeder-owner",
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
                feeder_args={"max_count": max_count},
                feeder_state={"next_seed": next_seed},
                feeder_enabled=feeder_enabled,
                packer="Standard",
            )
        )
    return transformation_id


async def test_integer_feeder_yields_seeds_then_exhausts():
    yields = [
        item
        async for item in integer_feeder(
            feeder_args=IntegerFeederArgs(max_count=3),
            feeder_state={"next_seed": 0},
            scouting=False,
        )
    ]
    assert [type(item) for item in yields] == [
        FeederInput,
        FeederInput,
        FeederInput,
        SetFeederState,
        NoMoreFeederInputs,
    ]
    assert [item.descriptor for item in yields[:3]] == [
        {"seed": 0},
        {"seed": 1},
        {"seed": 2},
    ]
    assert yields[3].state == {"next_seed": 3}


async def test_integer_feeder_resumes_from_bookmark():
    yields = [
        item
        async for item in integer_feeder(
            feeder_args=IntegerFeederArgs(max_count=4),
            feeder_state={"next_seed": 2},
            scouting=False,
        )
    ]
    assert [
        item.descriptor["seed"] for item in yields if isinstance(item, FeederInput)
    ] == [
        2,
        3,
    ]
    assert yields[-2].state == {"next_seed": 4}
    assert isinstance(yields[-1], NoMoreFeederInputs)


async def test_integer_feeder_already_exhausted():
    yields = [
        item
        async for item in integer_feeder(
            feeder_args=IntegerFeederArgs(max_count=2),
            feeder_state={"next_seed": 2},
            scouting=False,
        )
    ]
    assert yields == [NoMoreFeederInputs()]


@pytest.mark.parametrize(
    ("next_seed", "max_count", "expected"),
    [
        (0, 5, [0, 1, "state 2", 2, 3, "state 4", 4, "state 5", "end"]),
        # Resumes mid-range; the range ends on a multiple: one final bookmark
        (3, 6, [3, "state 4", 4, 5, "state 6", "end"]),
    ],
    ids=["from-start", "resumed"],
)
async def test_integer_feeder_bookmarks_every_batch(
    monkeypatch, next_seed, max_count, expected
):
    monkeypatch.setattr(integer_module, "DEFAULT_INPUT_BATCH_SIZE", 2)

    def describe(item):
        if isinstance(item, FeederInput):
            return item.descriptor["seed"]
        if isinstance(item, SetFeederState):
            return f"state {item.state['next_seed']}"
        return "end"

    yields = [
        describe(item)
        async for item in integer_feeder(
            feeder_args=IntegerFeederArgs(max_count=max_count),
            feeder_state={"next_seed": next_seed},
            scouting=False,
        )
    ]
    assert yields == expected


@pytest.mark.parametrize(
    "raw_args",
    [{}, {"max_count": 0}, {"max_count": -1}, {"maxcount": 5}],
)
def test_integer_feeder_args_require_positive_max_count(raw_args):
    with pytest.raises(ValidationError, match="max_count"):
        IntegerFeederArgs.model_validate(raw_args)


@pytest.mark.parametrize(
    "feeder_state",
    [{"next_seed": "2"}, {"next_seed": True}, {"next_seed": None}],
    ids=["string", "bool", "null"],
)
async def test_integer_feeder_rejects_malformed_bookmark(feeder_state):
    with pytest.raises(ValueError, match="Unexpected bookmark"):
        async for _ in integer_feeder(
            feeder_args=IntegerFeederArgs(max_count=3),
            feeder_state=feeder_state,
            scouting=False,
        ):
            pass


def test_integer_feeder_is_registered():
    """Loads through the real entry point, which runs the contract checks."""
    assert load_plugin(FEEDER_KIND, "Integer") == (
        integer_feeder,
        IntegerFeederArgs,
    )
    assert validate_plugin_args(
        FEEDER_KIND, "Integer", {"max_count": 3}
    ) == IntegerFeederArgs(max_count=3)


async def test_integer_feeder_materialises_and_disables(
    transformation_db: TransformationDB,
):
    transformation_id = await _insert_integer_transformation(
        transformation_db, max_count=5
    )
    plugin, args_model = load_plugin(FEEDER_KIND, "Integer")
    async with transformation_db as db:
        columns = await db.get_transformation(transformation_id)
    yields = plugin(
        feeder_args=args_model.model_validate(columns["feeder_args"]),
        feeder_state=columns["feeder_state"] or {},
        scouting=False,
    )
    await materialise_feeder_yields(transformation_id, yields, transformation_db)

    async with transformation_db as db:
        count = await db.conn.scalar(
            select(func.count()).where(Inputs.transformation_id == transformation_id)
        )
        status = await db.conn.scalar(
            select(Inputs.status).where(Inputs.transformation_id == transformation_id)
        )
        columns = await db.get_transformation(transformation_id)

    assert count == 5
    assert status == InputStatus.UNASSIGNED
    assert columns["feeder_state"] == {"next_seed": 5}
    assert columns["feeder_enabled"] is False
