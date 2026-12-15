"""Tests for the Gubbins Static feeder."""

from __future__ import annotations

from hashlib import sha256

import pytest
from diracx.core.exceptions import InvalidFeederStateError
from diracx.core.models.transformation import (
    FeederInput,
    InputStatus,
    NoMoreFeederInputs,
    SetFeederState,
    TransformationStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.schema import Inputs
from diracx.logic.transformations import (
    FEEDER_KIND,
    feed_transformation,
    load_plugin,
    start_workgraph,
    submit_workgraph,
    validate_plugin_args,
)
from diracx.testing.sqldb import SQLITE_MEMORY_URL, sql_db_with_schema
from pydantic import ValidationError
from sqlalchemy import select

from gubbins.logic.transformations import StaticFeederArgs, static_feeder
from gubbins.logic.transformations.feeders import static

ITEMS = ["dataset-B", "dataset-é"]
ITEMS_SHA256 = sha256(b'["dataset-B","dataset-\\u00e9"]').hexdigest()


def bookmark(next_index: int):
    return {"next_index": next_index, "items_sha256": ITEMS_SHA256}


@pytest.mark.parametrize(
    "raw_args",
    [
        {},
        {"items": "dataset-A"},
        {"items": [1]},
        {"items": [], "extra": True},
        {"items": [""]},
        {"items": [" \t"]},
        {"items": ["dataset-A", "dataset-A"]},
    ],
)
def test_invalid_args(raw_args):
    with pytest.raises(ValidationError):
        StaticFeederArgs.model_validate(raw_args)


@pytest.mark.parametrize("scouting", [False, True])
async def test_proposes_ordered_descriptor_only_inputs(scouting):
    proposals = [
        proposal
        async for proposal in static_feeder(
            feeder_args=StaticFeederArgs(items=ITEMS),
            feeder_state={},
            scouting=scouting,
        )
    ]
    assert proposals == [
        FeederInput(descriptor={"item": ITEMS[0]}),
        FeederInput(descriptor={"item": ITEMS[1]}),
        SetFeederState(state=bookmark(2)),
        NoMoreFeederInputs(),
    ]


async def test_resumes_without_mutating_the_bookmark():
    state = bookmark(1)
    proposals = [
        proposal
        async for proposal in static_feeder(
            feeder_args=StaticFeederArgs(items=ITEMS),
            feeder_state=state,
            scouting=False,
        )
    ]
    assert proposals == [
        FeederInput(descriptor={"item": ITEMS[1]}),
        SetFeederState(state=bookmark(2)),
        NoMoreFeederInputs(),
    ]
    assert state == bookmark(1)


@pytest.mark.parametrize(("items", "state"), [([], {}), (ITEMS, bookmark(2))])
async def test_exhausted_feeder_only_signals_completion(items, state):
    assert [
        proposal
        async for proposal in static_feeder(
            feeder_args=StaticFeederArgs(items=items),
            feeder_state=state,
            scouting=False,
        )
    ] == [NoMoreFeederInputs()]


async def test_periodic_bookmark_and_one_final_bookmark(monkeypatch):
    monkeypatch.setattr(static, "BOOKMARK_INTERVAL", 2)
    items = ["a", "b", "c", "d"]
    proposals = [
        proposal
        async for proposal in static_feeder(
            feeder_args=StaticFeederArgs(items=items),
            feeder_state={},
            scouting=False,
        )
    ]
    digest = sha256(b'["a","b","c","d"]').hexdigest()
    assert proposals == [
        FeederInput(descriptor={"item": "a"}),
        FeederInput(descriptor={"item": "b"}),
        SetFeederState(state={"next_index": 2, "items_sha256": digest}),
        FeederInput(descriptor={"item": "c"}),
        FeederInput(descriptor={"item": "d"}),
        SetFeederState(state={"next_index": 4, "items_sha256": digest}),
        NoMoreFeederInputs(),
    ]


@pytest.mark.parametrize(
    "state",
    [
        {"next_index": "1", "items_sha256": ITEMS_SHA256},
        {**bookmark(1), "next_index": True},
        {**bookmark(1), "next_index": 1.0},
        {**bookmark(1), "next_index": None},
        bookmark(-1),
        bookmark(3),
        {"next_index": 1},
        {"items_sha256": ITEMS_SHA256},
        {**bookmark(1), "items_sha256": None},
        {**bookmark(1), "items_sha256": "0" * 64},
        {**bookmark(1), "extra": 0},
    ],
)
async def test_rejects_malformed_bookmarks_before_proposing(state):
    proposals = static_feeder(
        feeder_args=StaticFeederArgs(items=ITEMS),
        feeder_state=state,
        scouting=False,
    )
    with pytest.raises(InvalidFeederStateError):
        await anext(proposals)


@pytest.mark.parametrize("items", [ITEMS[::-1], [ITEMS[0], "replacement"]])
async def test_rejects_changed_items_before_proposing(items):
    proposals = static_feeder(
        feeder_args=StaticFeederArgs(items=items),
        feeder_state=bookmark(1),
        scouting=False,
    )
    with pytest.raises(InvalidFeederStateError, match="does not match"):
        await anext(proposals)


def test_static_feeder_is_registered():
    assert load_plugin(FEEDER_KIND, "Static") == (static_feeder, StaticFeederArgs)
    assert validate_plugin_args(
        FEEDER_KIND, "Static", {"items": ITEMS}
    ) == StaticFeederArgs(items=ITEMS)
    with pytest.raises(ValidationError, match="items"):
        validate_plugin_args(FEEDER_KIND, "Static", {"items": [False]})


@pytest.fixture
async def static_transformation():
    """Submit and start a minimal workgraph that selects the installed feeder."""
    namespace = "https://diracgrid.org/cwl#"
    document = {
        "cwlVersion": "v1.2",
        "class": "Workflow",
        "$namespaces": {"dirac": namespace},
        "hints": {f"{namespace}Workgraph": {"schema_version": "1.0", "type": "Test"}},
        "inputs": {
            "source": {
                "type": "string",
                f"{namespace}Feeder": {"name": "Static", "args": {"items": ITEMS}},
            }
        },
        "steps": {
            "echo": {
                "hints": {
                    f"{namespace}Transformation": {"packer": {"name": "Trivial"}}
                },
                "run": {
                    "class": "CommandLineTool",
                    "baseCommand": "echo",
                    "inputs": {
                        "item": {"type": "string", "inputBinding": {"position": 1}}
                    },
                    "outputs": [],
                },
                "in": {"item": "source"},
                "out": [],
            }
        },
        "outputs": [],
    }
    async with sql_db_with_schema(TransformationDB(SQLITE_MEMORY_URL)) as db:
        async with db:
            result = await submit_workgraph(
                document, transformation_db=db, vo="test", sub="static-feeder-owner"
            )
            await start_workgraph(
                result.workgraph_id, transformation_db=db, author="static-feeder-owner"
            )
        yield db, result.transformation_id


async def _materialized_inputs(db, transformation_id):
    rows = await db.conn.execute(
        select(
            Inputs.input_id,
            Inputs.descriptor.label("descriptor"),
            Inputs.status,
            Inputs.lfn,
            Inputs.lfn_size,
        )
        .where(Inputs.transformation_id == transformation_id)
        .order_by(Inputs.input_id)
    )
    return rows.all()


async def test_static_feeder_materializes_and_disables(static_transformation):
    db, transformation_id = static_transformation
    assert await feed_transformation(db, transformation_id) is True
    assert await feed_transformation(db, transformation_id) is False

    async with db:
        transformation = await db.get_transformation(transformation_id)
        rows = await _materialized_inputs(db, transformation_id)

    assert transformation["status"] == TransformationStatus.ACTIVE
    assert transformation["feeder"] == "Static"
    assert transformation["feeder_args"] == {"items": ITEMS}
    assert transformation["feeder_state"] == bookmark(2)
    assert transformation["feeder_enabled"] is False
    assert [row[1:] for row in rows] == [
        ({"item": item}, InputStatus.UNASSIGNED, None, None) for item in ITEMS
    ]


async def test_replay_after_bookmark_write_failure(static_transformation, monkeypatch):
    db, transformation_id = static_transformation

    async def fail_bookmark_write(*args):
        raise RuntimeError("interrupted while saving bookmark")

    # The first input commits in its own batch. The second input should roll
    # back when saving the final bookmark fails.
    with monkeypatch.context() as patch:
        patch.setattr(db, "set_feeder_state", fail_bookmark_write)
        with pytest.raises(RuntimeError, match="interrupted while saving bookmark"):
            await feed_transformation(db, transformation_id, input_batch_size=1)

    async with db:
        transformation = await db.get_transformation(transformation_id)
        (first_row,) = await _materialized_inputs(db, transformation_id)

    assert first_row.descriptor == {"item": ITEMS[0]}
    assert transformation["feeder_state"] in (None, {})
    assert transformation["feeder_enabled"] is True
    assert await feed_transformation(db, transformation_id, input_batch_size=1) is True

    async with db:
        transformation = await db.get_transformation(transformation_id)
        rows = await _materialized_inputs(db, transformation_id)

    assert rows[0] == first_row
    assert [row.descriptor for row in rows] == [{"item": item} for item in ITEMS]
    assert transformation["feeder_state"] == bookmark(2)
    assert transformation["feeder_enabled"] is False
