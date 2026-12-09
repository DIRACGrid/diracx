"""An operator replaces the process of a paused transformation, for a hotfix."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from sqlalchemy import insert, select, update
from uuid_utils import uuid7

from diracx.core.cwl import PolicyViolationError
from diracx.core.exceptions import (
    DiracError,
    IncompatibleProcessError,
    ProcessReplacementError,
    ProcessReplacementForbiddenError,
    TransformationNotFoundError,
    TransformationNotPausedError,
)
from diracx.core.models.auth import UserInfo
from diracx.core.models.transformation import (
    ParcelStatus,
    TransformationKind,
    TransformationStatus,
)
from diracx.core.properties import NORMAL_USER, OPERATOR, PRODUCTION_MANAGEMENT
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import NewTransformation
from diracx.db.sql.transformation.schema import (
    ComputeParcels,
    ComputeTransformations,
    Parcels,
    TransformationLog,
    Transformations,
)
from diracx.logic.transformations import (
    InvalidProcessError,
    replace_transformation_process,
    store_process,
)

OPERATOR_INFO = UserInfo(
    sub="lhcb:operator-sub",
    preferred_username="an-operator",
    dirac_group="lhcb_prmgr",
    vo="lhcb",
)
REASON = "Gauss v57r2 fixes the generator crash"
FIXTURE = (
    Path(__file__).parents[3]
    / "diracx-core"
    / "tests"
    / "fixtures"
    / "mc-simulation.packed.json"
)


def gauss(version: str, input_type: str = "string") -> dict:
    """A Workflow running Gauss, written by hand in map form."""
    tool = {
        "class": "CommandLineTool",
        "baseCommand": ["lb-prod-run"],
        "arguments": [
            f'{{"application": {{"name": "Gauss", "version": "{version}"}}}}'
        ],
        "inputs": {"seed": {"type": input_type, "inputBinding": {"prefix": "--seed"}}},
        "outputs": {"sim": {"type": "File[]", "outputBinding": {"glob": "*.sim"}}},
    }
    return {
        "cwlVersion": "v1.2",
        "class": "Workflow",
        "inputs": {"seed": input_type},
        "outputs": {"sim-files": {"type": "File[]", "outputSource": "gauss/sim"}},
        "steps": {"gauss": {"run": tool, "in": {"seed": "seed"}, "out": ["sim"]}},
    }


async def add_paused(db: TransformationDB, process_id: bytes):
    """A paused transformation running ``process_id``, a parcel per status."""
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
                process_id=process_id,
                requirements_template_id=None,
            )
        ],
    )
    await db.conn.execute(
        update(Transformations).values(status=TransformationStatus.PAUSED)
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
            insert(ComputeParcels).values(parcel_id=parcel_id, process_id=process_id)
        )
    return transformation_id, parcels


@pytest.fixture
async def paused(transformation_db: TransformationDB):
    """A paused transformation running Gauss v57r1."""
    async with transformation_db as db:
        process_id = await store_process(db, gauss("v57r1"), "#main")
        transformation_id, parcels = await add_paused(db, process_id)
    return transformation_id, process_id, parcels


async def replace(
    db,
    transformation_id,
    document,
    entry_id="#main",
    properties=(PRODUCTION_MANAGEMENT,),
    reason=REASON,
):
    return await replace_transformation_process(
        db,
        transformation_id,
        document,
        entry_id,
        operator=OPERATOR_INFO,
        properties=properties,
        reason=reason,
    )


async def test_hotfix_repoints_the_transformation_and_undispatched_parcels(
    transformation_db: TransformationDB, paused
):
    transformation_id, old, parcels = paused
    async with transformation_db as db:
        result = await replace(db, transformation_id, gauss("v57r2"))
        current = await db.conn.scalar(select(ComputeTransformations.process_id))
        by_parcel = dict(
            (
                await db.conn.execute(
                    select(ComputeParcels.parcel_id, ComputeParcels.process_id)
                )
            ).all()
        )
        log = (await db.conn.execute(select(TransformationLog))).one()
    assert result.old == old != result.new
    assert current == result.new
    assert result.repointed_parcels == 1
    for status, parcel_id in parcels.items():
        expected = result.new if status == ParcelStatus.UNASSIGNED else old
        assert by_parcel[parcel_id] == expected, f"a {status} parcel"
    assert (log.EventType, log.Author, log.Message) == (
        "ProcessReplaced",
        "an-operator",
        REASON,
    )
    assert log.Data == {
        "old": old.hex(),
        "new": result.new.hex(),
        "repointed_parcels": 1,
        "operator": "lhcb:operator-sub",
    }


async def test_operator_property_is_enough(transformation_db: TransformationDB, paused):
    transformation_id, _, _ = paused
    async with transformation_db as db:
        result = await replace(
            db, transformation_id, gauss("v57r2"), properties=(OPERATOR,)
        )
    assert result.repointed_parcels == 1


async def test_end_users_cannot_replace_a_process(
    transformation_db: TransformationDB, paused
):
    transformation_id, old, _ = paused
    async with transformation_db as db:
        with pytest.raises(ProcessReplacementForbiddenError):
            await replace(
                db, transformation_id, gauss("v57r2"), properties=(NORMAL_USER,)
            )
        assert await db.conn.scalar(select(ComputeTransformations.process_id)) == old


async def test_a_reason_is_required(transformation_db: TransformationDB, paused):
    transformation_id, _, _ = paused
    async with transformation_db as db:
        with pytest.raises(ProcessReplacementError, match="reason"):
            await replace(db, transformation_id, gauss("v57r2"), reason="  ")


@pytest.mark.parametrize(
    "status", [TransformationStatus.ACTIVE, TransformationStatus.COMPLETED]
)
async def test_only_a_paused_transformation_can_change(
    transformation_db: TransformationDB, paused, status
):
    transformation_id, _, _ = paused
    async with transformation_db as db:
        await db.conn.execute(update(Transformations).values(status=status))
        with pytest.raises(TransformationNotPausedError, match="pause it first"):
            await replace(db, transformation_id, gauss("v57r2"))


async def test_the_interface_must_not_change(
    transformation_db: TransformationDB, paused
):
    transformation_id, _, _ = paused
    async with transformation_db as db:
        with pytest.raises(IncompatibleProcessError):
            await replace(db, transformation_id, gauss("v57r2", input_type="int"))


async def test_an_input_renamed_changes_the_interface(
    transformation_db: TransformationDB, paused
):
    transformation_id, _, _ = paused
    renamed = gauss("v57r2")
    renamed["inputs"] = {"random-seed": "string"}
    renamed["steps"]["gauss"]["in"] = {"seed": "random-seed"}
    async with transformation_db as db:
        with pytest.raises(IncompatibleProcessError):
            await replace(db, transformation_id, renamed)


async def test_type_shorthands_are_the_types_they_stand_for(
    transformation_db: TransformationDB, paused
):
    transformation_id, old, _ = paused
    spelled_out = gauss("v57r2")
    spelled_out["outputs"]["sim-files"]["type"] = {"type": "array", "items": "File"}
    async with transformation_db as db:
        result = await replace(db, transformation_id, spelled_out)
    assert result.new != old


def with_seed_record(process: dict, value_type: str) -> dict:
    process["requirements"] = {
        "SchemaDefRequirement": {
            "types": [
                {"name": "Seed", "type": "record", "fields": {"value": value_type}}
            ]
        }
    }
    process["inputs"]["options"] = "Seed?"
    return process


async def test_a_named_type_must_not_change_behind_its_name(
    transformation_db: TransformationDB,
):
    async with transformation_db as db:
        old = await store_process(db, with_seed_record(gauss("v57r1"), "int"), "#main")
        transformation_id, _ = await add_paused(db, old)
        same = await replace(
            db, transformation_id, with_seed_record(gauss("v57r2"), "int")
        )
        assert same.new != same.old, "same named type, so accepted"
        with pytest.raises(IncompatibleProcessError):
            await replace(
                db, transformation_id, with_seed_record(gauss("v57r3"), "string")
            )


async def test_an_entry_of_a_packed_document_is_replaced(
    transformation_db: TransformationDB,
):
    """List form and packed ids, as ``cwltool --pack`` writes them."""
    packed = json.loads(FIXTURE.read_text())
    fixed = copy.deepcopy(packed)
    merge = next(e for e in fixed["$graph"] if e["id"] == "#merge.cwl")
    merge["doc"] = "Merges with the fixed merger"
    async with transformation_db as db:
        old = await store_process(db, packed, "#merge.cwl")
        transformation_id, _ = await add_paused(db, old)
        result = await replace(db, transformation_id, fixed, "#merge.cwl")
        assert result.old == old != result.new

        # The same interface written by hand in map form, outside any package
        by_hand = {
            "cwlVersion": "v1.2",
            "class": "Workflow",
            "inputs": {"input-data": "File[]"},
            "outputs": {"merged": {"type": "File[]", "outputSource": "m/out"}},
            "steps": {
                "m": {
                    "run": {
                        "class": "CommandLineTool",
                        "baseCommand": "merge",
                        "inputs": {"data": "File[]"},
                        "outputs": {"out": "File[]"},
                    },
                    "in": {"data": "input-data"},
                    "out": ["out"],
                }
            },
        }
        again = await replace(db, transformation_id, by_hand)
        assert again.old == result.new != again.new


async def test_the_replacement_is_validated(
    transformation_db: TransformationDB, paused
):
    transformation_id, old, _ = paused
    broken = gauss("v57r2")
    broken["steps"]["gauss"]["run"]["outputs"]["sim"]["outputBinding"] = 3
    unsupported = gauss("v57r2")
    unsupported["requirements"] = {"SoftwareRequirement": {"packages": {"gauss": {}}}}
    async with transformation_db as db:
        for document, cause in (
            (broken, InvalidProcessError),
            (unsupported, PolicyViolationError),
        ):
            with pytest.raises(ProcessReplacementError) as error:
                await replace(db, transformation_id, document)
            assert isinstance(error.value.__cause__, cause)
        assert await db.conn.scalar(select(ComputeTransformations.process_id)) == old


async def test_every_invalid_replacement_is_a_domain_error(
    transformation_db: TransformationDB, paused
):
    """A refusal is a DiracError (a 400), never a ValueError or KeyError (a 500)."""
    transformation_id, _, _ = paused
    old_version = gauss("v57r2")
    old_version["cwlVersion"] = "v1.0"
    async with transformation_db as db:
        with pytest.raises(ProcessReplacementError, match="#nope"):
            await replace(db, transformation_id, gauss("v57r2"), "#nope")
        with pytest.raises(ProcessReplacementError):
            await replace(db, transformation_id, old_version)


async def test_unknown_transformation(transformation_db: TransformationDB):
    async with transformation_db as db:
        with pytest.raises(TransformationNotFoundError):
            await replace(db, uuid7(), gauss("v57r2"))


async def test_replacing_with_the_same_process_changes_nothing(
    transformation_db: TransformationDB, paused
):
    transformation_id, old, _ = paused
    async with transformation_db as db:
        result = await replace(db, transformation_id, gauss("v57r1"))
        logged = await db.conn.scalar(select(TransformationLog.log_id))
    assert (result.old, result.new, result.repointed_parcels) == (old, old, 0)
    assert logged is None


def test_refusals_are_domain_errors():
    for error in (
        ProcessReplacementForbiddenError,
        TransformationNotPausedError,
        IncompatibleProcessError,
    ):
        assert issubclass(error, ProcessReplacementError)
    assert issubclass(ProcessReplacementError, DiracError)


async def replace_from(db, old_document, new_document, entry_id="#main"):
    """Store ``old_document``'s entry, pause a transformation on it, replace it."""
    old = await store_process(db, old_document, entry_id)
    transformation_id, _ = await add_paused(db, old)
    return await replace(db, transformation_id, new_document, entry_id)


def tool(inputs: dict, requirements: dict | None = None) -> dict:
    process = {
        "cwlVersion": "v1.2",
        "class": "CommandLineTool",
        "baseCommand": "run",
        "inputs": inputs,
        "outputs": {},
    }
    if requirements:
        process["requirements"] = requirements
    return process


async def test_names_are_compared_whole(transformation_db: TransformationDB):
    """Not by what follows their last ``/``, which would merge distinct names."""
    async with transformation_db as db:
        with pytest.raises(IncompatibleProcessError):
            await replace_from(db, tool({"x/b": "string"}), tool({"y/b": "string"}))
        with pytest.raises(IncompatibleProcessError):
            await replace_from(
                db,
                tool({"x/b": "int", "y/b": "string"}),
                tool({"y/b": "string"}),
            )
        with pytest.raises(IncompatibleProcessError):
            await replace_from(
                db,
                tool({"e": {"type": {"type": "enum", "symbols": ["A/B"]}}}),
                tool({"e": {"type": {"type": "enum", "symbols": ["C/B"]}}}),
            )


async def test_an_input_may_gain_a_default_but_not_lose_one(
    transformation_db: TransformationDB,
):
    with_default = {"s": {"type": "string", "default": "x"}}
    async with transformation_db as db:
        await replace_from(db, tool({"s": "string"}), tool(with_default))
        with pytest.raises(IncompatibleProcessError, match="default"):
            await replace_from(db, tool(with_default), tool({"s": "string"}))


async def test_secondary_files_must_not_change(transformation_db: TransformationDB):
    async with transformation_db as db:
        with pytest.raises(IncompatibleProcessError):
            await replace_from(
                db,
                tool({"bam": "File"}),
                tool({"bam": {"type": "File", "secondaryFiles": [".bai"]}}),
            )


async def test_what_does_not_change_the_interface_is_accepted(
    transformation_db: TransformationDB,
):
    """Union order, documentation and how a field is passed on the command line."""

    def record(prefix: str, doc: str) -> dict:
        return {
            "SchemaDefRequirement": {
                "types": [
                    {
                        "name": "R",
                        "type": "record",
                        "doc": doc,
                        "fields": {
                            "p": {"type": "int", "inputBinding": {"prefix": prefix}}
                        },
                    }
                ]
            }
        }

    async with transformation_db as db:
        await replace_from(db, tool({"f": "File?"}), tool({"f": ["File", "null"]}))
        await replace_from(
            db,
            tool({"r": "R"}, record("--p", "old")),
            tool({"r": "R"}, record("--param", "new")),
        )
