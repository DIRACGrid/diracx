from __future__ import annotations

import json
import math

import pytest
from pydantic import ValidationError
from uuid_utils.compat import uuid7

from diracx.core.models import TransformationInput
from diracx.core.models.transformation import (
    INPUT_TRANSITIONS,
    PARCEL_TRANSITIONS,
    TRANSFORMATION_TRANSITIONS,
    WORKGRAPH_MEMBER_STATUSES,
    WORKGRAPH_TRANSITIONS,
    ActionResult,
    ComputeParcel,
    CounterEntity,
    DataParcel,
    DelayInput,
    FeederInput,
    InputStatus,
    PackerInput,
    ParcelStatus,
    TransformationKind,
    TransformationStatus,
    WorkgraphStatus,
)

# The values are stored in native ENUM columns, where only appending a value
# avoids a table rebuild. Extend these lists at the end, never in the middle.
FROZEN_ORDER = {
    WorkgraphStatus: [
        "New", "Scouting", "Approving", "ApprovingBlocked", "Active",
        "Finalizing", "Completed", "Archiving", "Archived", "Cancelling",
        "Cancelled",
    ],
    TransformationStatus: [
        "New", "Active", "Paused", "Finalizing", "FinalizingBlocked",
        "Finalized", "Completed", "Archiving", "ArchivingBlocked", "Archived",
        "Cancelling", "CancellingBlocked", "Cancelled",
    ],
    InputStatus: [
        "Unassigned", "Assigned", "Processed", "Split", "Failed",
        "Problematic", "NotProcessed",
    ],
    ParcelStatus: [
        "Unassigned", "Reserved", "Assigned", "Completing", "Done",
        "PartiallyDone", "Failed", "Cancelled",
    ],
    TransformationKind: ["Compute", "Data"],
    ActionResult: ["Pending", "Passed", "Failed", "Done"],
    CounterEntity: ["Input", "Parcel"],
}  # fmt: skip


@pytest.mark.parametrize("enum_type", FROZEN_ORDER, ids=lambda e: e.__name__)
def test_enum_values_are_append_only(enum_type):
    values = [member.value for member in enum_type]
    frozen = FROZEN_ORDER[enum_type]
    assert values[: len(frozen)] == frozen, (
        "Existing values were reordered, renamed or removed; "
        "only appending is allowed (see the module docstring)"
    )


@pytest.mark.parametrize(
    "transitions, enum_type",
    [
        (WORKGRAPH_TRANSITIONS, WorkgraphStatus),
        (TRANSFORMATION_TRANSITIONS, TransformationStatus),
        (INPUT_TRANSITIONS, InputStatus),
        (PARCEL_TRANSITIONS, ParcelStatus),
        (WORKGRAPH_MEMBER_STATUSES, WorkgraphStatus),
    ],
)
def test_state_tables_cover_every_state(transitions, enum_type):
    assert set(transitions) == set(enum_type)


def test_packer_proposals_need_inputs():
    with pytest.raises(ValidationError):
        ComputeParcel(input_ids=[])
    with pytest.raises(ValidationError):
        DelayInput(input_ids=[], delay_until="2026-01-01T00:00:00Z")


@pytest.mark.parametrize(
    "instance", [FeederInput(), PackerInput(input_id=uuid7())], ids=["feeder", "packer"]
)
def test_transformation_inputs_inherit_frozen_base(instance):
    assert isinstance(instance, TransformationInput)
    with pytest.raises(ValidationError, match="frozen_instance"):
        instance.lfn = "/vo/other"


def test_transformation_input_documents_shared_fields():
    properties = TransformationInput.model_json_schema()["properties"]
    for field in ("descriptor", "lfn", "lfn_size"):
        assert properties[field]["description"]


@pytest.mark.parametrize(
    "payload",
    [
        '{"descriptor": {"weight": NaN}}',
        '{"descriptor": {"weight": Infinity}}',
        '{"descriptor": {"weights": [-Infinity]}}',
        '{"descriptor": {"weights": [1e400]}}',
    ],
)
def test_transformation_input_rejects_non_finite_numbers_in_json(payload):
    with pytest.raises(ValidationError):
        TransformationInput.model_validate_json(payload)


def test_packer_input_allows_unknown_file_size():
    packer_input = PackerInput(input_id=uuid7(), lfn="/vo/file")
    assert packer_input.descriptor == {}
    assert packer_input.lfn_size is None


def test_packer_input_json_round_trip():
    fields = {
        "input_id": str(uuid7()),
        "lfn": "/vo/file",
        "lfn_size": 0,
        "descriptor": {"selection": [1.5, None]},
    }
    instance = PackerInput.model_validate_json(json.dumps(fields))
    assert json.loads(instance.model_dump_json(exclude_unset=True)) == fields


@pytest.mark.parametrize(
    "fields",
    [
        {"lfn": "", "lfn_size": 1024},
        {"lfn": "/" + "x" * 512, "lfn_size": 1024},
        {"lfn": "/vo/file", "lfn_size": -1},
        {"error_count": -1},
        {"descriptor": {"not_json": object()}},
        {"descriptor": {"weight": math.nan}},
        {"descriptor": {"weight": math.inf}},
    ],
)
def test_packer_input_rejects_invalid_fields(fields):
    with pytest.raises(ValidationError):
        PackerInput(input_id=uuid7(), **fields)


@pytest.mark.parametrize("field", ["metadata", "parameters", "requirements"])
@pytest.mark.parametrize("bad", [math.nan, math.inf, [-math.inf]])
def test_compute_parcel_rejects_non_finite_numbers(field, bad):
    with pytest.raises(ValidationError):
        ComputeParcel(input_ids=[uuid7()], **{field: {"x": bad}})


@pytest.mark.parametrize("field", ["metadata", "request"])
@pytest.mark.parametrize("bad", [math.nan, math.inf, [-math.inf]])
def test_data_parcel_rejects_non_finite_numbers(field, bad):
    fields = {"request": {"Operations": []}, field: {"x": bad}}
    with pytest.raises(ValidationError):
        DataParcel(input_ids=[uuid7()], **fields)
