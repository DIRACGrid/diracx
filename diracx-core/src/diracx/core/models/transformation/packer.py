"""The packer contract of the Transformation System (DX-ADR-006).

A packer plugin is offered ``PackerInput``s and yields proposals: the parcels
to make, and the inputs to reject or hold back. The core checks every
proposal and is the only thing that writes.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from typing import Protocol
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from ..types import UTCDatetime
from .enums import InputStatus
from .plugins import ArgsT_contra


class PackerInput(BaseModel):
    """An ``Unassigned`` input claimed by the core and offered to a packer.

    Attributes:
        input_id: Identifier of the input.
        parent_input_id: Input this one was split from, if any.
        lfn: Logical file name, if the input is a file.
        lfn_size: Size of the whole file, whatever the descriptor selects.
        descriptor: Everything else describing the input.
        error_count: Failed parcels the input was part of since the last reset.
    """

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    input_id: UUID
    parent_input_id: UUID | None = None
    lfn: str | None = Field(default=None, min_length=1, max_length=512)
    lfn_size: int | None = Field(default=None, ge=0)
    descriptor: dict[str, JsonValue] = {}
    error_count: int = Field(default=0, ge=0)


class ComputeParcel(BaseModel, allow_inf_nan=False):
    """A packer's proposal for a parcel that runs as a job.

    Attributes:
        input_ids: Inputs the parcel is made of.
        metadata: Free-form annotations stored on the parcel.
        requirements: Additions merged recursively over the transformation's
            requirements template: nested mappings are merged key by key, and
            any other value, lists included, replaces the template's.
        parameters: The CWL input object passed to the runner.
    """

    input_ids: list[UUID] = Field(min_length=1)
    metadata: dict[str, JsonValue] = {}
    requirements: dict[str, JsonValue] | None = None
    parameters: dict[str, JsonValue] = {}


class StorageDelta(BaseModel):
    """What a data parcel's request costs one storage element.

    Attributes:
        se: Storage element affected.
        files: Files added there if positive, freed if negative.
        bytes: Bytes added there if positive, freed if negative.
    """

    se: str
    files: int
    bytes: int


class DataParcel(BaseModel, allow_inf_nan=False):
    """A packer's proposal for a parcel that runs as a request.

    Attributes:
        input_ids: Inputs the parcel is made of.
        metadata: Free-form annotations stored on the parcel.
        request: DIRAC RMS request body (DX-ADR-003).
        deltas: What the request costs each storage element.
    """

    input_ids: list[UUID] = Field(min_length=1)
    metadata: dict[str, JsonValue] = {}
    request: dict[str, JsonValue]
    deltas: list[StorageDelta] = []


class BadInput(BaseModel):
    """A packer's verdict that an input cannot be used at all.

    The core moves the input to ``Problematic`` with the reason.

    Attributes:
        input_id: The input rejected.
        reason: Why the packer rejected it.
    """

    input_id: UUID
    reason: str = "Unknown reason"


class DelayInput(BaseModel):
    """A packer's request to withhold inputs from packing for a while.

    Attributes:
        input_ids: The inputs to withhold.
        delay_until: Time before which they are not offered again.
    """

    input_ids: list[UUID] = Field(min_length=1)
    delay_until: UTCDatetime


PackerProposal = ComputeParcel | DataParcel | BadInput | DelayInput


class Packer(Protocol[ArgsT_contra]):
    """Signature every packer must have (DX-ADR-006).

    Packers are written as ``async def`` functions that ``yield``. Calling one
    runs none of its code: it returns an async iterator, and the packer runs,
    reading its ``inputs`` and awaiting any I/O, as the core iterates over it.
    The Protocol therefore uses a plain ``def`` returning ``AsyncIterator``; an
    ``async def`` here would describe a coroutine to await first.
    """

    def __call__(
        self,
        *,
        packer_args: ArgsT_contra,
        inputs: AsyncIterator[PackerInput],
        flush: bool,
        feeder_active: bool,
        input_overview: Mapping[InputStatus, int],
    ) -> AsyncIterator[PackerProposal]:
        """Yield parcels, rejected inputs and delayed inputs.

        Args:
            packer_args: The transformation's validated ``PackerArgs``.
            inputs: The claimed ``Unassigned`` inputs.
            flush: Whether to pack groups that would otherwise be held back.
            feeder_active: Whether more inputs may still arrive.
            input_overview: Number of the transformation's inputs per status;
                read-only.
        """
        ...


class PackingSummary(BaseModel, allow_inf_nan=False):
    """What one run of a transformation's packer did.

    Attributes:
        skipped: Whether the transformation was not ``Active``, so nothing ran.
        parcels_created: Parcels inserted.
        inputs_assigned: Inputs moved to ``Assigned``.
        inputs_problematic: Inputs moved to ``Problematic``.
        inputs_delayed: Inputs given a ``DelayedUntil``.
        inputs_left: Inputs claimed but left ``Unassigned`` by the packer.
    """

    skipped: bool = False
    parcels_created: int = 0
    inputs_assigned: int = 0
    inputs_problematic: int = 0
    inputs_delayed: int = 0
    inputs_left: int = 0
