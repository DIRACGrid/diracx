"""The packer contract of the Transformation System (DX-ADR-006).

A packer plugin is offered ``PackerInput``s and yields proposals: the parcels
to make, and the inputs to reject or hold back. The core checks every
proposal and is the only thing that writes.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from typing import Protocol
from uuid import UUID

from pydantic import Field, JsonValue

from .._base import BaseModel
from ..types import UTCDatetime
from .enums import InputStatus
from .input import TransformationInput
from .plugins import ArgsT_contra


class PackerInput(TransformationInput):
    """An ``Unassigned`` input claimed by the core and offered to a packer."""

    input_id: UUID
    """Identifier of the input."""
    parent_input_id: UUID | None = None
    """Input this one was split from, if any."""
    error_count: int = Field(default=0, ge=0)
    """Failed parcels the input was part of since the last reset."""


class ComputeParcel(BaseModel, allow_inf_nan=False):
    """A packer's proposal for a parcel that runs as a job."""

    input_ids: list[UUID] = Field(min_length=1)
    """Inputs the parcel is made of."""
    metadata: dict[str, JsonValue] = {}
    """Free-form annotations stored on the parcel."""
    requirements: dict[str, JsonValue] | None = None
    """Additions merged recursively over the transformation's requirements template.

    Nested mappings are merged key by key, and any other value, lists included,
    replaces the template's.
    """
    parameters: dict[str, JsonValue] = {}
    """The CWL input object passed to the runner."""


class StorageDelta(BaseModel):
    """What a data parcel's request costs one storage element."""

    se: str
    """Storage element affected."""
    files: int
    """Files added there if positive, freed if negative."""
    bytes: int
    """Bytes added there if positive, freed if negative."""


class DataParcel(BaseModel, allow_inf_nan=False):
    """A packer's proposal for a parcel that runs as a request."""

    input_ids: list[UUID] = Field(min_length=1)
    """Inputs the parcel is made of."""
    metadata: dict[str, JsonValue] = {}
    """Free-form annotations stored on the parcel."""
    request: dict[str, JsonValue]
    """DIRAC RMS request body (DX-ADR-003)."""
    deltas: list[StorageDelta] = []
    """What the request costs each storage element."""


class BadInput(BaseModel):
    """A packer's verdict that an input cannot be used at all.

    The core moves the input to ``Problematic`` with the reason.
    """

    input_id: UUID
    """The input rejected."""
    reason: str = "Unknown reason"
    """Why the packer rejected it."""


class DelayInput(BaseModel):
    """A packer's request to withhold inputs from packing for a while."""

    input_ids: list[UUID] = Field(min_length=1)
    """The inputs to withhold."""
    delay_until: UTCDatetime
    """Time before which they are not offered again."""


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
