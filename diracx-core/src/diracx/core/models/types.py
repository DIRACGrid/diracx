"""Custom types for DiracX pydantic models."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import TypeAlias

from pydantic import AfterValidator, AwareDatetime
from typing_extensions import Annotated
from uuid_utils import UUID


def _validate_utc(v: datetime) -> datetime:
    """Reject aware datetimes that are not in UTC.

    AwareDatetime already rejects naive datetimes before this runs.

    Args:
        v: Aware datetime value to validate.

    Returns:
        The datetime normalized to the UTC timezone.
    """
    if v.utcoffset() != timedelta(0):
        raise ValueError(f"Datetime must be in UTC, got offset {v.utcoffset()}")
    return v.replace(tzinfo=UTC)


UTCDatetime = Annotated[AwareDatetime, AfterValidator(_validate_utc)]

# A UUID of either class, for parameters that accept both: the database
# binds either kind and returns uuid_utils.UUID, while the pydantic models
# hold the standard library's
AnyUUID: TypeAlias = UUID | uuid.UUID
