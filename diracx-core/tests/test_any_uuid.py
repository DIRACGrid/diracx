from __future__ import annotations

import uuid

import uuid_utils

from diracx.core.models.types import AnyUUID


def test_any_uuid_admits_both_uuid_classes():
    assert isinstance(uuid_utils.uuid7(), AnyUUID)
    assert isinstance(uuid.uuid4(), AnyUUID)


def test_any_uuid_does_not_admit_a_string():
    assert not isinstance(str(uuid_utils.uuid7()), AnyUUID)
