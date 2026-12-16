"""Shared fixtures for the transformation logic tests."""

from __future__ import annotations

import pytest

from diracx.db.sql import TransformationDB
from diracx.testing.sqldb import SQLITE_MEMORY_URL, sql_db_with_schema


@pytest.fixture
async def transformation_db():
    """An in-memory TransformationDB that enforces foreign keys, as MySQL does."""
    async with sql_db_with_schema(TransformationDB(SQLITE_MEMORY_URL)) as db:
        yield db
