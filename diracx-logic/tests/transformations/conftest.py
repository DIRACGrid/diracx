"""Shared fixtures for the transformation logic tests."""

from __future__ import annotations

import pytest
from sqlalchemy import event

from diracx.db.sql import TransformationDB


@pytest.fixture
async def transformation_db():
    """An in-memory TransformationDB that enforces foreign keys, as MySQL does."""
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
