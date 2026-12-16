"""Tests for the journalled counter operations (DX-ADR-009).

Tests are parametrised over database backends via the ``sql_db_url``,
``mysql_db_url`` and ``mariadb_db_url`` fixtures from
``diracx.testing.sqldb``:

* **SQLite** — always runs (no external dependency).
* **MySQL** — runs when ``--demo-dir`` is given (the demo's MySQL server),
  exercising isolation levels, ``FOR UPDATE SKIP LOCKED``,
  ``ON DUPLICATE KEY UPDATE``, ``BIGINT`` cast, ``TEMPORARY`` tables,
  and ``CounterLocks`` row locks.
* **MariaDB** — same as MySQL but covers MariaDB-specific behaviour
  (consecutive ``AUTO_INCREMENT`` lock mode, ``VALUES()`` in ``ODKU``).

Without ``--demo-dir`` the MySQL and MariaDB tests are skipped.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timezone

import pytest
from sqlalchemy import (
    BigInteger,
    Column,
    MetaData,
    String,
    Table,
    func,
    insert,
    select,
)
from sqlalchemy import insert as sa_insert
from sqlalchemy.ext.asyncio import create_async_engine
from uuid_utils import uuid7

from diracx.db.sql.transformation.schema import (
    DATA_PARCELS_COUNTER,
    TRANSFORMATION_COUNTER,
    Base,
)
from diracx.db.sql.utils.counters import (
    CountedTable,
    JournalledCounter,
    counter_locks_table,
    journalled_counter,
    journalled_counters,
)
from diracx.testing.sqldb import SERVER_SQL_BACKENDS, SQL_BACKENDS, SQLITE_MEMORY_URL


@pytest.fixture
def simple_metadata():
    """A standalone metadata with a counted table and a single-measure counter."""
    meta = MetaData()
    Table(
        "Items",
        meta,
        Column("ItemID", BigInteger, primary_key=True, autoincrement=True),
        Column("GroupID", BigInteger, nullable=False),
        Column("Status", String(32), nullable=False),
        Column("Size", BigInteger, nullable=False, server_default="0"),
    )
    journalled_counter(
        meta,
        "Item",
        key=[("GroupID", BigInteger()), ("Status", String(32))],
        measures=["Count", "Bytes"],
    )
    return meta


async def _create_counter_engine(url, metadata):
    """Create an engine, the schema and seed the counter lock rows."""
    eng = create_async_engine(url)
    async with eng.begin() as conn:
        await conn.run_sync(metadata.create_all)
        locks = counter_locks_table(metadata)
        for ctr in journalled_counters(metadata):
            await conn.execute(
                sa_insert(locks).prefix_with("OR IGNORE", dialect="sqlite"),
                ctr.lock_rows(),
            )
    return eng


@pytest.fixture(params=SQL_BACKENDS)
async def engine(request, simple_metadata):
    """Engine with the simple counter schema, parametrised over all backends."""
    if request.param == "sqlite":
        url = SQLITE_MEMORY_URL
    else:
        url = request.getfixturevalue(f"{request.param}_db_url")

    eng = await _create_counter_engine(url, simple_metadata)
    yield eng

    if request.param != "sqlite":
        async with eng.begin() as conn:
            await conn.run_sync(simple_metadata.drop_all)
    await eng.dispose()


@pytest.fixture
async def sqlite_engine(simple_metadata):
    """SQLite-only engine for backend-independent tests."""
    eng = await _create_counter_engine(SQLITE_MEMORY_URL, simple_metadata)
    yield eng
    await eng.dispose()


@pytest.fixture(params=SERVER_SQL_BACKENDS)
async def concurrent_engine(request, simple_metadata):
    """MySQL/MariaDB-only engine for concurrency tests.

    Concurrency tests require real row locks (FOR UPDATE, SKIP LOCKED)
    which are no-ops on SQLite's single-writer model.
    """
    url = request.getfixturevalue(f"{request.param}_db_url")
    eng = await _create_counter_engine(url, simple_metadata)
    yield eng

    async with eng.begin() as conn:
        await conn.run_sync(simple_metadata.drop_all)
    await eng.dispose()


@pytest.fixture
def counter(simple_metadata) -> JournalledCounter:
    return journalled_counters(simple_metadata)[0]


@pytest.fixture
def items_table(simple_metadata) -> Table:
    return simple_metadata.tables["Items"]


async def test_journal_and_read_basic(engine, counter):
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                    {"GroupID": 1, "Status": "Done", "CountDelta": 2, "BytesDelta": 40},
                ],
            )

    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn)
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in rows}
    assert result == {
        (1, "New"): (5, 100),
        (1, "Done"): (2, 40),
    }


async def test_read_empty(engine, counter):
    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn)
    assert rows == []


async def test_read_combines_folded_and_unfolded(engine, counter):
    ct = counter.counters_table
    now = datetime.now(tz=timezone.utc)

    # Seed a counter row directly (simulating a prior fold)
    async with engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=10, Bytes=200, UpdatedAt=now
                )
            )
            # Add unfolded deltas
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 3, "BytesDelta": 50},
                ],
            )

    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn)
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in rows}
    assert result == {(1, "New"): (13, 250)}


async def test_fold_moves_journal_to_counters(engine, counter):
    jt = counter.journal_table
    ct = counter.counters_table

    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                    {"GroupID": 1, "Status": "Done", "CountDelta": 2, "BytesDelta": 40},
                ],
            )

    n = await counter.fold(engine, batch_size=100)
    assert n == 2

    async with engine.connect() as conn:
        async with conn.begin():
            journal_count = (
                await conn.execute(select(func.count()).select_from(jt))
            ).scalar()
            assert journal_count == 0

            counter_rows = (await conn.execute(select(ct))).all()
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in counter_rows}
    assert result == {
        (1, "New"): (5, 100),
        (1, "Done"): (2, 40),
    }


async def test_fold_upserts_existing_counters(engine, counter):
    ct = counter.counters_table
    now = datetime.now(tz=timezone.utc)

    async with engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=10, Bytes=200, UpdatedAt=now
                )
            )

    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 3, "BytesDelta": 50},
                ],
            )

    await counter.fold(engine)

    async with engine.connect() as conn:
        async with conn.begin():
            rows = (await conn.execute(select(ct))).all()
    assert len(rows) == 1
    assert rows[0].Count == 13
    assert rows[0].Bytes == 250


async def test_fold_returns_count_and_zero_when_empty(engine, counter):
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 1, "BytesDelta": 10},
                ],
            )

    n = await counter.fold(engine)
    assert n == 1

    n = await counter.fold(engine)
    assert n == 0


async def test_fold_batch_size(engine, counter):
    jt = counter.journal_table
    deltas = [
        {"GroupID": i, "Status": "New", "CountDelta": 1, "BytesDelta": 10}
        for i in range(10)
    ]
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(conn, deltas)

    n = await counter.fold(engine, batch_size=3)
    assert n == 3

    async with engine.connect() as conn:
        async with conn.begin():
            remaining = (
                await conn.execute(select(func.count()).select_from(jt))
            ).scalar()
    assert remaining == 7


async def test_read_exact_across_fold(engine, counter):
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                    {"GroupID": 2, "Status": "Done", "CountDelta": 3, "BytesDelta": 60},
                ],
            )

    async with engine.connect() as conn:
        async with conn.begin():
            before = {
                (r.GroupID, r.Status): (r.Count, r.Bytes)
                for r in await counter.read(conn)
            }

    await counter.fold(engine)

    async with engine.connect() as conn:
        async with conn.begin():
            after = {
                (r.GroupID, r.Status): (r.Count, r.Bytes)
                for r in await counter.read(conn)
            }

    assert before == after


async def test_journal_rollback(engine, counter):
    jt = counter.journal_table

    try:
        async with engine.connect() as conn:
            async with conn.begin():
                await counter.journal(
                    conn,
                    [
                        {
                            "GroupID": 1,
                            "Status": "New",
                            "CountDelta": 5,
                            "BytesDelta": 100,
                        },
                    ],
                )
                raise RuntimeError("force rollback")
    except RuntimeError:
        pass

    async with engine.connect() as conn:
        async with conn.begin():
            count = (await conn.execute(select(func.count()).select_from(jt))).scalar()
    assert count == 0


async def test_rebuild_corrects_drift(engine, counter, items_table):
    ct = counter.counters_table
    now = datetime.now(tz=timezone.utc)

    # Insert actual counted rows
    async with engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(items_table).values(
                    [
                        {"ItemID": 1, "GroupID": 1, "Status": "New", "Size": 10},
                        {"ItemID": 2, "GroupID": 1, "Status": "New", "Size": 20},
                        {"ItemID": 3, "GroupID": 1, "Status": "Done", "Size": 30},
                    ]
                )
            )
            # Seed a wrong counter row (drift)
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=99, Bytes=999, UpdatedAt=now
                )
            )

    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Status": items_table.c.Status,
            },
            measure_exprs={
                "Count": func.count(),
                "Bytes": func.sum(items_table.c.Size),
            },
        )
    ]

    n = await counter.rebuild(engine, counted)
    assert n > 0

    # Fold the corrections
    await counter.fold(engine)

    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn)
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in rows}
    assert result == {
        (1, "New"): (2, 30),
        (1, "Done"): (1, 30),
    }


async def test_rebuild_no_correction_when_accurate(engine, counter, items_table):
    ct = counter.counters_table
    now = datetime.now(tz=timezone.utc)

    async with engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(items_table).values(
                    [
                        {"ItemID": 1, "GroupID": 1, "Status": "New", "Size": 10},
                    ]
                )
            )
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=1, Bytes=10, UpdatedAt=now
                )
            )

    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Status": items_table.c.Status,
            },
            measure_exprs={
                "Count": func.count(),
                "Bytes": func.sum(items_table.c.Size),
            },
        )
    ]

    n = await counter.rebuild(engine, counted)
    assert n == 0


async def test_delete_scope(engine, counter):
    ct = counter.counters_table
    jt = counter.journal_table

    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                    {"GroupID": 2, "Status": "New", "CountDelta": 3, "BytesDelta": 60},
                ],
            )

    await counter.fold(engine)

    # Add more journal rows for group 1
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "Done", "CountDelta": 2, "BytesDelta": 40},
                ],
            )

    ct_deleted, jt_deleted = await counter.delete_scope(engine, {"GroupID": 1})
    assert ct_deleted == 1  # one folded counter row for group 1
    assert jt_deleted == 1  # one unfolded journal row for group 1

    async with engine.connect() as conn:
        async with conn.begin():
            counter_rows = (await conn.execute(select(ct))).all()
            journal_rows = (await conn.execute(select(jt))).all()

    assert len(counter_rows) == 1
    assert counter_rows[0].GroupID == 2

    assert len(journal_rows) == 0


async def test_negative_deltas(engine, counter):
    async with engine.connect() as conn:
        async with conn.begin():
            # Start with some items in New
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                ],
            )

    await counter.fold(engine)

    # Transition: move 2 items from New to Done
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {
                        "GroupID": 1,
                        "Status": "New",
                        "CountDelta": -2,
                        "BytesDelta": -40,
                    },
                    {"GroupID": 1, "Status": "Done", "CountDelta": 2, "BytesDelta": 40},
                ],
            )

    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn)
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in rows}
    assert result == {
        (1, "New"): (3, 60),
        (1, "Done"): (2, 40),
    }


async def test_read_with_scope(engine, counter):
    async with engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                    {"GroupID": 2, "Status": "New", "CountDelta": 3, "BytesDelta": 60},
                    {"GroupID": 1, "Status": "Done", "CountDelta": 1, "BytesDelta": 10},
                ],
            )

    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn, scope={"GroupID": 1})
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in rows}
    assert result == {
        (1, "New"): (5, 100),
        (1, "Done"): (1, 10),
    }


async def test_rebuild_scoped(engine, counter, items_table):
    ct = counter.counters_table
    now = datetime.now(tz=timezone.utc)

    async with engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(items_table).values(
                    [
                        {"ItemID": 1, "GroupID": 1, "Status": "New", "Size": 10},
                        {"ItemID": 2, "GroupID": 2, "Status": "New", "Size": 20},
                    ]
                )
            )
            # Wrong counter for group 1 only
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=99, Bytes=999, UpdatedAt=now
                )
            )
            await conn.execute(
                insert(ct).values(
                    GroupID=2, Status="New", Count=1, Bytes=20, UpdatedAt=now
                )
            )

    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Status": items_table.c.Status,
            },
            measure_exprs={
                "Count": func.count(),
                "Bytes": func.sum(items_table.c.Size),
            },
        )
    ]

    n = await counter.rebuild(engine, counted, scope={"GroupID": 1})
    assert n > 0

    await counter.fold(engine)

    async with engine.connect() as conn:
        async with conn.begin():
            rows = await counter.read(conn)
    result = {(r.GroupID, r.Status): (r.Count, r.Bytes) for r in rows}
    assert result[(1, "New")] == (1, 10)
    # Group 2 untouched
    assert result[(2, "New")] == (1, 20)


# -----------------------------------------------------------------------
# (2) Error-path tests
# -----------------------------------------------------------------------


async def test_scope_rejects_non_prefix(sqlite_engine, counter):
    """Scope keys that aren't a prefix of the counter key raise ValueError."""
    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            with pytest.raises(ValueError, match="prefix"):
                await counter.read(conn, scope={"Status": "New"})


async def test_scope_rejects_unknown_key(sqlite_engine, counter):
    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            with pytest.raises(ValueError, match="prefix"):
                await counter.read(conn, scope={"Nonexistent": 1})


async def test_delete_scope_rejects_empty(sqlite_engine, counter):
    with pytest.raises(ValueError, match="non-empty"):
        await counter.delete_scope(sqlite_engine, {})


async def test_rebuild_rejects_unknown_key_exprs(sqlite_engine, counter, items_table):
    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Nonexistent": items_table.c.Status,
            },
            measure_exprs={"Count": func.count()},
        )
    ]
    with pytest.raises(ValueError, match="must match counter key"):
        await counter.rebuild(sqlite_engine, counted)


async def test_rebuild_rejects_missing_key_exprs(sqlite_engine, counter, items_table):
    counted = [
        CountedTable(
            table=items_table,
            key_exprs={"GroupID": items_table.c.GroupID},
            measure_exprs={"Count": func.count()},
        )
    ]
    with pytest.raises(ValueError, match="must match counter key"):
        await counter.rebuild(sqlite_engine, counted)


async def test_rebuild_rejects_unknown_measure_exprs(
    sqlite_engine, counter, items_table
):
    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Status": items_table.c.Status,
            },
            measure_exprs={
                "Count": func.count(),
                "Nonsense": func.sum(items_table.c.Size),
            },
        )
    ]
    with pytest.raises(ValueError, match="unknown measures"):
        await counter.rebuild(sqlite_engine, counted)


# -----------------------------------------------------------------------
# (5) UpdatedAt propagation through fold
# -----------------------------------------------------------------------


async def test_fold_carries_max_inserted_at(sqlite_engine, counter):
    """Fold sets UpdatedAt to MAX(InsertedAt) of the folded journal rows."""
    jt = counter.journal_table
    ct = counter.counters_table

    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 1, "BytesDelta": 10},
                ],
            )

    # Record the journal's InsertedAt
    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            journal_ts = (
                await conn.execute(select(func.max(jt.c.InsertedAt)))
            ).scalar()

    await counter.fold(sqlite_engine)

    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            counter_row = (await conn.execute(select(ct))).one()

    assert counter_row.UpdatedAt == journal_ts


async def test_fold_upsert_keeps_newer_updated_at(sqlite_engine, counter):
    """When upserting, fold keeps the newer of the two timestamps."""
    ct = counter.counters_table
    jt = counter.journal_table

    # Seed a counter row with a known timestamp
    early = datetime(2020, 1, 1, tzinfo=timezone.utc)
    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=10, Bytes=100, UpdatedAt=early
                )
            )

    # Journal a delta (InsertedAt will be now, much later than 2020)
    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [{"GroupID": 1, "Status": "New", "CountDelta": 1, "BytesDelta": 10}],
            )

    journal_ts = None
    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            journal_ts = (
                await conn.execute(select(func.max(jt.c.InsertedAt)))
            ).scalar()

    await counter.fold(sqlite_engine)

    async with sqlite_engine.connect() as conn:
        async with conn.begin():
            row = (await conn.execute(select(ct))).one()

    assert row.UpdatedAt == journal_ts
    assert row.UpdatedAt > early


# -----------------------------------------------------------------------
# (3)+(4) Real declaration smoke tests — BinaryUUID, native enum keys
# -----------------------------------------------------------------------


@pytest.fixture(params=SQL_BACKENDS)
async def real_engine(request):
    """Engine with the full transformation schema, parametrised over backends."""
    meta = Base.metadata
    if request.param == "sqlite":
        url = SQLITE_MEMORY_URL
    else:
        url = request.getfixturevalue(f"{request.param}_db_url")

    eng = await _create_counter_engine(url, meta)
    yield eng

    if request.param != "sqlite":
        async with eng.begin() as conn:
            await conn.run_sync(meta.drop_all)
    await eng.dispose()


async def test_transformation_counter_smoke(real_engine):
    """Journal, read, fold cycle against the real TRANSFORMATION_COUNTER."""
    ctr = TRANSFORMATION_COUNTER
    tid = uuid7()

    async with real_engine.connect() as conn:
        async with conn.begin():
            await ctr.journal(
                conn,
                [
                    {
                        "TransformationID": tid,
                        "Entity": "Input",
                        "Status": "Unassigned",
                        "CountDelta": 10,
                    },
                    {
                        "TransformationID": tid,
                        "Entity": "Parcel",
                        "Status": "Assigned",
                        "CountDelta": 3,
                    },
                ],
            )

    async with real_engine.connect() as conn:
        async with conn.begin():
            rows = await ctr.read(conn, scope={"TransformationID": tid})
    assert len(rows) == 2
    result = {(r.Entity, r.Status): r.Count for r in rows}
    assert result[("Input", "Unassigned")] == 10
    assert result[("Parcel", "Assigned")] == 3

    n = await ctr.fold(real_engine)
    assert n == 2

    async with real_engine.connect() as conn:
        async with conn.begin():
            rows = await ctr.read(conn, scope={"TransformationID": tid})
    result2 = {(r.Entity, r.Status): r.Count for r in rows}
    assert result2 == result


async def test_data_parcels_counter_smoke(real_engine):
    """Journal, read, fold cycle against the real DATA_PARCELS_COUNTER."""
    ctr = DATA_PARCELS_COUNTER
    tid = uuid7()

    async with real_engine.connect() as conn:
        async with conn.begin():
            await ctr.journal(
                conn,
                [
                    {
                        "TransformationID": tid,
                        "Status": "Unassigned",
                        "StorageElement": "SE1",
                        "LFNCountAddedDelta": 5,
                        "LFNSizeAddedDelta": 1000,
                        "LFNCountFreedDelta": 0,
                        "LFNSizeFreedDelta": 0,
                    },
                ],
            )

    async with real_engine.connect() as conn:
        async with conn.begin():
            rows = await ctr.read(conn, scope={"TransformationID": tid})
    assert len(rows) == 1
    assert rows[0].LFNCountAdded == 5
    assert rows[0].LFNSizeAdded == 1000

    n = await ctr.fold(real_engine)
    assert n == 1

    async with real_engine.connect() as conn:
        async with conn.begin():
            rows = await ctr.read(conn, scope={"TransformationID": tid})
    assert rows[0].LFNCountAdded == 5


# -----------------------------------------------------------------------
# (1) Concurrency tests — MySQL/MariaDB only (real row locks)
# -----------------------------------------------------------------------


async def test_fold_skips_uncommitted_journal_rows(concurrent_engine, counter):
    """A fold at READ COMMITTED does not see a writer's uncommitted rows.

    The writer's transaction holds exclusive locks on the new journal rows.
    fold() runs at READ COMMITTED, so uncommitted rows are invisible.
    After the writer commits, the next fold picks them up.
    """
    async with concurrent_engine.connect() as writer:
        async with writer.begin():
            await counter.journal(
                writer,
                [{"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100}],
            )
            # Writer's transaction is still open — fold should see nothing
            n = await counter.fold(concurrent_engine)
            assert n == 0

    # Writer committed on context exit; next fold picks up the row
    n = await counter.fold(concurrent_engine)
    assert n == 1


async def test_rebuild_and_fold_run_concurrently(
    concurrent_engine, counter, items_table
):
    """Rebuild (REBUILD lock) and fold (FOLD lock) don't block each other.

    Both complete within a reasonable timeout, proving they hold
    independent lock rows and don't deadlock.
    """
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(items_table).values(
                    [{"ItemID": 1, "GroupID": 1, "Status": "New", "Size": 10}]
                )
            )
            await counter.journal(
                conn,
                [{"GroupID": 1, "Status": "New", "CountDelta": 1, "BytesDelta": 10}],
            )

    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Status": items_table.c.Status,
            },
            measure_exprs={
                "Count": func.count(),
                "Bytes": func.sum(items_table.c.Size),
            },
        )
    ]

    # Both should complete without deadlock (10s is generous)
    rebuild_n, fold_n = await asyncio.wait_for(
        asyncio.gather(
            counter.rebuild(concurrent_engine, counted, scope={"GroupID": 1}),
            counter.fold(concurrent_engine),
        ),
        timeout=10.0,
    )
    assert fold_n >= 0
    assert rebuild_n >= 0


async def test_delete_scope_waits_for_rebuild(
    concurrent_engine, counter, simple_metadata
):
    """delete_scope blocks until a concurrent rebuild releases its lock.

    delete_scope acquires both REBUILD and FOLD locks.  We manually hold
    the REBUILD lock via SELECT … FOR UPDATE and verify that delete_scope
    cannot proceed until it is released.
    """
    locks = counter_locks_table(simple_metadata)

    async with concurrent_engine.connect() as holder:
        async with holder.begin():
            # Hold the REBUILD lock, simulating a long-running rebuild
            await holder.execute(
                select(locks.c.CounterName)
                .where(
                    locks.c.CounterName == counter.name,
                    locks.c.Operation == "rebuild",
                )
                .with_for_update()
            )

            # delete_scope needs REBUILD + FOLD; it should block on REBUILD
            delete_task = asyncio.create_task(
                counter.delete_scope(concurrent_engine, {"GroupID": 1})
            )

            # Give the task time to reach the lock — it should NOT complete
            done, _ = await asyncio.wait({delete_task}, timeout=1.0)
            assert not done, "delete_scope should be blocked on the REBUILD lock"

        # holder's transaction commits here, releasing the REBUILD lock

    # delete_scope should now complete promptly
    await asyncio.wait_for(delete_task, timeout=10.0)


async def test_concurrent_folds_no_double_count(concurrent_engine, counter):
    """Two concurrent folds serialise on the FOLD lock; each row folds once.

    Journal 10 rows, launch two folds concurrently.  The FOLD lock
    serialises them, so the total folded across both calls equals 10.
    """
    deltas = [
        {"GroupID": i, "Status": "New", "CountDelta": 1, "BytesDelta": 10}
        for i in range(10)
    ]
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            await counter.journal(conn, deltas)

    n1, n2 = await asyncio.wait_for(
        asyncio.gather(
            counter.fold(concurrent_engine, batch_size=100),
            counter.fold(concurrent_engine, batch_size=100),
        ),
        timeout=10.0,
    )
    assert n1 + n2 == 10, f"Expected 10 total folded, got {n1} + {n2}"

    # Verify no rows left in the journal
    jt = counter.journal_table
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            remaining = (
                await conn.execute(select(func.count()).select_from(jt))
            ).scalar()
    assert remaining == 0


async def test_delete_scope_waits_for_fold(concurrent_engine, counter, simple_metadata):
    """delete_scope blocks until a concurrent fold releases the FOLD lock."""
    locks = counter_locks_table(simple_metadata)

    async with concurrent_engine.connect() as holder:
        async with holder.begin():
            # Hold the FOLD lock, simulating a long-running fold
            await holder.execute(
                select(locks.c.CounterName)
                .where(
                    locks.c.CounterName == counter.name,
                    locks.c.Operation == "fold",
                )
                .with_for_update()
            )

            delete_task = asyncio.create_task(
                counter.delete_scope(concurrent_engine, {"GroupID": 1})
            )

            done, _ = await asyncio.wait({delete_task}, timeout=1.0)
            assert not done, "delete_scope should be blocked on the FOLD lock"

        # holder releases the FOLD lock

    await asyncio.wait_for(delete_task, timeout=10.0)


async def test_rebuild_skips_uncommitted_journal_rows(
    concurrent_engine, counter, items_table
):
    """Rebuild's snapshot does not see uncommitted journal rows.

    Under REPEATABLE READ the SELECT that computes corrections uses a
    consistent snapshot, so uncommitted journal inserts from another
    transaction are invisible.  This means rebuild produces corrections
    based only on committed state — the uncommitted rows are neither
    double-counted nor lost (they will be visible to a later rebuild).
    """
    ct = counter.counters_table
    now = datetime.now(tz=timezone.utc)
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            await conn.execute(
                insert(items_table).values(
                    [{"ItemID": 1, "GroupID": 1, "Status": "New", "Size": 10}]
                )
            )
            await conn.execute(
                insert(ct).values(
                    GroupID=1, Status="New", Count=1, Bytes=10, UpdatedAt=now
                )
            )

    counted = [
        CountedTable(
            table=items_table,
            key_exprs={
                "GroupID": items_table.c.GroupID,
                "Status": items_table.c.Status,
            },
            measure_exprs={
                "Count": func.count(),
                "Bytes": func.sum(items_table.c.Size),
            },
        )
    ]

    writer_started = asyncio.Event()

    async def writer_holds_uncommitted():
        async with concurrent_engine.connect() as writer:
            async with writer.begin():
                await counter.journal(
                    writer,
                    [
                        {
                            "GroupID": 1,
                            "Status": "New",
                            "CountDelta": 5,
                            "BytesDelta": 50,
                        }
                    ],
                )
                writer_started.set()
                # Hold the transaction open while rebuild runs
                await asyncio.sleep(5)

    writer_task = asyncio.create_task(writer_holds_uncommitted())
    await writer_started.wait()

    # Rebuild sees: source=(1,10), counter=(1,10), journal=(empty in snapshot)
    # No drift → no corrections
    n = await counter.rebuild(concurrent_engine, counted, scope={"GroupID": 1})
    assert n == 0, "rebuild should not see uncommitted journal rows"

    writer_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await writer_task


async def test_read_consistency_across_fold(concurrent_engine, counter):
    """read() returns the same totals before and after a concurrent fold.

    This is the core invariant: read unions counters + journal, so the
    answer is the same regardless of how many rows have been folded.
    """
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            await counter.journal(
                conn,
                [
                    {"GroupID": 1, "Status": "New", "CountDelta": 5, "BytesDelta": 100},
                    {"GroupID": 1, "Status": "Done", "CountDelta": 3, "BytesDelta": 60},
                ],
            )

    # Read before fold
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            before = {
                (r.GroupID, r.Status): (r.Count, r.Bytes)
                for r in await counter.read(conn)
            }

    # Fold moves journal rows into counters
    n = await counter.fold(concurrent_engine)
    assert n == 2

    # Read after fold — same totals
    async with concurrent_engine.connect() as conn:
        async with conn.begin():
            after = {
                (r.GroupID, r.Status): (r.Count, r.Bytes)
                for r in await counter.read(conn)
            }

    assert before == after
