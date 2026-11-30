## Use journalled counters

Journalled counters (DX-ADR-009) provide exact, lock-free counts of rows grouped by a key. Writers append signed deltas to a journal in the same transaction as the change they describe; a periodic fold task aggregates those deltas into a compact counters table. Because `read()` unions both halves, the counts are always exact regardless of fold lag.

The implementation lives in `diracx-db/src/diracx/db/sql/utils/counters.py`, whose module docstring is the canonical reference.

### Declare a counter

In your schema module, call `journalled_counter()` on the database metadata. This generates two tables (`<Name>Counters` and `<Name>CounterJournal`) and a shared `CounterLocks` table.

```python
from sqlalchemy import BigInteger, String

from diracx.db.sql.utils.counters import journalled_counter

MY_COUNTER = journalled_counter(
    Base.metadata,
    "File",
    key=[("DatasetID", BigInteger()), ("Status", String(32))],
    measures=["Count", "Bytes"],
)
```

- **key** — the columns counts are grouped by, in primary-key order. The first key column is typically a scope identifier (e.g. a transformation ID).
- **measures** — the additive quantities the counter sums (each stored as `BIGINT`).

### Write deltas

Inside the caller's transaction, append pre-aggregated deltas:

```python
await MY_COUNTER.journal(
    conn,
    [
        {"DatasetID": 7, "Status": "New", "CountDelta": -2, "BytesDelta": -30},
        {"DatasetID": 7, "Status": "Copied", "CountDelta": +2, "BytesDelta": +30},
    ],
)
```

The journal table has no foreign key to the counted table, so the insert never takes a lock on a row it does not own.

### Read counts

```python
rows = await MY_COUNTER.read(conn, scope={"DatasetID": 7})
```

Always pass a `scope` that fixes a prefix of the key. An unscoped read scans both full tables and logs a warning.

### Fold (periodic task)

```python
n = await MY_COUNTER.fold(engine, batch_size=5000)
if n == batch_size:
    # Journal had more rows than the batch; schedule another fold.
    ...
```

`fold()` opens its own transaction at `READ COMMITTED`. It claims journal rows with `SELECT … FOR UPDATE SKIP LOCKED`, aggregates them into the counters table, and deletes the originals. Concurrent folds serialise on the `FOLD` lock row in `CounterLocks`.

### Rebuild (maintenance)

Rebuild recounts from the source tables and writes correction deltas into the journal:

```python
from diracx.db.sql.utils.counters import CountedTable

counted = [
    CountedTable(
        Files,
        key_exprs={"DatasetID": Files.c.DatasetID, "Status": Files.c.Status},
        measure_exprs={"Count": func.count(), "Bytes": func.sum(Files.c.Size)},
    )
]
await MY_COUNTER.rebuild(engine, counted, scope={"DatasetID": 7})
```

Prefer scoped rebuilds. An unscoped rebuild holds a `REPEATABLE READ` snapshot for the full recount, which degrades journal reads system-wide.

### Delete a scope

After the counted rows are unwritable and deleted:

```python
ct_deleted, jt_deleted = await MY_COUNTER.delete_scope(engine, {"DatasetID": 7})
```

### Seed lock rows on initialisation

Each counter needs rows in `CounterLocks` before `fold()` or `rebuild()` can run. The DB initialisation should seed them:

```python
from diracx.db.sql.utils.counters import counter_locks_table, journalled_counters

locks = counter_locks_table(metadata)
for counter in journalled_counters(metadata):
    # Insert lock rows (use INSERT OR IGNORE for idempotency)
    await conn.execute(insert(locks), counter.lock_rows())
```

### Further reading

- **ADR**: `docs/explanations/adr/0009-journalled-counters.md`
- **Module docstring**: `diracx-db/src/diracx/db/sql/utils/counters.py`
- **Tests**: `diracx-db/tests/transformation/test_counters.py`
