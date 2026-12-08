# Coding Conventions

TODO: update

DO NOT FORGET TESTS

Most style are enforced with the pre-commit hooks which automatically reformat the code and sort the imports.
Code should follow PEP-8, particularly for [naming conventions](https://peps.python.org/pep-0008/#prescriptive-naming-conventions) as these aren't modified by the pre-commit hooks.

## Module Specifications

Depending on which module you are using, there could be rules to follow that are listed below.

<table>
<thead>
<tr>
    <th>Module</th>
    <th>Do</th>
    <th>Do not</th>
<tr>
</thead>

<tr>
<td>

`pytest`</td>

<td>

```python
import pytest


@pytest.fixture
def my_ficture(): ...
```

</td>

<td>

```python
from pytest import fixture


@fixture
def my_ficture(): ...
```

</td>
</tr>

<tr>
<td>

`datetime`

</td>

<td>

```python
from datetime import datetime, timedelta, timezone

delay = datetime.now(tz=timezone.utc) + timedelta(hours=1)
```

</td>

<td>

```python
import datetime

delay = datetime.datetime.now() + datetime.timedelta(hours=1)
```

</td>
</tr>

<tr>
<td>

`pydantic`

</td>

<td>

```python
from pydantic import BaseModel


class HeartbeatData(BaseModel, allow_inf_nan=False):
    load_average: float | None = None
```

</td>

<td>

```python
from pydantic import BaseModel, Field


class HeartbeatData(BaseModel):
    # Only guards this field: any float added later is unchecked
    load_average: float | None = Field(None, allow_inf_nan=False)
```

</td>
</tr>

<tr>
<td>

`SQL Alchemy`

</td>

<td>

```python
class Owners(Base):
    __tablename__ = "Owners"
    owner_id: Mapped[int] = mapped_column(
        "OwnerID", Integer, primary_key=True, autoincrement=True
    )
    creation_time: Mapped[datetime_now] = mapped_column("CreationTime")
    name: Mapped[str255] = mapped_column("Name")
```

</td>

<td>

```python
class Owners(Base):
    __tablename__ = "Owners"
    OwnerID: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    CreationTime: Mapped[datetime_now]
    Name: Mapped[str255]
```

</td>
</tr>

<tr>
<td>

`SQL Alchemy` (`IN` lists)

</td>

<td>

```python
from diracx.db.sql.utils import fetch_in_chunks

rows = await fetch_in_chunks(
    self.conn,
    lambda chunk: select(Jobs.job_id, Jobs.status).where(Jobs.job_id.in_(chunk)),
    job_ids,
)
```

</td>

<td>

```python
# One IN list of unbounded length
stmt = select(Jobs.job_id, Jobs.status).where(Jobs.job_id.in_(job_ids))
rows = await self.conn.execute(stmt)
```

</td>
</tr>

</table>

When a list of values comes from the caller, use `fetch_in_chunks` for queries and `execute_in_chunks` for `UPDATE` and `DELETE`. They split the list into chunks of `IN_CHUNK_SIZE` values, because long `IN` lists make MySQL fall back to a full table scan. Splitting is only correct when each row depends on a single value: queries with `LIMIT` or aggregates across values have to stay as a single statement. Both helpers sort the values before splitting them, so concurrent transactions take their row locks in the same order. This only holds when the statement locks rows through an index on the column in the `IN` list; if the locks are ordered by another column, for example because the `IN` column has no index, keep a single statement.

## Structure

The following structures principles may also be followed:

- `__init__.py` should not contain code, but `__all__` as a list
- At a package level (routers for example) we have as few files as possible
- The package level `__init__.py` should contain an empty `__all__` and the modules at that level should expose their respective public API
- If the files have much in common (think of jobs, which have the sandbox, the joblogging, etc), we put them in a subpackage (e.g routers.job). The code goes in a specific file (job.py, joblogging.py)
- At subpackage level, `__init__.py` should expose the public API through the `__all__` list by importing from the modules at that level. These submodules should not contain an `__all__`

See [this issue](https://github.com/DIRACGrid/diracx/issues/268).

## Architecture

To make sure that each part of DiracX is doing only what it is supposed to do, you also need to follow these instructions:

- `diracx-routers` should deal with user interactions through HTTPs. It is expected to deal with permissions and should call `diracx-logic`. Results returned should be translated into HTTP responses.
- `diracx-tasks` should deal with work that runs in the background, periodically or on request. It is expected to deal with scheduling, locks and retries, and should call `diracx-logic`. It has the same role as `diracx-routers`, with the task system in place of HTTP.
- `diracx-logic` should embed Dirac specificities. It should encapsulate the logic of the services and should call `diracx-db` to interact with databases.
- `diracx-db` should contain atomic methods (complex logic is expected to be located in `diracx-logic`).

`diracx-routers` and `diracx-tasks` are the two entry points to the same logic, and neither should contain any of it:

- A route or a task declares the databases it needs as parameters, so that they are injected, and passes them to a `diracx-logic` function. It should not call the methods of a database that read or write. A task that has to choose when its work is committed may open the transaction itself (`async with db:`), and still leaves the queries to `diracx-logic`.
- A rule about the state of the system, such as whether a transformation may be fed, belongs in `diracx-logic`, even when only a task uses it today.
- The `execute()` method of a task should be short: it calls `diracx-logic` and returns the result.

For example, the task that cleans the sandbox store only sets when and how it runs, and calls one function of `diracx-logic`:

```python
@dataclasses.dataclass
class CleanSandboxStoreTask(PeriodicBaseTask):
    priority = Priority.BACKGROUND
    size = Size.MEDIUM
    retry_policy = ExponentialBackoff(base_delay_seconds=300, max_retries=3)
    default_schedule = CronSchedule("0 6 * * *")

    async def execute(
        self,
        sandbox_metadata_db: Annotated[SandboxMetadataDB, NoTransaction()],
        settings: SandboxStoreSettings,
    ) -> int:
        return await clean_sandboxes(sandbox_metadata_db, settings)
```

Keeping the logic out of both means the same function can be called from a route, from a task and from a test, without the HTTP server or the task system. See the [logic part of the advanced tutorial](../tutorials/advanced-tutorial/logic.md) for a worked example.

### Error handling boundaries

- `diracx-db` and `diracx-logic` should raise domain exceptions (typically `DiracError` subclasses), and should not depend on `fastapi`.
- `diracx-routers` is the HTTP boundary and should translate known backend/domain exceptions into `HTTPException` with the desired status code, message, and headers.
- `diracx-tasks` should not translate exceptions. An exception raised by `diracx-logic` leaves `execute()` and is given to the retry policy of the task, which decides whether the task runs again (see [Add a task](../how-to/add-a-task.md#retries-and-error-handling)).
- `DiracError` handling registered at app level (see diracx-routers/src/diracx/routers/factory.py, especially `app.add_exception_handler(DiracError, cast(handler_signature, dirac_error_handler))`) is a fallback safety net for uncaught domain exceptions, not a replacement for explicit mapping when the router needs specific HTTP behavior.
- Protocol-specific responses can be handled directly in routers when `HTTPException` shape is not suitable (for example OAuth2-style payloads in tokens.py), e.g. by returning a `JSONResponse` directly.
