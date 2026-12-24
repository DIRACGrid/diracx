"""The MCSimulation workgraph of #1080, ingested end to end.

Three transformations, each a Workflow running the same tool; boole-moore
runs it through a nested workflow. The fixture is the document a client
submits, as ``cwltool --pack`` writes it.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from sqlalchemy import func, select, update

from diracx.core.cwl import (
    NotSelfContainedError,
    PolicyViolationError,
    entry_identity,
    subgraph,
)
from diracx.core.exceptions import DiracError, ProcessNotFoundError
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.schema import Processes
from diracx.logic.transformations import processes
from diracx.logic.transformations.processes import (
    StoredProcess,
    check_submission,
    load_process,
    store_process,
)
from diracx.logic.transformations.validation import InvalidProcessError

FIXTURE = (
    Path(__file__).parents[3]
    / "diracx-core"
    / "tests"
    / "fixtures"
    / "mc-simulation.packed.json"
)
TRANSFORMATIONS = ("#gauss.cwl", "#boole-moore.cwl", "#merge.cwl")


@pytest.fixture
def packed() -> dict:
    return json.loads(FIXTURE.read_text())


@pytest.fixture
async def transformation_db():
    db = TransformationDB("sqlite+aiosqlite:///:memory:")
    async with db.engine_context():
        async with db.engine.begin() as conn:
            await conn.run_sync(db.metadata.create_all)
        yield db


def entry(document: dict, entry_id: str) -> dict:
    return next(e for e in document["$graph"] if e["id"] == entry_id)


async def count_processes(db: TransformationDB) -> int:
    return await db.conn.scalar(select(func.count()).select_from(Processes))


async def test_each_transformation_is_one_row_a_runner_can_start(
    transformation_db: TransformationDB, packed
):
    async with transformation_db as db:
        ids = {e: await store_process(db, packed, e) for e in TRANSFORMATIONS}
        assert await count_processes(db) == 3
        loaded = {e: await load_process(db, pid) for e, pid in ids.items()}
    for entry_id, process_id in ids.items():
        assert process_id == entry_identity(packed, entry_id)
        assert loaded[entry_id] == StoredProcess(subgraph(packed, entry_id), entry_id)


async def test_resubmitting_stores_nothing_new(
    transformation_db: TransformationDB, packed
):
    async with transformation_db as db:
        first = await store_process(db, packed, "#merge.cwl")
        again = await store_process(db, copy.deepcopy(packed), "#merge.cwl")
        assert first == again
        assert await count_processes(db) == 1


def test_the_document_is_validated_before_anything_reads_it(packed, monkeypatch):
    def refuse(document):
        raise InvalidProcessError("refused")

    monkeypatch.setattr(processes, "validate_packed", refuse)
    for name in ("check_self_contained", "check_policy"):
        monkeypatch.setattr(processes, name, None)
    with pytest.raises(InvalidProcessError, match="refused"):
        check_submission(packed)


async def test_storing_leaves_checking_to_the_caller(
    transformation_db: TransformationDB, packed, monkeypatch
):
    """A caller storing several entries of a document checks it once."""

    def check(document):
        raise AssertionError("store_process checked the document")

    monkeypatch.setattr(processes, "check_submission", check)
    async with transformation_db as db:
        await store_process(db, packed, "#merge.cwl")
        assert await count_processes(db) == 1


async def test_storing_a_stored_process_does_not_read_it_back(
    transformation_db: TransformationDB, packed, monkeypatch
):
    """A row can be a MiB: whether it exists is read from its key alone."""
    async with transformation_db as db:
        await store_process(db, packed, "#merge.cwl")

        async def get_processes(process_ids):
            raise AssertionError("a stored document was read back")

        monkeypatch.setattr(db, "get_processes", get_processes)
        await store_process(db, packed, "#merge.cwl")
        assert await count_processes(db) == 1


async def test_an_edit_stores_a_new_row_and_keeps_the_old(
    transformation_db: TransformationDB, packed
):
    async with transformation_db as db:
        before = await store_process(db, packed, "#merge.cwl")
        entry(packed, "#merge.cwl")["doc"] = "Merge differently"
        after = await store_process(db, packed, "#merge.cwl")
        assert before != after
        assert await count_processes(db) == 2


@pytest.mark.parametrize(
    "mutate, error",
    [
        (
            lambda d: entry(d, "#lb-run-app.cwl")["inputs"][0].update(
                default={"class": "Directory", "location": "https://example.org/d"}
            ),
            NotSelfContainedError,
        ),
        (
            lambda d: entry(d, "#merge.cwl")["steps"][0].update(run="merge.cwl"),
            InvalidProcessError,
        ),
        (
            lambda d: entry(d, "#lb-run-app.cwl")["requirements"].append(
                {"class": "DockerRequirement", "dockerFile": "FROM alpine"}
            ),
            PolicyViolationError,
        ),
        (
            lambda d: entry(d, "#merge.cwl").update(nonsense=1),
            InvalidProcessError,
        ),
        # Malformed documents, which the checks after validation cannot read
        (lambda d: d.update({"$graph": None}), InvalidProcessError),
        (lambda d: entry(d, "#merge.cwl").update(steps="abc"), InvalidProcessError),
        (
            lambda d: entry(d, "#lb-run-app.cwl").update(id=["#lb-run-app.cwl"]),
            InvalidProcessError,
        ),
    ],
)
def test_refused_documents(packed, mutate, error):
    mutate(packed)
    with pytest.raises(error):
        check_submission(packed)


async def test_a_process_packed_as_itself_is_stored(
    transformation_db: TransformationDB, packed
):
    # cwltool --pack writes a process that runs nothing without a $graph
    tool = {"cwlVersion": "v1.2", **entry(packed, "#lb-run-app.cwl"), "id": "#main"}
    async with transformation_db as db:
        process_id = await store_process(db, tool, "#main")
        assert await load_process(db, process_id) == StoredProcess(tool, "#main")


async def test_an_unknown_entry_is_refused(transformation_db: TransformationDB, packed):
    async with transformation_db as db:
        with pytest.raises(KeyError):
            await store_process(db, packed, "#nowhere.cwl")


async def test_loading_an_unknown_process_is_refused(
    transformation_db: TransformationDB,
):
    async with transformation_db as db:
        with pytest.raises(ProcessNotFoundError) as e:
            await load_process(db, b"x" * 32)
    # A domain error, which a router reports as the client's, not a 500
    assert isinstance(e.value, DiracError)
    assert e.value.process_id == b"x" * 32
    assert e.value.detail == f"Process {(b'x' * 32).hex()} not found"


async def test_a_stored_row_that_does_not_match_its_identity_is_refused(
    transformation_db: TransformationDB, packed
):
    async with transformation_db as db:
        merge = await store_process(db, packed, "#merge.cwl")
        gauss = await store_process(db, packed, "#gauss.cwl")
        swapped = (await db.get_processes([gauss]))[gauss]
        await db.conn.execute(
            update(Processes)
            .where(Processes.process_id == merge)
            .values({Processes.process: swapped})
        )
        with pytest.raises(ValueError, match="does not match its content"):
            await load_process(db, merge)


def test_an_oversized_document_is_refused_before_it_is_validated(packed, monkeypatch):
    """Validation takes seconds for a large document; the size limit bounds it."""

    def validate(document):
        raise AssertionError("an oversized document was validated")

    monkeypatch.setattr(processes, "validate_packed", validate)
    entry(packed, "#merge.cwl")["doc"] = "x" * (1024 * 1024)
    with pytest.raises(PolicyViolationError, match="more than 1048576"):
        check_submission(packed)


def test_a_document_nested_too_deeply_is_refused_before_it_is_validated(
    packed, monkeypatch
):
    """cwl-utils recurses: it never sees a document deeper than the bound."""

    def validate(document):
        raise AssertionError("a document too deep was validated")

    monkeypatch.setattr(processes, "validate_packed", validate)
    value = "x"
    for _ in range(5000):
        value = {"a": value}
    entry(packed, "#merge.cwl")["doc"] = value
    with pytest.raises(PolicyViolationError, match="more than the 30 accepted"):
        check_submission(packed)
