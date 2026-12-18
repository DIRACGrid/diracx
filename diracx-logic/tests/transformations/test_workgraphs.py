"""Tests for single-transformation workgraph submission (DX-ADR-007)."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import func, select, update

from diracx.core.cwl import decompose, entry_identity, format_reference, subgraph
from diracx.core.exceptions import (
    InvalidWorkgraphError,
    InvalidWorkgraphTransitionError,
    WorkgraphNotFoundError,
)
from diracx.core.hashing import hash_json
from diracx.core.models.transformation import TransformationStatus, WorkgraphStatus
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.schema import (
    Processes,
    RequirementsTemplates,
    TransformationLog,
    Transformations,
    WorkgraphLog,
    Workgraphs,
)
from diracx.logic.transformations import (
    compile_workgraph,
    start_workgraph,
    submit_workgraph,
)
from diracx.logic.transformations.workgraphs import WORKGRAPH_HINT, _local

# What the CLI submits for diracx-cli's fixtures/workgraphs, which its tests
# keep in step: the packed document, and the dirac: hints beside it
EXAMPLES = Path(__file__).parent / "workgraphs"

Hints = dict[str, dict[str, Any]]


def load(name: str) -> tuple[dict[str, Any], Hints]:
    return (
        json.loads((EXAMPLES / f"{name}.packed.json").read_text()),
        json.loads((EXAMPLES / f"{name}.hints.json").read_text()),
    )


def main_of(document: dict[str, Any]) -> dict[str, Any]:
    """The #main entry of a packed document, or the document itself."""
    if "$graph" not in document:
        return document
    return next(e for e in document["$graph"] if e["id"] == "#main")


def step_of(document: dict[str, Any]) -> dict[str, Any]:
    return main_of(document)["steps"][0]


# --------------------------------------------------------------------------
# Compilation
# --------------------------------------------------------------------------


def test_simulation():
    """A packed document whose step runs another $graph entry."""
    document, hints = load("simulation")
    original = copy.deepcopy((document, hints))
    compiled = compile_workgraph(document, hints)
    assert (document, hints) == original

    t = compiled.transformation
    # The step's id is MCSimulation too: cwltool rewrote this to its id when
    # the hints were packed with the document
    assert compiled.type == t.type == "MCSimulation"
    assert t.feeder == "Seeds"
    assert t.feeder_args == {"target_events": 600000, "events_per_seed": 1000}
    assert (t.packer, t.packer_args) == ("FixedSize", {"group_size": 1})
    assert t.requirements_template_id is None
    assert compiled.requirements_templates == {}
    assert t.annotations == {
        "name": "MCSimulation",
        "label": "MCSimulation",
        "doc": "Gauss, one seed per job",
    }
    assert compiled.annotations == {
        "id": "#main",
        "label": "MC simulation",
        "doc": "Gauss, one seed per job.",
    }

    # The process is the document the step runs, under its #1114 identity
    assert t.process_id == entry_identity(document, "#gauss.cwl")
    assert compiled.processes == {t.process_id: subgraph(document, "#gauss.cwl")}

    # The stripped spec is #main, its step running the stored process
    stripped = compiled.stripped_spec
    assert "$graph" not in stripped
    assert stripped["id"] == "#main"
    assert stripped["cwlVersion"] == "v1.2"
    assert stripped["steps"][0]["run"] == format_reference(t.process_id)
    assert stripped["steps"][0]["in"] == step_of(document)["in"]
    assert "diracgrid.org/cwl#" not in json.dumps(
        {k: v for k, v in stripped.items() if k != "$namespaces"}
    )


def test_data_processing_inline_run():
    """An inline run body; a non-fed input is a job parameter."""
    document, hints = load("data-processing")
    compiled = compile_workgraph(document, hints)
    t = compiled.transformation
    assert compiled.type == "Sprucing"
    assert t.feeder == "LHCbBookkeeping"
    assert t.feeder_args["fileType"] == "RAW"
    requirements = {"priority": 2, "output_se": "CERN-BUFFER"}
    assert t.requirements_template_id == hash_json(requirements)
    assert compiled.requirements_templates == {hash_json(requirements): requirements}
    assert t.annotations == {"name": "sprucing"}

    # The inline body has the identity it has inside the workgraph
    assert t.process_id in decompose(document)
    (stored,) = compiled.processes.values()
    assert stored["class"] == "CommandLineTool"
    assert stored["cwlVersion"] == "v1.2"
    assert entry_identity(stored) == t.process_id
    assert compiled.stripped_spec["steps"][0]["run"] == format_reference(t.process_id)


def test_single_process_document():
    """A document without $graph, its process inline, and no feeder."""
    document, hints = load("parameters-only")
    compiled = compile_workgraph(document, hints)
    t = compiled.transformation
    assert (t.feeder, t.feeder_args) == (None, None)
    assert t.packer == "FixedSize"
    assert t.process_id in decompose(document)
    assert compiled.stripped_spec["steps"][0]["run"] == format_reference(t.process_id)


def _without_hash(value: Any) -> Any:
    """Return ``value`` with the leading ``#`` of every id and reference removed."""
    if isinstance(value, dict):
        return {_without_hash(k): _without_hash(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_without_hash(v) for v in value]
    if isinstance(value, str) and value.startswith("#"):
        return value[1:]
    return value


def test_hints_are_matched_to_ids_written_without_hash():
    """A hand-written document need not start its ids with ``#``."""
    document, hints = load("parameters-only")
    compiled = compile_workgraph(_without_hash(document), _without_hash(hints))
    assert compiled.transformation.packer == "FixedSize"


def _to_map_form(entries: list[dict[str, Any]], key: str) -> dict[str, Any]:
    return {
        _local(entry["id"], "main") if key == "name" else entry["id"]: {
            k: v for k, v in entry.items() if k != "id"
        }
        for entry in entries
    }


@pytest.mark.parametrize("key", ["name", "id"])
def test_hints_are_matched_to_entries_in_map_form(key):
    """An entry keyed by its name, or its full id, has the id CWL gives it."""
    document, hints = load("parameters-only")
    document["inputs"] = _to_map_form(document["inputs"], key)
    document["steps"] = _to_map_form(document["steps"], key)
    hints["#main/message"] = {
        "Feeder": {"name": "Seeds", "args": {"target_events": 10, "events_per_seed": 1}}
    }
    compiled = compile_workgraph(document, hints)
    assert compiled.transformation.packer == "FixedSize"
    assert compiled.transformation.feeder == "Seeds"


def test_identifiers_are_minted_per_compilation():
    first = compile_workgraph(*load("simulation"))
    second = compile_workgraph(*load("simulation"))
    assert first.workgraph_id != second.workgraph_id
    assert (
        first.transformation.transformation_id
        != second.transformation.transformation_id
    )
    assert first.transformation.process_id == second.transformation.process_id


# --------------------------------------------------------------------------
# Invalid documents
# --------------------------------------------------------------------------


def errors_of(document: Any, hints: Any) -> list[str]:
    with pytest.raises(InvalidWorkgraphError) as exc_info:
        compile_workgraph(document, hints)
    return exc_info.value.errors


def simulation() -> tuple[dict[str, Any], Hints]:
    return load("simulation")


def gauss_of(document: dict[str, Any]) -> dict[str, Any]:
    return next(e for e in document["$graph"] if e["id"] == "#gauss.cwl")


def test_not_an_object():
    assert errors_of([], {}) == ["the document must be a JSON object"]


def test_hints_not_by_owner():
    document, _ = simulation()
    assert errors_of(document, {"#main": "Workgraph"}) == [
        "hints must map owner ids to dirac: hints by name"
    ]


def test_wrong_cwl_version():
    document, hints = simulation()
    document["cwlVersion"] = "v1.0"
    (error,) = errors_of(document, hints)
    assert "Only CWL v1.2 is supported" in error


def test_prefixed_dirac_names_are_refused():
    """dirac: names in the document are refused, prefixed or not."""
    document, hints = simulation()
    main_of(document)["hints"] = [{"class": "dirac:Workgraph"}]
    (error,) = errors_of(document, hints)
    assert "uses the $namespaces prefix 'dirac'" in error


def test_a_document_carrying_dirac_hints_is_refused():
    """A client that packed them with the document: cwltool may have rewritten them."""
    document, hints = simulation()
    main_of(document)["hints"] = [
        {"class": WORKGRAPH_HINT, "schema_version": "1.0", "type": "MCSimulation"}
    ]
    (error,) = errors_of(document, hints)
    assert "#main: dirac:Workgraph must be submitted in hints" in error


def test_run_outside_the_document():
    """cwl-utils validation reads nothing, so a run in another file is refused."""
    document, hints = simulation()
    step_of(document)["run"] = "transformations/gauss.cwl"
    (error,) = errors_of(document, hints)
    assert "undefined reference to `transformations/gauss.cwl`" in error


def test_malformed_process_is_refused():
    """check_submission validates every entry with cwl-utils first."""
    document, hints = simulation()
    gauss_of(document)["baseCommand"] = {"not": "a command"}
    (error,) = errors_of(document, hints)
    assert error.startswith("Object `#gauss.cwl` is not valid")


def test_policy_refuses_built_image():
    """An image built on the worker node is refused (check_policy, #1116)."""
    document, hints = simulation()
    gauss_of(document)["requirements"] = [
        {"class": "DockerRequirement", "dockerFile": "FROM centos:7"}
    ]
    (error,) = errors_of(document, hints)
    assert "dockerFile" in error


def test_policy_refuses_unknown_hint():
    """cwl-utils accepts any hint; check_policy accepts only those it knows."""
    document, hints = simulation()
    gauss_of(document)["hints"] = [{"class": "https://example.org/cwl#Custom"}]
    (error,) = errors_of(document, hints)
    assert "https://example.org/cwl#Custom hint" in error


def test_unknown_requirement_is_refused():
    """cwl-utils refuses it before check_policy, which refuses it too."""
    document, hints = simulation()
    gauss_of(document)["requirements"] = [{"class": "https://example.org/cwl#Custom"}]
    (error,) = errors_of(document, hints)
    assert "`#gauss.cwl` is not valid" in error
    assert "the `requirements` field is not valid" in error


def test_policy_refuses_oversized_process():
    document, hints = simulation()
    gauss_of(document)["doc"] = "x" * (300 * 1024)
    (error,) = errors_of(document, hints)
    assert "#gauss.cwl is" in error
    assert "bytes, more than" in error


def test_entries_running_one_another_too_deeply():
    """A chain of $graph entries passes the checks but cannot be hashed."""
    document, hints = simulation()
    step_of(document)["run"] = "#chain0"
    document["$graph"] += [
        {
            "class": "Workflow",
            "id": f"#chain{i}",
            "inputs": [],
            "outputs": [],
            "steps": [
                {
                    "id": f"#chain{i}/step",
                    "run": f"#chain{i + 1}" if i < 4999 else "#gauss.cwl",
                    "in": [],
                    "out": [],
                }
            ],
        }
        for i in range(5000)
    ]
    assert errors_of(document, hints) == [
        "the document is nested too deeply to be read"
    ]


def deeper(value: Any, levels: int) -> Any:
    for _ in range(levels):
        value = {"a": value}
    return value


def test_a_document_nested_too_deeply_is_refused():
    """Refused before anything is stored, whatever the database's limit."""
    document, hints = simulation()
    main_of(document)["inputs"][0]["default"] = deeper("x", 40)
    (error,) = errors_of(document, hints)
    assert "levels deep, more than the 30 accepted" in error


def test_hints_nested_too_deeply_are_refused():
    """They are stored too, as requirement templates and annotations."""
    document, hints = simulation()
    # The hints, an owner, a hint: its fields are three levels down
    hints["#main"]["Workgraph"]["deep"] = deeper("x", 27)
    assert errors_of(document, hints) == [
        "the hints are nested 31 levels deep, more than the 30 accepted"
    ]
    hints["#main"]["Workgraph"]["deep"] = deeper("x", 26)
    assert not any("levels deep" in error for error in errors_of(document, hints))


def test_packed_without_main():
    document, hints = simulation()
    main_of(document)["id"] = "#workgraph"
    assert errors_of(document, hints) == ["a packed workgraph needs a #main entry"]


def test_unknown_owner_is_refused():
    """A hint for an object the document does not have is not ignored."""
    document, hints = simulation()
    hints["#main/nothing"] = {"Feeder": {"name": "x"}}
    assert errors_of(document, hints) == [
        "dirac:Feeder is on #main/nothing, which the document does not have"
    ]


@pytest.mark.parametrize(
    "owner,name",
    [
        ("#gauss.cwl", "Job"),
        ("#main/MCSimulation", "Feeder"),
        ("#main/events", "Transformation"),
        ("#main", "Feeder"),
    ],
)
def test_unsupported_hint_is_refused(owner, name):
    document, hints = simulation()
    hints.setdefault(owner, {})[name] = {}
    assert errors_of(document, hints) == [f"dirac:{name} on {owner} is not supported"]


def test_inline_process_is_an_owner():
    """Cwltool gives an inline run no id; its hints are on <step id>/run."""
    document, hints = load("data-processing")
    hints["#main/sprucing/run"] = {"Job": {}}
    assert errors_of(document, hints) == [
        "dirac:Job on #main/sprucing/run is not supported"
    ]


def test_not_a_workflow():
    document, hints = load("parameters-only")
    document["class"] = "CommandLineTool"
    del document["steps"]
    document["outputs"] = []
    errors = errors_of(document, hints)
    assert "a workgraph must be a Workflow, not 'CommandLineTool'" in errors


def test_missing_workgraph_hint():
    document, hints = simulation()
    del hints["#main"]
    assert errors_of(document, hints) == [
        "the workflow must carry the dirac:Workgraph hint"
    ]


def test_missing_type():
    document, hints = simulation()
    del hints["#main"]["Workgraph"]["type"]
    assert errors_of(document, hints) == ["dirac:Workgraph.type: Field required"]


def test_unsupported_hint_field():
    """Fields beyond deliverable 1 are rejected, not silently dropped."""
    document, hints = simulation()
    hints["#main"]["Workgraph"]["approving"] = [{"action": "Manual"}]
    assert errors_of(document, hints) == [
        "dirac:Workgraph.approving: Extra inputs are not permitted"
    ]


def test_several_steps():
    document, hints = simulation()
    second = copy.deepcopy(step_of(document))
    second["id"] = "#main/MCReconstruction"
    main_of(document)["steps"].append(second)
    assert errors_of(document, hints) == [
        "a workgraph must have exactly one step for now, not 2"
    ]


def test_no_step():
    document, hints = load("parameters-only")
    document["steps"] = []
    del hints["#main/echo"]
    assert errors_of(document, hints) == [
        "a workgraph must have exactly one step for now, not 0"
    ]


def test_bare_step():
    document, hints = simulation()
    del hints["#main/MCSimulation"]
    assert errors_of(document, hints) == [
        "steps.MCSimulation: the step must carry dirac:Transformation"
    ]


def test_missing_packer():
    document, hints = simulation()
    del hints["#main/MCSimulation"]["Transformation"]["packer"]
    assert errors_of(document, hints) == [
        "steps.MCSimulation.dirac:Transformation.packer: Field required"
    ]


def test_inline_run_of_graph_entries():
    """An inline workflow running $graph entries waits for store_process."""
    document, hints = simulation()
    step_of(document)["run"] = {
        "class": "Workflow",
        "inputs": [],
        "outputs": [],
        "steps": [{"id": "#inner/gauss", "run": "#gauss.cwl", "in": [], "out": []}],
    }
    (error,) = errors_of(document, hints)
    assert error.startswith("steps.MCSimulation.run: an inline process running")


def test_inline_run_of_graph_entries_nested_deeper():
    """Found however deep the inline workflow running a $graph entry is."""
    document, hints = simulation()
    inner = {
        "class": "Workflow",
        "inputs": [],
        "outputs": [],
        "steps": [{"id": "#inner/gauss", "run": "#gauss.cwl", "in": [], "out": []}],
    }
    step_of(document)["run"] = {
        "class": "Workflow",
        "inputs": [],
        "outputs": [],
        "steps": [{"id": "#outer/inner", "run": inner, "in": [], "out": []}],
    }
    (error,) = errors_of(document, hints)
    assert error.startswith("steps.MCSimulation.run: an inline process running")


def test_unknown_source():
    document, hints = simulation()
    step_of(document)["in"][0]["source"] = "#main/nothing"
    assert errors_of(document, hints) == [
        "steps.MCSimulation.in.seed: source nothing is not a workflow input"
    ]


def test_several_fed_inputs():
    document, hints = simulation()
    inputs = main_of(document)["inputs"]
    extra = copy.deepcopy(inputs[0])
    extra["id"] = "#main/more-events"
    inputs.append(extra)
    hints["#main/more-events"] = copy.deepcopy(hints["#main/events"])
    step_of(document)["in"].append(
        {"id": "#main/MCSimulation/extra", "source": "#main/more-events"}
    )
    (error,) = errors_of(document, hints)
    assert "are all fed" in error


def test_invalid_feeder():
    document, hints = simulation()
    hints["#main/events"]["Feeder"] = {"args": {}}
    assert errors_of(document, hints) == [
        "inputs.events.dirac:Feeder.name: Field required"
    ]


def test_repeated_input_id():
    document, hints = load("data-processing")
    main_of(document)["inputs"].append({"id": "#main/raw-data", "type": "string"})
    assert errors_of(document, hints) == [
        "inputs: id main/raw-data appears more than once"
    ]


def test_non_string_id():
    document, hints = load("parameters-only")
    document["inputs"] = [{"id": 7, "type": "string"}]
    (error,) = errors_of(document, hints)
    assert "the `id` field is not valid" in error


def test_repeated_step_input_id():
    document, hints = load("data-processing")
    step_inputs = step_of(document)["in"]
    step_inputs.append(copy.deepcopy(step_inputs[0]))
    assert errors_of(document, hints) == [
        "steps.sprucing.in: id main/sprucing/input-data appears more than once"
    ]


def test_errors_are_collected():
    document, hints = simulation()
    del hints["#main"]["Workgraph"]["type"]
    del hints["#main/MCSimulation"]
    assert len(errors_of(document, hints)) == 2


# --------------------------------------------------------------------------
# Submission and start
# --------------------------------------------------------------------------


async def count(db: TransformationDB, table) -> int:
    return (await db.conn.execute(select(func.count()).select_from(table))).scalar_one()


async def submit(db: TransformationDB, name: str):
    return await submit_workgraph(
        *load(name), transformation_db=db, vo="lhcb", sub="lhcb:someone"
    )


async def test_submit_workgraph(transformation_db):
    async with transformation_db as db:
        result = await submit(db, "data-processing")

    async with transformation_db as db:
        workgraph = await db.get_workgraph(result.workgraph_id)
        assert workgraph["status"] == WorkgraphStatus.NEW
        assert (workgraph["vo"], workgraph["sub"]) == ("lhcb", "lhcb:someone")
        transformation = await db.get_transformation(result.transformation_id)
        assert transformation["status"] == TransformationStatus.NEW
        assert transformation["feeder"] == "LHCbBookkeeping"
        process_id, requirements = await db.get_compute_facet(result.transformation_id)
        assert requirements == {"priority": 2, "output_se": "CERN-BUFFER"}
        assert await count(db, Processes) == 1
        assert await count(db, RequirementsTemplates) == 1


async def test_resubmission_reuses_the_process(transformation_db):
    async with transformation_db as db:
        first = await submit(db, "simulation")
        second = await submit(db, "simulation")
    assert first.workgraph_id != second.workgraph_id
    async with transformation_db as db:
        assert await count(db, Workgraphs) == 2
        assert await count(db, Transformations) == 2
        assert await count(db, Processes) == 1


async def test_invalid_submission_stores_nothing(transformation_db):
    document, hints = simulation()
    del hints["#main/MCSimulation"]
    async with transformation_db as db:
        with pytest.raises(InvalidWorkgraphError):
            await submit_workgraph(
                document, hints, transformation_db=db, vo="lhcb", sub="s"
            )
        assert await count(db, Workgraphs) == 0
        assert await count(db, Processes) == 0


async def test_start_workgraph(transformation_db):
    async with transformation_db as db:
        result = await submit(db, "simulation")
        # Not feedable until started
        assert await db.list_feedable_transformation_ids() == []

    async with transformation_db as db:
        await start_workgraph(
            result.workgraph_id, transformation_db=db, author="someone"
        )

    async with transformation_db as db:
        workgraph = await db.get_workgraph(result.workgraph_id)
        assert workgraph["status"] == WorkgraphStatus.ACTIVE
        transformation = await db.get_transformation(result.transformation_id)
        assert transformation["status"] == TransformationStatus.ACTIVE
        assert [str(t) for t in await db.list_feedable_transformation_ids()] == [
            str(result.transformation_id)
        ]
        # Each move is in the audit trail
        assert [
            (row.OldStatus, row.NewStatus, row.Author)
            for row in (await db.conn.execute(select(WorkgraphLog))).all()
        ] == [(WorkgraphStatus.NEW, WorkgraphStatus.ACTIVE, "someone")]
        assert [
            (row.OldStatus, row.NewStatus, row.Author)
            for row in (await db.conn.execute(select(TransformationLog))).all()
        ] == [(TransformationStatus.NEW, TransformationStatus.ACTIVE, "someone")]


async def test_start_twice(transformation_db):
    async with transformation_db as db:
        result = await submit(db, "simulation")
        await start_workgraph(
            result.workgraph_id, transformation_db=db, author="someone"
        )
        with pytest.raises(InvalidWorkgraphTransitionError) as exc_info:
            await start_workgraph(
                result.workgraph_id, transformation_db=db, author="someone"
            )
    assert (exc_info.value.from_status, exc_info.value.to_status) == (
        "Active",
        "Active",
    )


async def test_start_unknown_workgraph(transformation_db):
    from uuid_utils import uuid7

    async with transformation_db as db:
        with pytest.raises(WorkgraphNotFoundError):
            await start_workgraph(uuid7(), transformation_db=db, author="someone")


async def test_start_without_new_transformations(transformation_db):
    """A New workgraph whose members are not New does not start at all."""
    async with transformation_db as db:
        result = await submit(db, "simulation")
        # Break the invariant that a New workgraph has only New members
        await db.conn.execute(
            update(Transformations)
            .where(Transformations.transformation_id == result.transformation_id)
            .values(status=TransformationStatus.PAUSED)
        )

    with pytest.raises(InvalidWorkgraphTransitionError) as exc_info:
        async with transformation_db as db:
            await start_workgraph(
                result.workgraph_id, transformation_db=db, author="someone"
            )
    assert "none of its transformations is New" in str(exc_info.value)

    # The workgraph's own move was rolled back with its log row
    async with transformation_db as db:
        workgraph = await db.get_workgraph(result.workgraph_id)
        assert workgraph["status"] == WorkgraphStatus.NEW
        assert await count(db, WorkgraphLog) == 0
