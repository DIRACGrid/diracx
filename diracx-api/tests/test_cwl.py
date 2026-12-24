"""Packing CWL files for submission.

``fixtures/mc-simulation`` holds the files of the MCSimulation workgraph of
#1080, and ``fixtures/workgraphs`` the sources of diracx-logic's workgraph
fixtures.
"""

from __future__ import annotations

import json
import re
import shutil
import urllib.request
from pathlib import Path

import pytest
import requests

from diracx.api.cwl import pack
from diracx.core.cwl import NotSelfContainedError

FIXTURES = Path(__file__).parent / "fixtures"
WORKGRAPH = FIXTURES / "mc-simulation" / "mc-simulation.cwl"
DIRAC = "https://diracgrid.org/cwl#"
LOGIC_FIXTURES = (
    Path(__file__).parents[2]
    / "diracx-logic"
    / "tests"
    / "transformations"
    / "workgraphs"
)

TOOL = """\
cwlVersion: v1.2
class: CommandLineTool
baseCommand: [lb-run, Gauss]
inputs:
  - id: seed
    type: string
    inputBinding: {position: 1}
outputs:
  - id: sim-files
    type: File
    outputBinding: {glob: '*.sim'}
"""


def workflow(run: str = "gauss.cwl", hints: str = "", step_hints: str = "") -> str:
    """A one-step workflow running ``run``, with extra hints as YAML lines."""
    return f"""\
cwlVersion: v1.2
class: Workflow
$namespaces: {{dirac: "{DIRAC}"}}
hints:
  - class: dirac:Workgraph
    schema_version: '1.0'
    type: MCSimulation
{hints}
inputs:
  - id: events
    type: string
steps:
  - id: MCSimulation
    run: {run}
    hints:
      - class: dirac:Transformation
        packer: {{name: FixedSize, args: {{group_size: 3}}}}
{step_hints}
    in:
      - {{id: seed, source: events}}
    out: [sim-files]
outputs:
  - id: datasets
    type: File
    outputSource: MCSimulation/sim-files
"""


def write(directory: Path, name: str, text: str) -> Path:
    path = directory / name
    path.write_text(text)
    return path


def hint(process: dict, cls: str) -> dict:
    """A hint by class, in either of the forms CWL writes hints in."""
    hints = process["hints"]
    if isinstance(hints, dict):
        return {"class": cls, **hints[cls]}
    [found] = [h for h in hints if h["class"] == cls]
    return found


def test_hints_arrive_as_written(tmp_path):
    """Fields cwltool would resolve as CWL references are left as written."""
    write(tmp_path, "gauss.cwl", TOOL)
    path = write(
        tmp_path,
        "wf.cwl",
        workflow(
            step_hints="""\
      - class: dirac:Scheduling
        type: simulate
        name: seed
        source: events
        location: data/x
        options: {type: "string[]"}
"""
        ),
    )
    document = pack(path)
    [step] = document["steps"]
    assert hint(step, f"{DIRAC}Scheduling") == {
        "class": f"{DIRAC}Scheduling",
        "type": "simulate",
        "name": "seed",
        "source": "events",
        "location": "data/x",
        "options": {"type": "string[]"},
    }
    # The step input of the same name as the hint's is kept
    assert step["in"] == [{"id": "seed", "source": "events"}]


def test_the_mc_simulation_workgraph_is_self_contained():
    document = pack(WORKGRAPH)
    assert hint(document, f"{DIRAC}Workgraph")["type"] == "MCSimulation"
    assert document["inputs"][0][f"{DIRAC}Feeder"]["name"] == "Seeds"
    packers = [
        hint(step, f"{DIRAC}Transformation")["packer"] for step in document["steps"]
    ]
    assert [p["name"] for p in packers] == [
        "PerInput",
        "ByGroupSizeRun",
        "ByGroupSizeRun",
    ]
    # Each tool is inline in the step that runs it
    assert all(isinstance(step["run"], dict) for step in document["steps"])


def test_the_same_files_elsewhere_pack_the_same(tmp_path):
    shutil.copytree(WORKGRAPH.parent, tmp_path / "copy")
    assert pack(tmp_path / "copy" / WORKGRAPH.name) == pack(WORKGRAPH)


def test_renaming_a_file_does_not_change_the_document(tmp_path):
    write(tmp_path, "gauss.cwl", TOOL)
    write(tmp_path, "sim.cwl", TOOL)
    before = pack(write(tmp_path, "wf.cwl", workflow("gauss.cwl")))
    after = pack(write(tmp_path, "wf2.cwl", workflow("sim.cwl")))
    assert before == after


def test_a_tool_run_twice_keeps_each_steps_hints(tmp_path):
    write(tmp_path, "gauss.cwl", TOOL)
    text = workflow().replace(
        "outputs:\n  - id: datasets",
        """\
  - id: Again
    run: gauss.cwl
    hints:
      - class: dirac:Transformation
        packer: {name: FixedSize, args: {group_size: 4}}
    in:
      - {id: seed, source: events}
    out: [sim-files]
outputs:
  - id: datasets""",
    )
    document = pack(write(tmp_path, "wf.cwl", text))
    sizes = [
        hint(step, f"{DIRAC}Transformation")["packer"]["args"]["group_size"]
        for step in document["steps"]
    ]
    assert sizes == [3, 4]


def test_prefixed_names_are_written_in_full(tmp_path):
    """Keys and classes are expanded; other strings are left as written."""
    write(tmp_path, "gauss.cwl", TOOL)
    document = pack(write(tmp_path, "wf.cwl", workflow()))
    assert document["$namespaces"] == {"dirac": DIRAC}
    assert document["hints"][0]["class"] == f"{DIRAC}Workgraph"
    text = json.dumps({k: v for k, v in document.items() if k != "$namespaces"})
    assert '"dirac:' not in text


def test_a_string_that_only_looks_prefixed_is_refused(tmp_path):
    """Expanding it could change its meaning; the services refuse it as is."""
    write(tmp_path, "gauss.cwl", TOOL.replace("[lb-run, Gauss]", "[lb-run, 'dirac:x']"))
    with pytest.raises(NotSelfContainedError, match="'dirac:x'"):
        pack(write(tmp_path, "wf.cwl", workflow()))


def test_nothing_but_local_files_is_read(tmp_path, monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("pack tried to fetch a URL")

    monkeypatch.setattr(urllib.request, "urlopen", refuse)
    monkeypatch.setattr(requests.Session, "request", refuse)
    path = write(tmp_path, "wf.cwl", workflow("https://example.org/gauss.cwl"))
    with pytest.raises(ValueError, match="only local files"):
        pack(path)


def test_an_imported_map_of_hints_arrives_as_written(tmp_path):
    write(tmp_path, "gauss.cwl", TOOL)
    write(
        tmp_path,
        "hints.yml",
        "dirac:Workgraph: {schema_version: '1.0', type: MCSimulation}\n",
    )
    text = workflow().replace(
        """hints:
  - class: dirac:Workgraph
    schema_version: '1.0'
    type: MCSimulation
""",
        "hints: {$import: hints.yml}\n",
        1,
    )
    document = pack(write(tmp_path, "wf.cwl", text))
    assert hint(document, f"{DIRAC}Workgraph") == {
        "class": f"{DIRAC}Workgraph",
        "schema_version": "1.0",
        "type": "MCSimulation",
    }


@pytest.mark.parametrize(
    "text",
    [
        "- a list\n",
        "a scalar\n",
        "",
        "cwlVersion: v1.2\nclass: Workflow\nsteps: 3\ninputs: []\noutputs: []\n",
    ],
)
def test_a_file_that_is_not_a_cwl_process_is_refused(tmp_path, text):
    path = write(tmp_path, "wf.cwl", text)
    with pytest.raises(ValueError, match=re.escape(str(path))):
        pack(path)


def test_a_run_file_that_is_not_a_cwl_process_is_refused(tmp_path):
    """The parser reads only the file it is given; pack reads each run too."""
    run = write(tmp_path, "gauss.cwl", TOOL.replace("inputs:\n", "inputs: 3\nx:\n"))
    with pytest.raises(ValueError, match=re.escape(str(run))):
        pack(write(tmp_path, "wf.cwl", workflow()))


def test_a_file_cwl_utils_cannot_pack_is_refused(tmp_path):
    # The parser accepts a prefixed type, which the packer cannot resolve
    path = write(
        tmp_path, "gauss.cwl", TOOL.replace("type: string", "type: cwl:string", 1)
    )
    with pytest.raises(ValueError, match=re.escape(str(path))):
        pack(path)


def test_a_missing_run_file_is_refused(tmp_path):
    with pytest.raises(ValueError, match="gauss.cwl"):
        pack(write(tmp_path, "wf.cwl", workflow()))


def test_an_imported_list_of_hints_is_refused(tmp_path):
    """cwl-utils nests an imported list in the list instead of splicing it."""
    write(tmp_path, "gauss.cwl", TOOL)
    write(tmp_path, "hints.yml", "- {class: ResourceRequirement, coresMin: 1}\n")
    path = write(tmp_path, "wf.cwl", workflow(hints="  - $import: hints.yml"))
    with pytest.raises(ValueError, match=r"\$import"):
        pack(path)


def test_files_given_by_path_are_refused(tmp_path):
    write(tmp_path, "gauss.cwl", TOOL)
    text = workflow().replace(
        "    type: string\n",
        "    type: File\n    default: {class: File, location: data.txt}\n",
        1,
    )
    with pytest.raises(NotSelfContainedError, match="location"):
        pack(write(tmp_path, "wf.cwl", text))


@pytest.mark.parametrize("value", [".nan", ".inf", "-.inf"])
def test_numbers_json_cannot_carry_are_refused(tmp_path, value):
    write(tmp_path, "gauss.cwl", TOOL)
    path = write(
        tmp_path,
        "wf.cwl",
        workflow(step_hints=f"      - {{class: dirac:Limits, ratio: {value}}}\n"),
    )
    with pytest.raises(ValueError, match="JSON"):
        pack(path)


def test_booleans_stay_booleans(tmp_path):
    write(tmp_path, "gauss.cwl", TOOL)
    path = write(
        tmp_path,
        "wf.cwl",
        workflow(step_hints="      - {class: dirac:Limits, strict: true, size: 0}\n"),
    )
    [step] = pack(path)["steps"]
    assert hint(step, f"{DIRAC}Limits") == {
        "class": f"{DIRAC}Limits",
        "strict": True,
        "size": 0,
    }


@pytest.mark.parametrize("name", ["simulation", "data-processing", "parameters-only"])
def test_workgraph_fixtures_are_what_pack_makes(name):
    """diracx-logic compiles these JSON fixtures: they must be what is submitted.

    Regenerate them with ``pack`` after changing the sources.
    """
    path = FIXTURES / "workgraphs" / name / f"{name}.cwl"
    expected = json.loads((LOGIC_FIXTURES / f"{name}.packed.json").read_text())
    assert pack(path) == expected


def test_identities_are_those_documented():
    """The table of ``cwl-process-identity.md``."""
    from diracx.core.cwl import decompose

    document = pack(WORKGRAPH)
    components = decompose(document).values()
    [main] = [c.process_id.hex()[:12] for c in components if c.entry_id]
    assert main == "df910f8334a4"
    inline = [c.process_id.hex()[:12] for c in components if not c.entry_id]
    assert sorted(inline) == sorted(
        ["096209f2ea59", "83507f0f9469", "43bd31cf3ed1", "e6446bb36915", "38b53edd6b67"]
    )
