"""Packing CWL files for submission.

``fixtures/mc-simulation`` holds the files of the MCSimulation workgraph of
#1080; diracx-core's ``mc-simulation.packed.json`` and ``.hints.json`` are
what ``pack`` makes of them.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from schema_salad.exceptions import ValidationException
from schema_salad.fetcher import DefaultFetcher

from diracx.cli.cwl import pack
from diracx.core.cwl import DIRAC_NAMESPACE, NotSelfContainedError, entry_identity

FIXTURES = Path(__file__).parent / "fixtures"
WORKGRAPH = FIXTURES / "mc-simulation" / "mc-simulation.cwl"
CORE_FIXTURES = Path(__file__).parents[2] / "diracx-core" / "tests" / "fixtures"
PACKED = CORE_FIXTURES / "mc-simulation.packed.json"
HINTS = CORE_FIXTURES / "mc-simulation.hints.json"
TRANSFORMATIONS = ("#gauss.cwl", "#boole-moore.cwl", "#merge.cwl")


def dirac_items(document: dict) -> list[str]:
    """dirac: hints and fields left in a document; $namespaces may still name it."""
    text = json.dumps({k: v for k, v in document.items() if k != "$namespaces"})
    return [part for part in text.split('"') if part.startswith(DIRAC_NAMESPACE)]


def write(directory: Path, name: str, text: str) -> Path:
    path = directory / name
    path.write_text(text)
    return path


def test_the_fixture_is_what_the_cli_submits():
    assert pack(WORKGRAPH) == (
        json.loads(PACKED.read_text()),
        json.loads(HINTS.read_text()),
    )


WORKGRAPHS = Path(__file__).parents[2] / "diracx-logic" / "tests" / "transformations"


@pytest.mark.parametrize("name", ["simulation", "data-processing", "parameters-only"])
def test_workgraph_fixtures_are_what_the_cli_submits(name):
    """diracx-logic compiles these; they come from fixtures/workgraphs."""
    fixtures = WORKGRAPHS / "workgraphs"
    assert pack(FIXTURES / "workgraphs" / name / f"{name}.cwl") == (
        json.loads((fixtures / f"{name}.packed.json").read_text()),
        json.loads((fixtures / f"{name}.hints.json").read_text()),
    )


def test_transformations_get_the_identities_cwltool_pack_gives_them():
    document, _ = pack(WORKGRAPH)
    packed = json.loads(PACKED.read_text())
    for entry_id in TRANSFORMATIONS:
        assert entry_identity(document, entry_id) == entry_identity(packed, entry_id)


def test_the_same_files_elsewhere_pack_the_same(tmp_path):
    shutil.copytree(WORKGRAPH.parent, tmp_path / "elsewhere")
    assert pack(tmp_path / "elsewhere" / WORKGRAPH.name) == pack(WORKGRAPH)


def test_dirac_hints_are_submitted_beside_the_document():
    document, hints = pack(WORKGRAPH)
    assert not dirac_items(document)
    assert set(hints) == {
        "#main",
        "#main/events",
        "#main/MCSimulation",
        "#main/MCReconstruction",
        "#main/MCMerge",
    }
    assert hints["#main"]["Workgraph"]["type"] == "MCSimulation"
    assert hints["#main/events"]["Feeder"]["name"] == "Seeds"
    assert hints["#main/MCMerge"]["Transformation"]["packer"] == {
        "name": "ByGroupSizeRun",
        "args": {"group_size": 4, "keep_storage_together": True},
    }


TOOL = """
cwlVersion: v1.2
class: CommandLineTool
$namespaces: {dirac: https://diracgrid.org/cwl#}
baseCommand: echo
inputs:
  - id: seed
    type: string
    dirac:Mark: {at: tool-input}
outputs:
  - id: out
    type: File
    outputBinding: {glob: '*.txt'}
    dirac:Mark: {at: tool-output}
hints:
  - {class: dirac:Mark, at: tool}
"""


def test_hints_arrive_as_written(tmp_path):
    """Keys cwltool would rewrite as CWL references: it never sees them."""
    body = {
        "type": "MCSimulation",
        "source": "events",
        "name": "MyName",
        "id": "myid",
        "location": "data/x.txt",
        "packer": {"name": "FixedSize", "args": {"type": "string[]"}},
    }
    write(tmp_path, "tool.cwl", TOOL)
    write(
        tmp_path,
        "wg.cwl",
        f"""
cwlVersion: v1.2
class: Workflow
$namespaces: {{dirac: https://diracgrid.org/cwl#}}
inputs: [{{id: events, type: string}}]
steps:
  - id: MCSimulation
    hints: [{json.dumps({"class": "dirac:Transformation", **body})}]
    run: tool.cwl
    in: [{{id: seed, source: events}}]
    out: [out]
outputs: []
""",
    )
    _, hints = pack(tmp_path / "wg.cwl")
    assert hints["#main/MCSimulation"]["Transformation"] == body


def test_every_owner_gets_its_packed_id(tmp_path):
    write(tmp_path, "tool.cwl", TOOL)
    write(
        tmp_path,
        "wg.cwl",
        """
cwlVersion: v1.2
class: Workflow
$namespaces: {dirac: https://diracgrid.org/cwl#}
hints: [{class: dirac:Mark, at: workflow}]
inputs:
  - {id: events, type: string, "dirac:Mark": {at: workflow-input}}
steps:
  - id: sim
    hints: [{class: dirac:Mark, at: step}]
    run: tool.cwl
    in: [{id: seed, source: events, "dirac:Mark": {at: step-input}}]
    out: [out]
  - id: inline
    run:
      class: CommandLineTool
      hints: [{class: dirac:Mark, at: inline-process}]
      baseCommand: echo
      inputs: [{id: x, type: string, "dirac:Mark": {at: inline-input}}]
      outputs: []
    in: {x: events}
    out: []
outputs:
  - {id: result, type: File, outputSource: sim/out, "dirac:Mark": {at: workflow-output}}
""",
    )
    document, hints = pack(tmp_path / "wg.cwl")
    assert {owner: h["Mark"]["at"] for owner, h in hints.items()} == {
        "#main": "workflow",
        "#main/events": "workflow-input",
        "#main/result": "workflow-output",
        "#main/sim": "step",
        "#main/sim/seed": "step-input",
        "#tool.cwl": "tool",
        "#tool.cwl/seed": "tool-input",
        "#tool.cwl/out": "tool-output",
        "#main/inline/run": "inline-process",
        "#main/inline/run/x": "inline-input",
    }
    assert not dirac_items(document)


def test_any_prefix_or_the_full_iri_is_recognised(tmp_path):
    write(
        tmp_path,
        "tool.cwl",
        """
cwlVersion: v1.2
class: CommandLineTool
$namespaces: {dx: https://diracgrid.org/cwl#}
hints:
  - {class: dx:Workgraph, type: Test}
  - {class: "https://diracgrid.org/cwl#Transformation", packer: {name: P}}
baseCommand: [echo]
inputs: []
outputs: []
""",
    )
    document, hints = pack(tmp_path / "tool.cwl")
    assert hints == {
        "#main": {
            "Workgraph": {"type": "Test"},
            "Transformation": {"packer": {"name": "P"}},
        }
    }
    assert not dirac_items(document)


def test_map_form_hints_and_fields_are_taken_out(tmp_path):
    write(
        tmp_path,
        "wg.cwl",
        """
cwlVersion: v1.2
class: Workflow
$namespaces: {dirac: https://diracgrid.org/cwl#}
hints:
  dirac:Workgraph: {type: Test}
inputs:
  events: {type: string, "dirac:Feeder": {name: Seeds}}
steps:
  echo:
    hints: {dirac:Transformation: {packer: {name: P}}}
    run: {class: CommandLineTool, baseCommand: echo, inputs: {m: string}, outputs: []}
    in: {m: events}
    out: []
outputs: []
""",
    )
    document, hints = pack(tmp_path / "wg.cwl")
    assert hints == {
        "#main": {"Workgraph": {"type": "Test"}},
        "#main/events": {"Feeder": {"name": "Seeds"}},
        "#main/echo": {"Transformation": {"packer": {"name": "P"}}},
    }
    assert not dirac_items(document)


def test_a_hint_given_twice_is_refused(tmp_path):
    write(
        tmp_path,
        "tool.cwl",
        """
cwlVersion: v1.2
class: CommandLineTool
$namespaces: {dirac: https://diracgrid.org/cwl#}
hints:
  - {class: dirac:Workgraph, type: A}
  - {class: dirac:Workgraph, type: B}
baseCommand: [echo]
inputs: []
outputs: []
""",
    )
    with pytest.raises(ValueError, match="#main has dirac:Workgraph more than once"):
        pack(tmp_path / "tool.cwl")


def test_a_dirac_field_on_an_object_without_an_id_is_refused(tmp_path):
    """Hints are keyed by their owner's id: one without cannot be placed."""
    write(
        tmp_path,
        "tool.cwl",
        """
cwlVersion: v1.2
class: CommandLineTool
$namespaces: {dirac: https://diracgrid.org/cwl#}
hints:
  SoftwareRequirement:
    packages:
      - {package: gauss, "dirac:Mark": {a: 1}}
baseCommand: [echo]
inputs: []
outputs: []
""",
    )
    with pytest.raises(ValueError, match="dirac:Mark is on an object without an id"):
        pack(tmp_path / "tool.cwl")


HINTED_TOOL = """cwlVersion: v1.2
class: CommandLineTool
$namespaces: {dirac: https://diracgrid.org/cwl#}
hints:
  - class: dirac:Job
    priority: 3
    sites:
      - LCG.CERN.cern
baseCommand: [sh, run.sh]
"""


def test_included_scripts_are_left_alone(tmp_path):
    """$include reads a script through the same fetcher; it is not CWL."""
    script = 'echo "a: b: c"\n\tindented\n'
    write(tmp_path, "run.sh", script)
    write(
        tmp_path,
        "tool.cwl",
        HINTED_TOOL
        + """requirements:
  InitialWorkDirRequirement:
    listing: [{entryname: run.sh, entry: {$include: run.sh}}]
inputs: []
outputs: []
""",
    )
    document, hints = pack(tmp_path / "tool.cwl")
    listing = document["requirements"][0]["listing"]
    assert listing == [{"entryname": "run.sh", "entry": script}]
    assert hints == {"#main": {"Job": {"priority": 3, "sites": ["LCG.CERN.cern"]}}}


def test_errors_point_to_the_line_in_the_file(tmp_path):
    """Cwltool reports errors where they are in the file as written."""
    text = HINTED_TOOL + "inputs:\n  seed: {type: notatype}\noutputs: []\n"
    line = text.splitlines().index("  seed: {type: notatype}") + 1
    write(tmp_path, "tool.cwl", text)
    with pytest.raises(ValidationException, match=f"tool.cwl:{line}:"):
        pack(tmp_path / "tool.cwl")


def test_yaml_errors_name_the_file(tmp_path):
    write(tmp_path, "tool.cwl", HINTED_TOOL + "inputs: [a\n  - b: [\n")
    with pytest.raises(ValidationException, match="tool.cwl"):
        pack(tmp_path / "tool.cwl")


def test_scalars_are_read_as_without_hints(tmp_path):
    """Taking the hints out does not change how the rest of the file is read."""
    body = "inputs:\n  n: {type: float, default: .inf}\n  s: {type: string, default: yes}\noutputs: []\n"
    write(tmp_path, "hinted.cwl", HINTED_TOOL + body)
    hinted, _ = pack(tmp_path / "hinted.cwl")
    inputs = {i["id"]: i["default"] for i in hinted["inputs"]}
    assert inputs == {"#main/n": float("inf"), "#main/s": "yes"}


def test_other_hints_stay(tmp_path):
    write(
        tmp_path,
        "tool.cwl",
        """
cwlVersion: v1.2
class: CommandLineTool
$namespaces: {dirac: https://diracgrid.org/cwl#}
hints:
  ResourceRequirement: {coresMin: 2}
  dirac:Transformation: {packer: {name: PerInput}}
baseCommand: [echo]
inputs: []
outputs: []
""",
    )
    document, _ = pack(tmp_path / "tool.cwl")
    assert document["hints"] == [{"class": "ResourceRequirement", "coresMin": 2}]


def test_captured_streams_get_fixed_names(tmp_path):
    text = """
cwlVersion: v1.2
class: CommandLineTool
baseCommand: [echo, hi]
inputs: []
outputs:
  out: stdout
  err: stderr
"""
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    a, _ = pack(write(tmp_path / "a", "echo.cwl", text))
    b, _ = pack(write(tmp_path / "b", "echo.cwl", text))
    assert a == b
    assert (a["stdout"], a["stderr"]) == ("cwl.stdout", "cwl.stderr")
    globs = {o["id"]: o["outputBinding"]["glob"] for o in a["outputs"]}
    assert globs == {"#main/out": "cwl.stdout", "#main/err": "cwl.stderr"}


def test_yaml_is_read_as_cwl_runners_read_it(tmp_path):
    write(
        tmp_path,
        "tool.cwl",
        """
cwlVersion: v1.2
class: CommandLineTool
baseCommand: [echo]
inputs:
  answer: {type: string, default: yes}
outputs: []
""",
    )
    document, _ = pack(tmp_path / "tool.cwl")
    assert document["inputs"][0]["default"] == "yes"


def test_files_given_by_path_are_refused(tmp_path):
    write(tmp_path, "seeds.txt", "1\n")
    write(
        tmp_path,
        "tool.cwl",
        """
cwlVersion: v1.2
class: CommandLineTool
baseCommand: [cat]
inputs:
  seeds: {type: File, default: {class: File, path: seeds.txt}}
outputs: []
""",
    )
    with pytest.raises(NotSelfContainedError, match="names a path or location"):
        pack(tmp_path / "tool.cwl")


@pytest.mark.parametrize(
    "text",
    [
        """
cwlVersion: v1.2
class: Workflow
inputs: []
outputs: []
steps:
  s0: {run: "http://127.0.0.1:9/tool.cwl", in: [], out: []}
""",
        """
cwlVersion: v1.2
class: CommandLineTool
$schemas: ["http://127.0.0.1:9/schema.rdf"]
baseCommand: [echo]
inputs: []
outputs: []
""",
    ],
    ids=["run", "$schemas"],
)
def test_nothing_but_local_files_is_read(tmp_path, monkeypatch, text):
    fetched = []
    original = DefaultFetcher.fetch_text

    def spy(self, url, content_types=None):
        fetched.append(url)
        return original(self, url, content_types)

    monkeypatch.setattr(DefaultFetcher, "fetch_text", spy)
    with pytest.raises((ValidationException, NotSelfContainedError)):
        pack(write(tmp_path, "process.cwl", text))
    assert all(url.startswith("file://") for url in fetched)
