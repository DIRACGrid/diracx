from __future__ import annotations

import json
from pathlib import Path

import pytest

from diracx.core.cwl import (
    DIRAC_NAMESPACE,
    PolicyViolationError,
    check_policy,
    dirac_items,
)
from diracx.core.cwl.identity import MAX_INLINE_DEPTH
from diracx.core.cwl.policy import MAX_DOCUMENT_BYTES, MAX_PROCESS_BYTES

FIXTURE = Path(__file__).parent / "fixtures" / "mc-simulation.packed.json"


def tool(**extra) -> dict:
    return {
        "cwlVersion": "v1.2",
        "class": "CommandLineTool",
        "id": "#main",
        "baseCommand": ["echo"],
        "inputs": [],
        "outputs": [],
        **extra,
    }


def workflow(run: dict, **step) -> dict:
    return {
        "cwlVersion": "v1.2",
        "class": "Workflow",
        "id": "#main",
        "inputs": [],
        "outputs": [],
        "steps": [{"id": "#main/s0", "run": run, "in": [], "out": [], **step}],
    }


def nested(depth: int) -> dict:
    """A workflow whose inline bodies nest ``depth`` deep."""
    document = tool(id="#t")
    for i in reversed(range(depth)):
        document = workflow(document, id=f"#main/s{i}")
        document["id"] = f"#w{i}"
    return {**document, "id": "#main"}


def test_the_mc_simulation_workgraph_is_accepted():
    check_policy(json.loads(FIXTURE.read_text()))


def test_supported_requirements_and_hints_are_accepted_in_either_form():
    check_policy(
        tool(
            requirements=[{"class": "InlineJavascriptRequirement"}],
            hints={"DockerRequirement": {"dockerPull": "alpine"}},
        )
    )


def test_unsupported_requirements_are_refused_wherever_they_are():
    document = workflow(
        tool(requirements=[{"class": "InplaceUpdateRequirement"}]),
        requirements=[{"class": "SoftwareRequirement", "packages": []}],
    )
    with pytest.raises(PolicyViolationError) as e:
        check_policy(document)
    assert "inline process of step #main/s0 requires InplaceUpdateRequirement" in str(
        e.value
    )
    assert "#main requires SoftwareRequirement" in str(e.value)


def test_unknown_hints_are_refused():
    check_policy(
        tool(
            hints=[
                {"class": "SoftwareRequirement", "packages": []},
                {"class": "InplaceUpdateRequirement", "inplaceUpdate": True},
            ]
        )
    )
    with pytest.raises(PolicyViolationError, match="http://example.org/cwl#Thing"):
        check_policy(tool(hints=[{"class": "http://example.org/cwl#Thing"}]))


def test_dirac_hints_are_refused():
    """They are submitted beside the document, where cwltool cannot rewrite them."""
    hint = {"class": DIRAC_NAMESPACE + "Transformation", "group_size": 4}
    with pytest.raises(
        PolicyViolationError,
        match="#main: dirac:Transformation must be submitted in hints, not in",
    ):
        check_policy(tool(hints=[hint]))


def test_dirac_hints_in_map_form_are_refused():
    with pytest.raises(PolicyViolationError, match="#main: dirac:Workgraph must"):
        check_policy(tool(hints={DIRAC_NAMESPACE + "Workgraph": {"type": "T"}}))


def test_dirac_fields_are_refused():
    seed = {"id": "#main/seed", "type": "string", DIRAC_NAMESPACE + "Feeder": {}}
    with pytest.raises(PolicyViolationError, match="#main/seed: dirac:Feeder must"):
        check_policy(tool(inputs=[seed]))


def test_dirac_requirements_are_refused():
    cls = DIRAC_NAMESPACE + "Transformation"
    with pytest.raises(PolicyViolationError, match="requires https://diracgrid.org"):
        check_policy(tool(requirements=[{"class": cls}]))


@pytest.mark.parametrize(
    "requirements",
    [
        [{"class": DIRAC_NAMESPACE + "Transformation"}],
        {DIRAC_NAMESPACE + "Transformation": {}},
    ],
    ids=["list", "map"],
)
def test_a_dirac_requirement_is_refused_as_unsupported_only(requirements):
    """It is not a hint to move beside the document, in either form."""
    with pytest.raises(PolicyViolationError) as exc_info:
        check_policy(tool(requirements=requirements))
    assert "submitted in hints" not in str(exc_info.value)
    assert "requires https://diracgrid.org/cwl#Transformation" in str(exc_info.value)


def test_a_dirac_hint_is_reported_once():
    hint = {"class": DIRAC_NAMESPACE + "Transformation"}
    with pytest.raises(PolicyViolationError) as exc_info:
        check_policy(tool(hints=[hint]))
    assert str(exc_info.value).count("Transformation") == 1


def test_a_dirac_hint_in_map_form_is_reported_once():
    """Its name is a key of the hints map, not a field of that map."""
    hints = {DIRAC_NAMESPACE + "Workgraph": {"type": "T"}}
    assert dirac_items(tool(hints=hints)) == ["#main: dirac:Workgraph"]


def test_a_dirac_hint_on_an_inline_run_is_reported_by_its_hints_key():
    """Not by the step's id, where it would be another object's hint."""
    run = tool(hints=[{"class": DIRAC_NAMESPACE + "Transformation"}])
    del run["id"]
    assert dirac_items(workflow(run)) == ["#main/s0/run: dirac:Transformation"]


def test_oversized_processes_are_refused():
    with pytest.raises(PolicyViolationError, match="#main is .* bytes.*sandbox"):
        check_policy(tool(arguments=["x" * MAX_PROCESS_BYTES]))


def test_oversized_documents_are_refused():
    # Each entry is within its own limit, but not all of them together
    entries = [
        tool(id=f"#t{i}.cwl", arguments=["x" * (MAX_PROCESS_BYTES // 2)])
        for i in range(2 * MAX_DOCUMENT_BYTES // MAX_PROCESS_BYTES + 1)
    ]
    for entry in entries:
        del entry["cwlVersion"]
    document = {"cwlVersion": "v1.2", "$graph": entries}
    with pytest.raises(PolicyViolationError) as e:
        check_policy(document)
    assert str(e.value).startswith("the document is")
    assert "#t0.cwl is" not in str(e.value)


@pytest.mark.parametrize(
    "value",
    [
        ["DockerRequirement"],
        [None],
        5,
        {"DockerRequirement": "alpine"},
        {"ResourceRequirement": None},
    ],
)
@pytest.mark.parametrize("where", ["requirements", "hints"])
def test_requirements_and_hints_that_are_not_objects_are_refused(value, where):
    with pytest.raises(
        PolicyViolationError, match=f"#main has {where} that are not a list or map"
    ):
        check_policy(tool(**{where: value}))


@pytest.mark.parametrize("steps", ["abc", ["a"], [None], 5, {"s0": "#tool.cwl"}])
def test_steps_that_are_not_objects_are_refused(steps):
    document = {**workflow(tool()), "steps": steps}
    with pytest.raises(
        PolicyViolationError, match="#main has steps that are not a list or map"
    ):
        check_policy(document)


def test_steps_that_are_not_objects_are_refused_in_an_inline_body():
    document = workflow({**workflow(tool()), "id": "#inner", "steps": ["a"]})
    with pytest.raises(
        PolicyViolationError,
        match="inline process of step #main/s0 has steps that are not a list or map",
    ):
        check_policy(document)


def test_inline_processes_nested_too_deep_are_refused():
    check_policy(nested(MAX_INLINE_DEPTH))
    with pytest.raises(
        PolicyViolationError,
        match=f"step #main/s{MAX_INLINE_DEPTH - 1} runs an inline process nested "
        f"more than {MAX_INLINE_DEPTH} deep",
    ):
        check_policy(nested(MAX_INLINE_DEPTH + 1))


def test_documents_nested_too_deep_to_read_are_refused():
    # Small enough to be submitted: the size limit does not bound the depth
    assert 2000 * len(json.dumps(nested(1))) < MAX_DOCUMENT_BYTES
    with pytest.raises(PolicyViolationError, match="nested too deeply"):
        check_policy(nested(2000))


def test_abstract_operations_are_refused_wherever_they_are():
    operation = {
        "cwlVersion": "v1.2",
        "class": "Operation",
        "id": "#main",
        "inputs": [{"id": "#main/x", "type": "File"}],
        "outputs": [{"id": "#main/y", "type": "File"}],
    }
    for document in (operation, workflow({**operation, "id": "#op"})):
        with pytest.raises(PolicyViolationError, match="is an Operation") as e:
            check_policy(document)
        assert "CommandLineTool, ExpressionTool or Workflow" in str(e.value)


def test_docker_images_are_accepted_when_pulled_or_named():
    for image in (
        "harbor.cta-observatory.org/ctapipe:0.24",
        "alpine@sha256:" + "a" * 64,
        # An unpacked image on CVMFS
        "/cvmfs/unpacked.cern.ch/registry.hub.docker.com/library/alpine:3",
    ):
        check_policy(
            tool(requirements=[{"class": "DockerRequirement", "dockerPull": image}])
        )
    check_policy(
        tool(requirements=[{"class": "DockerRequirement", "dockerImageId": "ctapipe"}])
    )


@pytest.mark.parametrize("field", ["dockerFile", "dockerImport", "dockerLoad"])
@pytest.mark.parametrize("where", ["requirements", "hints"])
def test_docker_images_built_or_fetched_on_the_worker_are_refused(field, where):
    docker = [{"class": "DockerRequirement", "dockerImageId": "x", field: "x"}]
    with pytest.raises(PolicyViolationError, match=f"DockerRequirement {field}") as e:
        check_policy(tool(**{where: docker}))
    assert "dockerPull" in str(e.value)


@pytest.mark.parametrize("where", ["requirements", "hints"])
def test_every_docker_requirement_given_is_checked(where):
    built = {"class": "DockerRequirement", "dockerImageId": "x", "dockerFile": "x"}
    pulled = {"class": "DockerRequirement", "dockerPull": "alpine"}
    for docker in ([built, pulled], [pulled, built]):
        with pytest.raises(PolicyViolationError, match="DockerRequirement dockerFile"):
            check_policy(tool(**{where: docker}))
