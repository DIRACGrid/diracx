from __future__ import annotations

import copy
import json
import subprocess
import time
from pathlib import Path

import pytest
from schema_salad.fetcher import DefaultFetcher

from diracx.core.cwl import subgraph
from diracx.logic.transformations.validation import (
    URI,
    InvalidProcessError,
    _Unfetchable,
    validate_packed,
)

# The MCSimulation workgraph of #1080 as cwltool --pack writes it
FIXTURE = (
    Path(__file__).parents[3]
    / "diracx-core"
    / "tests"
    / "fixtures"
    / "mc-simulation.packed.json"
)


@pytest.fixture
def merge() -> dict:
    """The row MCMerge runs: #merge.cwl and the tool it runs."""
    return copy.deepcopy(subgraph(json.loads(FIXTURE.read_text()), "#merge.cwl"))


def entry(document: dict, entry_id: str) -> dict:
    return next(e for e in document["$graph"] if e["id"] == entry_id)


@pytest.mark.parametrize(
    "entry_id", ["#main", "#gauss.cwl", "#boole-moore.cwl", "#merge.cwl"]
)
def test_every_row_of_the_mc_simulation_workgraph_validates(entry_id):
    validate_packed(subgraph(json.loads(FIXTURE.read_text()), entry_id))


def test_the_submitted_document_validates_whole():
    validate_packed(json.loads(FIXTURE.read_text()))


def test_validation_leaves_the_document_as_it_was(merge):
    before = copy.deepcopy(merge)
    validate_packed(merge)
    assert merge == before


def test_a_process_packed_as_itself_validates(merge):
    tool = entry(merge, "#lb-run-app.cwl")
    validate_packed({"cwlVersion": "v1.2", **tool, "id": "#main"})


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.update({"$graph": None}),
        lambda d: entry(d, "#merge.cwl").update(steps="abc"),
        lambda d: entry(d, "#merge.cwl").update(id=["#merge.cwl"]),
        lambda d: entry(d, "#merge.cwl").pop("id"),
        lambda d: d["$graph"].append(copy.deepcopy(entry(d, "#merge.cwl"))),
        lambda d: d["$graph"].append("#merge.cwl"),
        lambda d: d.pop("cwlVersion"),
    ],
)
def test_malformed_documents_are_invalid_not_a_crash(merge, mutate):
    mutate(merge)
    with pytest.raises(InvalidProcessError):
        validate_packed(merge)


def test_documents_that_are_not_objects_are_invalid():
    with pytest.raises(InvalidProcessError):
        validate_packed([])


def test_a_document_nested_too_deeply_is_invalid_not_a_crash(merge):
    nested: dict = {}
    for _ in range(5000):
        nested = {"a": nested}
    entry(merge, "#merge.cwl")["doc"] = nested
    with pytest.raises(InvalidProcessError, match="nested too deeply"):
        validate_packed(merge)


def test_many_entries_validate_in_linear_time(merge):
    # Each entry used to re-parse the whole document: 66 s for 160 entries
    tool = entry(merge, "#lb-run-app.cwl")
    text = json.dumps(tool)
    for i in range(160):
        merge["$graph"].append(json.loads(text.replace("#lb-run-app.cwl", f"#t{i}")))
    start = time.monotonic()
    validate_packed(merge)
    assert time.monotonic() - start < 5


def test_entries_are_not_searched_for_one_by_one(merge, monkeypatch):
    """Finding each entry in $graph by a linear search made validation quadratic."""

    def search(*args, **kwargs):
        raise AssertionError("an entry was searched for in $graph")

    monkeypatch.setattr("cwl_utils.parser._get_id_from_graph", search)
    validate_packed(merge)


def test_an_empty_graph_is_invalid():
    with pytest.raises(InvalidProcessError, match="no entries"):
        validate_packed({"cwlVersion": "v1.2", "$graph": []})


def test_errors_name_the_entry_not_the_documents_uri(merge):
    entry(merge, "#lb-run-app.cwl")["outputs"][0]["outputBinding"] = 3
    with pytest.raises(InvalidProcessError) as e:
        validate_packed(merge)
    assert "process.cwl" not in str(e.value)
    assert "file:" not in str(e.value)
    assert "`#lb-run-app.cwl/output-data`" in str(e.value)


def test_unknown_fields_are_refused(merge):
    entry(merge, "#merge.cwl")["nonsense"] = 1
    with pytest.raises(InvalidProcessError, match="`#merge.cwl`.*nonsense"):
        validate_packed(merge)


def test_validation_reads_nothing_but_the_document(merge, tmp_path, monkeypatch):
    secret = tmp_path / "secret"
    secret.write_text("do not read")
    fetched = []
    original = DefaultFetcher.fetch_text

    def spy(self, url, content_types=None):
        fetched.append(url)
        return original(self, url, content_types)

    monkeypatch.setattr(DefaultFetcher, "fetch_text", spy)
    entry(merge, "#lb-run-app.cwl")["requirements"][0]["listing"] = [
        {"entryname": "f", "entry": {"$include": secret.as_uri()}}
    ]
    with pytest.raises(InvalidProcessError):
        validate_packed(merge)
    assert fetched == []


def test_a_run_outside_the_document_is_refused(merge):
    entry(merge, "#merge.cwl")["steps"][0]["run"] = "merge.cwl"
    with pytest.raises(InvalidProcessError, match="merge.cwl"):
        validate_packed(merge)


def test_expanded_formats_validate(merge):
    merge["$namespaces"] = {"edam": "http://edamontology.org/"}
    entry(merge, "#merge.cwl")["inputs"][0]["format"] = (
        "http://edamontology.org/format_2572"
    )
    validate_packed(merge)


def test_named_types_validate(merge):
    tool = entry(merge, "#lb-run-app.cwl")
    tool["requirements"].append(
        {
            "class": "SchemaDefRequirement",
            "types": [
                {
                    "name": "#lb-run-app.cwl/Seed",
                    "type": "record",
                    "fields": [{"name": "#lb-run-app.cwl/Seed/value", "type": "int"}],
                }
            ],
        }
    )
    tool["inputs"].append(
        {"id": "#lb-run-app.cwl/seed", "type": ["null", "#lb-run-app.cwl/Seed"]}
    )
    validate_packed(merge)


def test_the_fetcher_knows_of_nothing_but_the_document(tmp_path):
    other = tmp_path / "other.cwl"
    other.write_text("{}")
    fetcher = _Unfetchable()
    assert fetcher.check_exists(URI + "#main")
    assert not fetcher.check_exists(other.as_uri())
    assert not fetcher.check_exists("https://diracgrid.org/cwl#Workgraph")


def test_validation_starts_no_process_nor_pulls_an_image(merge, monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError(f"started a process: {args[0]!r}")

    monkeypatch.setattr(subprocess, "Popen", refuse)
    tool = entry(merge, "#lb-run-app.cwl")
    tool["arguments"].append("$(inputs['output-glob'].length + 1)")
    tool["requirements"].append(
        {
            "class": "DockerRequirement",
            "dockerPull": "harbor.cta-observatory.org/ctapipe:0.24",
        }
    )
    validate_packed(merge)
