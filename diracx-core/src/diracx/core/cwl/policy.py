"""What DiracX accepts in a submitted CWL process, beyond being valid CWL.

Checked on the packed document the client submits, after
:func:`.identity.check_self_contained`, so that every process DiracX stores
can run on any of its backends without fetching or building anything.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from diracx.core.hashing import canonical_json_bytes

from .identity import MAX_JSON_DEPTH, _graph, json_depth

# Requirement classes every backend can honour, named as in the CWL v1.2
# specification (https://www.commonwl.org/v1.2/CommandLineTool.html and
# https://www.commonwl.org/v1.2/Workflow.html). Kept deliberately narrow:
# loosening it later is safe, tightening it would break documents already
# accepted.
ALLOWED_REQUIREMENTS = frozenset(
    {
        # Run with Apptainer, which grid sites and compute backends provide
        "DockerRequirement",
        "EnvVarRequirement",
        "InitialWorkDirRequirement",
        "InlineJavascriptRequirement",
        "LoadListingRequirement",
        "MultipleInputFeatureRequirement",
        "NetworkAccess",
        "ResourceRequirement",
        "ScatterFeatureRequirement",
        "SchemaDefRequirement",
        "ShellCommandRequirement",
        "StepInputExpressionRequirement",
        "SubworkflowFeatureRequirement",
        "ToolTimeLimit",
    }
)

# Hints a runner may ignore, so every CWL v1.2 class, but only those: cwltool
# fetches the IRI of a class it does not know.
ALLOWED_HINTS = ALLOWED_REQUIREMENTS | {
    "InplaceUpdateRequirement",
    "SoftwareRequirement",
    "WorkReuse",
}

# DiracX's own classes (``dirac:Transformation``…), accepted as hints only.
# pack writes them with the prefix expanded, and check_self_contained
# refuses them written with it.
# TODO: any class under the namespace is accepted for now; list the classes
# DiracX defines once they are settled.
DIRAC_NAMESPACE = "https://diracgrid.org/cwl#"

# DockerRequirement fields that make the worker node build an image or fetch
# one from a URL at run time, rather than pull a published one: Apptainer
# cannot build from a Dockerfile there. Refused in hints too, since a runner
# with a container engine acts on a DockerRequirement hint.
UNSUPPORTED_DOCKER_FIELDS = ("dockerFile", "dockerImport", "dockerLoad")

# Largest canonical form of one process, a $graph entry or inline, without the
# inline processes its steps run, which are held to it on their own. A year of
# LHCb submissions peaks below 20 kB; large data belongs in a sandbox, not in
# the document.
MAX_PROCESS_BYTES = 256 * 1024

# Largest canonical form of the whole document. It also bounds each stored
# row, which is an entry with everything it runs.
MAX_DOCUMENT_BYTES = 1024 * 1024


class PolicyViolationError(ValueError):
    """A process is valid CWL but not something DiracX accepts."""


def check_policy(document: dict[str, Any]) -> None:
    """Check every process of a packed document against the submission rules.

    A submission is checked against the policy once it has been found to be
    valid, self-contained CWL. The policy does not rely on the validation,
    so it also refuses, rather than fails on, what it cannot read.

    Args:
        document: A packed CWL document that passes
            :func:`.identity.check_self_contained`, so every class is
            written bare or as a full IRI, never with a prefix.

    Raises:
        PolicyViolationError: Listing every violation found, each naming the
            ``$graph`` entry (or the step running an inline body) it is in.
    """
    check_document_size(document)
    problems: list[str] = []
    for entry_id, entry in _graph(document).items():
        problems.extend(_problems(entry_id, entry))
    if problems:
        raise PolicyViolationError("; ".join(problems))


def check_document_size(document: Any) -> None:
    """Refuse a document too large or nested too deeply.

    That is, larger than :data:`MAX_DOCUMENT_BYTES`, or nested more than
    :data:`~diracx.core.cwl.identity.MAX_JSON_DEPTH` levels deep. It reads
    any JSON value, so it can run before validation, which takes seconds for
    a large document and recurses as deep as the document nests: the limits
    then bound that work too.

    Args:
        document: A submitted document, valid CWL or not.

    Raises:
        PolicyViolationError: If it is nested too deeply, or its canonical
            form is too large.
    """
    # Measured without recursing, so before anything that does
    if (depth := json_depth(document)) > MAX_JSON_DEPTH:
        raise PolicyViolationError(
            f"the document is nested {depth} levels deep, more than the "
            f"{MAX_JSON_DEPTH} accepted"
        )
    size = len(canonical_json_bytes(document))
    if size > MAX_DOCUMENT_BYTES:
        raise PolicyViolationError(
            f"the document is {size} bytes, more than {MAX_DOCUMENT_BYTES}; "
            "move large content into a sandbox or File input"
        )


def _problems(name: str, process: dict[str, Any]) -> Iterator[str]:
    """What is wrong with a process and the inline bodies its steps run.

    Recurses once per inline body, which :func:`check_document_size` has
    bounded: each is three levels below the step running it.
    """
    size = _size(process)
    if size > MAX_PROCESS_BYTES:
        yield (
            f"{name} is {size} bytes, more than {MAX_PROCESS_BYTES}; "
            "move large content into a sandbox or File input"
        )
    yield from (f"{name} {problem}" for problem in _check(process))
    for step in _steps(process) or []:
        if isinstance(step.get("run"), dict):
            inline = f"the inline process of step {step.get('id', '?')}"
            yield from _problems(inline, step["run"])


def _size(process: dict[str, Any]) -> int:
    """The canonical size of a process, without the inline bodies it runs."""

    def without_body(step: Any) -> Any:
        if isinstance(step, dict) and isinstance(step.get("run"), dict):
            return {**step, "run": None}
        return step

    steps = process.get("steps")
    if isinstance(steps, list):
        process = {**process, "steps": [without_body(s) for s in steps]}
    elif isinstance(steps, dict):
        process = {**process, "steps": {k: without_body(v) for k, v in steps.items()}}
    return len(canonical_json_bytes(process))


def _check(process: dict[str, Any]) -> Iterator[str]:
    """What is wrong with one process, its own steps included but not their runs."""
    if process.get("class") == "Operation":
        yield (
            "is an Operation, an abstract process with no command, expression "
            "or steps, so no runner can execute it; replace it with a "
            "CommandLineTool, ExpressionTool or Workflow with the same inputs "
            "and outputs"
        )
    steps = _steps(process)
    if steps is None:
        yield "has steps that are not a list or map of objects"
    for holder in (process, *(steps or [])):
        requirements = _classes(holder.get("requirements"))
        hints = _classes(holder.get("hints"))
        if requirements is None:
            yield "has requirements that are not a list or map of objects"
        if hints is None:
            yield "has hints that are not a list or map of objects"
        requirements, hints = requirements or [], hints or []
        for cls in sorted({cls for cls, _ in requirements} - ALLOWED_REQUIREMENTS):
            yield f"requires {cls}, which DiracX does not support"
        for cls in sorted({cls for cls, _ in hints} - ALLOWED_HINTS):
            if not cls.startswith(DIRAC_NAMESPACE):
                yield f"has a {cls} hint, which DiracX does not support"
        # Every occurrence: a class may be given more than once, and which one
        # a runner acts on is up to the runner.
        fields = {
            field
            for cls, item in requirements + hints
            if cls == "DockerRequirement"
            for field in UNSUPPORTED_DOCKER_FIELDS
            if field in item
        }
        for field in sorted(fields):
            yield (
                f"uses DockerRequirement {field}, which would build or "
                "fetch an image on the worker node; publish the image "
                "and name it with dockerPull"
            )


def _steps(process: dict[str, Any]) -> list[dict[str, Any]] | None:
    """The steps of a process, from list or map form; ``None`` if neither."""
    steps = process.get("steps") or []
    if isinstance(steps, dict):
        steps = list(steps.values())
    if not isinstance(steps, list) or not all(isinstance(s, dict) for s in steps):
        return None
    return steps


def _classes(value: Any) -> list[tuple[str, dict]] | None:
    """Requirements or hints with their class, from list or map form.

    ``None`` if they are neither, which the policy does not assume the
    schema validation has ruled out.
    """
    if value is None:
        return []
    if isinstance(value, dict):
        if not all(isinstance(body, dict) for body in value.values()):
            return None
        return [(str(cls), {**body, "class": cls}) for cls, body in value.items()]
    if not isinstance(value, list) or not all(isinstance(i, dict) for i in value):
        return None
    return [(str(item.get("class", "?")), item) for item in value]
