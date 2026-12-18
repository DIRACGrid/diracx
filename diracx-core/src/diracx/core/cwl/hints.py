"""DiracX's own hints, which travel beside a submitted CWL document (DX-ADR-007).

``dirac:`` hints and fields say how DiracX schedules the work rather than what
runs. Authors write them in their CWL files, but the client takes them out
before packing and submits them beside the document: cwltool would otherwise
resolve keys inside them as CWL references and rewrite them. The document
the services identify therefore never holds any, and editing a
transformation's packer does not make its process another one.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

# cwltool --pack writes the dirac: prefix expanded
DIRAC_NAMESPACE = "https://diracgrid.org/cwl#"

DiracHints = dict[str, dict[str, Any]]
"""``dirac:`` hints and fields submitted beside a document: by the packed id
of the object that holds them, then by bare name (``Workgraph``)."""


def dirac_items(document: Any) -> list[str]:
    """List the ``dirac:`` hints and fields a document holds.

    Classes in ``requirements`` are not listed: the policy refuses them as
    requirements DiracX does not support.

    Args:
        document: A packed CWL document, its ``dirac:`` names written as full
            IRIs, as ``check_self_contained`` requires.

    Returns:
        One ``<owner>: dirac:<Name>`` per hint or field, the owner being the
        id of the object holding it, as the hints submitted beside the
        document key it: ``<step id>/run`` for an inline run without an id,
        and ``the document`` for an object with no id at all.
    """
    found = []
    # The keys of hints and requirements in map form are classes, not fields
    class_maps: set[int] = set()
    for owner, value in _objects(document, "the document"):
        for field in ("hints", "requirements"):
            if isinstance(value.get(field), dict):
                class_maps.add(id(value[field]))
        hints = value.get("hints")
        if isinstance(hints, list):
            classes = [h.get("class") for h in hints if isinstance(h, dict)]
        elif isinstance(hints, dict):
            classes = list(hints)
        else:
            classes = []
        if id(value) in class_maps:
            keys = []
        else:
            keys = [k for k in value if k != "$namespaces"]
        for name in [*classes, *keys]:
            if isinstance(name, str) and name.startswith(DIRAC_NAMESPACE):
                found.append(f"{owner}: dirac:{name.removeprefix(DIRAC_NAMESPACE)}")
    return found


def _objects(value: Any, owner: str) -> Iterator[tuple[str, dict[str, Any]]]:
    """Every JSON object in ``value``, outermost first, with its owner's id."""
    if isinstance(value, dict):
        owner = str(value.get("id", owner))
        yield owner, value
        for key, item in value.items():
            # cwltool gives an inline run no id, but scopes it under <step id>/run
            yield from _objects(item, f"{owner}/run" if key == "run" else owner)
    elif isinstance(value, list):
        for item in value:
            yield from _objects(item, owner)
