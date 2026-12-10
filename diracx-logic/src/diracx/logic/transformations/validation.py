"""Validate a packed CWL process with cwl-utils (DX-ADR-007).

Loading the document with cwl-utils' parser checks every entry of it against
the CWL v1.2 schema. It is the first check on a submitted document, so that
nothing else has to cope with a document that is not CWL.

The parser is given the document already parsed and reads nothing else: a
reference to any file or URL is refused rather than fetched on the server.

Step inputs wired to outputs of an incompatible type are not checked yet:
cwl-utils' static checker misses them, and rejects valid workflows whose
enums are named differently, until a release includes
common-workflow-language/cwl-utils#480.
"""

from __future__ import annotations

import copy
import re
from typing import Any
from urllib.parse import urlsplit

from cwl_utils.parser import LoadingOptions, load_document_by_yaml
from schema_salad.exceptions import ValidationException
from schema_salad.fetcher import DefaultFetcher

# What the parser is told the document is. Nothing is read from it: the
# document is given parsed, and the fetcher only answers that it exists.
URI = "file:///process.cwl"


class InvalidProcessError(ValueError):
    """A process is not valid CWL v1.2."""


def validate_packed(packed: Any) -> None:
    """Check a packed CWL document against the CWL v1.2 schema.

    Args:
        packed: A packed CWL document, such as one a client submitted or a
            stored row made by ``diracx.core.cwl.subgraph``. Not modified.

    Raises:
        InvalidProcessError: With cwl-utils' explanation of what is wrong.
    """
    if not isinstance(packed, dict):
        raise InvalidProcessError("the document is not a JSON object")
    try:
        # cwl-utils changes the objects it loads
        document = copy.deepcopy(packed)
    except RecursionError:
        raise InvalidProcessError(
            "the document is nested too deeply to be read"
        ) from None
    options = LoadingOptions(fetcher=_Unfetchable())
    if "$graph" not in document:
        # cwltool --pack writes a process that runs nothing as itself
        _load(document, options, None)
        return
    # One entry at a time: loaded whole, the parser reports any error as the
    # $graph array failing to match, without the reason. Each entry is given
    # as cwl-utils would load it after finding it by id, with the document's
    # version, since finding them one by one searches $graph each time
    graph = document["$graph"]
    for entry_id, entry in zip(_entry_ids(graph), graph, strict=True):
        _load({**entry, "cwlVersion": document.get("cwlVersion")}, options, entry_id)


def load_entry(packed: dict[str, Any], entry_id: str) -> Any:
    """Load one entry of a valid packed document with cwl-utils.

    Args:
        packed: A packed CWL document that passes :func:`validate_packed`,
            such as a stored row. Not modified.
        entry_id: The entry, e.g. ``#main``; ignored for a document that is
            a single process.

    Returns:
        The cwl-utils object of the entry, its ids and type names as URIs
        under the made-up document location, and type shorthands expanded.
    """
    document = copy.deepcopy(packed)
    options = LoadingOptions(fetcher=_Unfetchable())
    return _load(document, options, entry_id if "$graph" in document else None)


def _entry_ids(graph: Any) -> list[str]:
    """The ids of the ``$graph`` entries, which the parser finds them by."""
    if not isinstance(graph, list):
        raise InvalidProcessError("$graph is not a list")
    if not graph:
        raise InvalidProcessError("$graph has no entries")
    ids: list[str] = []
    seen: set[str] = set()
    for entry in graph:
        entry_id = entry.get("id") if isinstance(entry, dict) else None
        if not isinstance(entry_id, str) or not entry_id.startswith("#"):
            raise InvalidProcessError(
                f"every $graph entry needs an id such as #main: {entry!r:.80}"
            )
        if entry_id in seen:
            raise InvalidProcessError(f"{entry_id} is in $graph more than once")
        seen.add(entry_id)
        ids.append(entry_id)
    return ids


def _load(
    document: dict[str, Any], options: LoadingOptions, entry_id: str | None
) -> Any:
    try:
        return load_document_by_yaml(
            document,
            URI,
            options,
            id_=None if entry_id is None else entry_id.removeprefix("#"),
        )
    except Exception as e:
        raise InvalidProcessError(_tidy(str(e), entry_id or "#main")) from None


class _Unfetchable(DefaultFetcher):
    """A fetcher for cwl-utils that reads nothing at all."""

    def __init__(self) -> None:
        super().__init__({}, None)

    def fetch_text(self, url: str, content_types: list[str] | None = None) -> str:
        raise ValidationException(f"Refusing to fetch {url}")

    def check_exists(self, url: str) -> bool:
        if url.split("#", 1)[0] == URI:
            return True
        # The parser also asks about bare vocabulary terms ("Workflow"),
        # which are not locations
        if urlsplit(url).scheme:
            return False
        return super().check_exists(url)


def _tidy(message: str, entry_id: str) -> str:
    """Name the entry, not the document's made-up URI, and drop line wrapping."""
    message = re.sub(
        r"`(?:file:///)?process\.cwl(#[^`]*)?`",
        lambda m: f"`{_name(m.group(1), entry_id)}`",
        message,
    )
    message = re.sub(re.escape(URI) + r"[:\d]*", "", message)
    message = message.replace("file:///", "")
    return re.sub(r"\s+", " ", message).strip()


def _name(fragment: str | None, entry_id: str) -> str:
    """``#e##e/out``, as the parser names an object inside entry ``#e``, as ``#e/out``."""
    if not fragment:
        return entry_id
    return re.sub(r"^(#[^#]+)#\1/", r"\1/", fragment)
