"""Turn CWL files into the document submitted to DiracX (DX-ADR-007).

CWL is written as YAML files, but services only receive JSON: :func:`pack`
packs the files with cwl-utils into one document, each step's ``run`` holding
the process it runs. The ``dirac:`` hints stay in the document, as written:
cwl-utils packs without resolving what is inside a hint, where
``cwltool --pack`` would rewrite fields such as ``type``, ``name`` or
``location`` as CWL references.

The services compute the identity of each process from the document
(``diracx.core.cwl``), so every client must pack the same way for the same
files to get the same identities.
"""

from __future__ import annotations

__all__ = ["pack"]

import contextlib
import json
import urllib.parse
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import cwl_utils.pack
import cwl_utils.utils
from cwl_utils.parser import LoadingOptions, load_document_by_uri
from schema_salad.exceptions import ValidationException
from schema_salad.fetcher import DefaultFetcher

from diracx.core.cwl import check_self_contained

# Fields of a process holding a list of objects, into which cwl-utils nests
# an imported list instead of splicing it
LIST_FIELDS = ("hints", "requirements", "inputs", "outputs", "steps")


def pack(path: str | Path) -> dict[str, Any]:
    """Pack a CWL file, and the files it runs, for submission.

    Args:
        path: The CWL file to submit, e.g. a workgraph.

    Returns:
        The packed document, as JSON. ``dirac:`` hints and fields are as
        written, but for prefixed keys and classes written as full IRIs,
        which the services require.

    Raises:
        ValueError: If a file is not a valid CWL process, naming it; or if
            the files refer to anything but local files, import a list into
            a list, or hold a number JSON cannot carry.
        diracx.core.cwl.NotSelfContainedError: If the packed document still
            needs something from outside itself, such as a ``File`` given by
            path.
    """
    path = Path(path).resolve()
    # cwl-utils packs without checking the files
    _validate(path, set())
    with _local_files_only():
        try:
            packed = cwl_utils.pack.pack(str(path))
        except RuntimeError as exc:
            # What the parser accepts but the packer cannot resolve
            raise ValueError(f"{path}: cwl-utils cannot pack it: {exc}") from None
    try:
        # As plain JSON, which is what is submitted
        document = json.loads(json.dumps(packed, allow_nan=False))
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}, which JSON cannot carry") from None
    _check_imported_lists(document)
    document = _expand_prefixes(document, document.get("$namespaces") or {})
    check_self_contained(document)
    return document


def _validate(path: Path, seen: set[Path]) -> None:
    """Check a file and each file it runs with the cwl-utils parser.

    The parser checks only the file it is given: a ``run`` naming another
    file is left as its URI.
    """
    if path in seen:
        return
    seen.add(path)
    try:
        process = load_document_by_uri(path, LoadingOptions(fetcher=_LocalOnly()))
    except ValidationException as exc:
        raise ValueError(f"{path}: {exc}") from None
    for run in _runs(process):
        url = urllib.parse.urlsplit(run)
        if url.scheme != "file":
            raise ValueError(f"{path}: {run}: only local files can be packed")
        _validate(Path(urllib.request.url2pathname(url.path)), seen)


def _runs(process: Any) -> Iterator[str]:
    """The URIs of the files a process's steps run, however deep inline."""
    for step in getattr(process, "steps", None) or []:
        if isinstance(step.run, str):
            yield step.run
        else:
            yield from _runs(step.run)


class _LocalOnly(DefaultFetcher):
    """A fetcher for the cwl-utils parser that reads only local files."""

    def __init__(self) -> None:
        super().__init__({}, None)

    def fetch_text(self, url: str, content_types: list[str] | None = None) -> str:
        if urllib.parse.urlsplit(url).scheme not in ("", "file"):
            raise ValidationException(f"{url}: only local files can be packed")
        return super().fetch_text(url, content_types)

    def check_exists(self, url: str) -> bool:
        if urllib.parse.urlsplit(url).scheme not in ("", "file"):
            raise ValidationException(f"{url}: only local files can be packed")
        return super().check_exists(url)


@contextlib.contextmanager
def _local_files_only() -> Iterator[None]:
    """Make cwl-utils refuse to read anything but local files.

    cwl-utils fetches any other URL a ``run`` or ``$import`` names.
    """
    load = cwl_utils.utils.load_linked_file

    def local_only(
        base_url: urllib.parse.ParseResult, link: str, is_import: bool = False
    ) -> tuple[Any, urllib.parse.ParseResult]:
        url = cwl_utils.utils.resolved_path(base_url, link)
        if url.scheme not in ("", "file"):
            raise ValueError(f"{url.geturl()}: only local files can be packed")
        return load(base_url, link, is_import)

    cwl_utils.utils.load_linked_file = local_only
    try:
        yield
    finally:
        cwl_utils.utils.load_linked_file = load


def _check_imported_lists(value: Any) -> None:
    """Refuse a list nested in a list, which cwl-utils makes of an imported list."""
    if isinstance(value, dict):
        for key, item in value.items():
            if (
                key in LIST_FIELDS
                and isinstance(item, list)
                and any(isinstance(entry, list) for entry in item)
            ):
                raise ValueError(
                    f"an $import in {key} brings in a list, which cwl-utils "
                    "cannot pack yet; write the entries in the file instead"
                )
            _check_imported_lists(item)
    elif isinstance(value, list):
        for item in value:
            _check_imported_lists(item)


def _expand_prefixes(value: Any, prefixes: dict[str, str]) -> Any:
    """Write prefixed keys and classes as full IRIs.

    Only keys and ``class`` values: these are where CWL reads a prefixed name.
    Any other string is left as written, and refused by the services if it
    starts with a prefix, as expanding it could change what it means.
    """

    def full(name: str) -> str:
        prefix, colon, rest = name.partition(":")
        return prefixes[prefix] + rest if colon and prefix in prefixes else name

    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            item = _expand_prefixes(item, prefixes)
            if key == "class" and isinstance(item, str):
                item = full(item)
            result[key if key.startswith("$") else full(key)] = item
        return result
    if isinstance(value, list):
        return [_expand_prefixes(item, prefixes) for item in value]
    return value
