"""Turn CWL files into what is submitted to DiracX (DX-ADR-007).

CWL is written as YAML files, but services only receive JSON: the CLI packs
the files with cwltool into one document, a ``$graph`` with one entry per
file, and submits it with DiracX's own ``dirac:`` hints beside it. The
services compute the identity of the document (``diracx.core.cwl``), so every
client must pack with cwltool for the same files to get the same identities.

The hints are taken out of each file before cwltool reads it: cwltool would
otherwise resolve keys inside them (``type``, ``source``, ``name``,
``location``...) as CWL references and rewrite them. Each is replaced by a
marker, which cwltool leaves alone, so that the packed document says which
object held it.
"""

from __future__ import annotations

__all__ = ["pack"]

import contextlib
import io
import itertools
import json
import logging
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from cwltool.context import LoadingContext
from cwltool.load_tool import fetch_document, resolve_and_validate_document
from cwltool.pack import pack as cwltool_pack
from schema_salad.exceptions import ValidationException
from schema_salad.fetcher import DefaultFetcher
from schema_salad.utils import json_dumps, yaml_no_ts

from diracx.core.cwl import DIRAC_NAMESPACE, DiracHints, check_self_contained

# cwltool names the file a stdout or stderr shorthand captures by a SHA-1 of
# the loaded document, which holds absolute paths
GENERATED_STREAM_NAME = re.compile(r"[0-9a-f]{40}")

# Where a dirac: hint or field was, while cwltool packs: a hint keeps its
# class and holds the token under this key; a field's value is the token
MARKER_KEY = f"{DIRAC_NAMESPACE}marker"

# What each token stands for: the bare name and the body as written
Taken = dict[str, tuple[str, Any]]


def pack(path: Path) -> tuple[dict[str, Any], DiracHints]:
    """Pack a CWL file, and the files it runs, for submission.

    Args:
        path: The CWL file to submit, e.g. a workgraph.

    Returns:
        The packed document, without ``dirac:`` hints or fields, and those
        hints and fields as written, by the packed id of the object that held
        them (an inline ``run`` process is ``<step id>/run``) and then by
        bare name.

    Raises:
        schema_salad.exceptions.ValidationException: If cwltool cannot load
            the files, or they refer to anything but local files.
        diracx.core.cwl.NotSelfContainedError: If the packed document still
            needs something from outside itself, such as a ``File`` given by
            path.
        ValueError: If an object has the same ``dirac:`` hint or field
            twice, or one is on an object without an id.
    """
    taken: Taken = {}
    try:
        document = _cwltool_pack(Path(path), taken)
    except ValidationException:
        # Raise cwltool's own error on the files as written, so that it
        # points to where the problem is in them
        _cwltool_pack(Path(path), None)
        raise
    hints = _collect_hints(document, taken)
    _name_captured_streams(document)
    check_self_contained(document)
    return document, hints


def _cwltool_pack(path: Path, taken: Taken | None) -> dict[str, Any]:
    """``cwltool --pack``, reading only local files.

    With ``taken``, the ``dirac:`` items are taken out of the files first.
    """
    texts: dict[str, str] = {}
    tokens = (f"dirac-hint:{n}" for n in itertools.count())

    def fetcher(cache: Any, session: Any) -> _LocalOnly:
        return _LocalOnly(cache, session, texts, taken, tokens)

    loading_context = LoadingContext(
        {"do_update": False, "fetcher_constructor": fetcher}
    )
    with _quiet("cwltool", "salad"):
        loading_context, document, uri = fetch_document(
            path.resolve().as_uri(), loading_context
        )
        loading_context, uri = resolve_and_validate_document(
            loading_context, document, uri, preprocess_only=True
        )
        packed = cwltool_pack(loading_context, uri)
    # As cwltool --pack prints it: a single process as itself
    graph = packed["$graph"]
    target = packed if len(graph) > 1 else graph[0]
    return json.loads(json_dumps(target, default=str))


class _LocalOnly(DefaultFetcher):
    """A fetcher that refuses anything but local files.

    It also takes the ``dirac:`` items out of each file it reads, once per
    file, recording them in ``taken``.
    """

    def __init__(
        self,
        cache: Any,
        session: Any,
        texts: dict[str, str],
        taken: Taken | None,
        tokens: Iterator[str],
    ) -> None:
        super().__init__(cache, session)
        self.texts, self.taken, self.tokens = texts, taken, tokens

    def fetch_text(self, url: str, content_types: list[str] | None = None) -> str:
        if urlsplit(url).scheme != "file":
            raise ValidationException(f"Refusing to fetch {url}: use a local file")
        if url not in self.texts:
            text = super().fetch_text(url, content_types)
            if self.taken is not None:
                text = _take_dirac_items(text, self.taken, self.tokens)
            self.texts[url] = text
        return self.texts[url]

    def check_exists(self, url: str) -> bool:
        if urlsplit(url).scheme not in ("", "file"):
            return False
        return super().check_exists(url)


@contextlib.contextmanager
def _quiet(*names: str) -> Iterator[None]:
    """Hide warnings, such as cwltool's about dirac: classes it does not know."""
    loggers = [logging.getLogger(name) for name in names]
    levels = [logger.level for logger in loggers]
    for logger in loggers:
        logger.setLevel(logging.ERROR)
    try:
        yield
    finally:
        for logger, level in zip(loggers, levels, strict=True):
            logger.setLevel(level)


def _take_dirac_items(text: str, taken: Taken, tokens: Iterator[str]) -> str:
    """Replace every ``dirac:`` hint and field of a CWL file by a marker.

    The rest of the file is dumped as it was read, so cwltool reads it the
    same. A text that is not a YAML mapping, such as a script read for
    ``$include`` or a file cwltool will refuse, is returned unchanged.
    """
    yaml = yaml_no_ts()
    try:
        data = yaml.load(text)
    except Exception:
        return text
    if not isinstance(data, dict):
        return text
    namespaces = data.get("$namespaces")
    prefixes = [
        f"{prefix}:"
        for prefix, iri in (namespaces.items() if isinstance(namespaces, dict) else ())
        if iri == DIRAC_NAMESPACE
    ]

    def name(term: Any) -> str | None:
        if not isinstance(term, str):
            return None
        for prefix in (DIRAC_NAMESPACE, *prefixes):
            if term.startswith(prefix):
                return term.removeprefix(prefix)
        return None

    def take(dirac_name: str, body: Any) -> str:
        token = next(tokens)
        # As plain JSON, not ruamel's types
        taken[token] = (dirac_name, json.loads(json.dumps(body)))
        return token

    def walk(value: Any) -> None:
        if isinstance(value, list):
            for item in value:
                walk(item)
            return
        if not isinstance(value, dict):
            return
        hints = value.get("hints")
        if isinstance(hints, list):
            for i, hint in enumerate(hints):
                if isinstance(hint, dict) and (n := name(hint.get("class"))):
                    body = {k: v for k, v in hint.items() if k != "class"}
                    hints[i] = {"class": hint["class"], MARKER_KEY: take(n, body)}
                else:
                    walk(hint)
        elif isinstance(hints, dict):
            for cls, body in hints.items():
                if n := name(cls):
                    hints[cls] = {MARKER_KEY: take(n, body)}
                else:
                    walk(body)
        for key in list(value):
            if key == "hints":
                continue
            if n := name(key):
                value[key] = take(n, value[key])
            else:
                walk(value[key])

    before = len(taken)
    walk(data)
    if len(taken) == before:
        return text
    out = io.StringIO()
    yaml.dump(data, out)
    return out.getvalue()


def _collect_hints(document: dict[str, Any], taken: Taken) -> DiracHints:
    """Take the markers out of a packed document, keyed by the id of their owner."""
    hints: DiracHints = {}

    def add(owner: str | None, token: str) -> None:
        dirac_name, body = taken.pop(token)
        if owner is None:
            raise ValueError(f"dirac:{dirac_name} is on an object without an id")
        found = hints.setdefault(owner, {})
        if dirac_name in found:
            raise ValueError(f"{owner} has dirac:{dirac_name} more than once")
        found[dirac_name] = body

    def walk(value: Any, implied_id: str | None) -> None:
        if isinstance(value, list):
            for item in value:
                walk(item, None)
            return
        if not isinstance(value, dict):
            return
        # cwltool gives an inline run process no id, but scopes its
        # parameters under <step id>/run
        owner = value.get("id", implied_id)
        markers = value.get("hints")
        if isinstance(markers, list):
            kept = []
            for hint in markers:
                if isinstance(hint, dict) and MARKER_KEY in hint:
                    add(owner, hint[MARKER_KEY])
                else:
                    kept.append(hint)
            if kept:
                value["hints"] = kept
            elif markers:
                del value["hints"]
        for key in list(value):
            item = value[key]
            if (
                key.startswith(DIRAC_NAMESPACE)
                and isinstance(item, str)
                and item in taken
            ):
                add(owner, value.pop(key))
            elif key == "run" and "id" in value:
                walk(item, f"{value['id']}/run")
            else:
                walk(item, None)

    walk(document, None)
    if taken:
        lost = ", ".join(sorted(f"dirac:{name}" for name, _ in taken.values()))
        raise ValueError(f"cwltool did not keep where {lost} was")
    return hints


def _name_captured_streams(document: dict[str, Any]) -> None:
    """Replace the names cwltool makes up for captured streams with fixed ones.

    CWL leaves the name of a ``stdout``/``stderr`` shorthand's file to the
    runner, and cwltool derives it from where the files were, which would
    give the same process another identity in another directory.
    """
    for process in _objects(document):
        if process.get("class") != "CommandLineTool":
            continue
        renames = {}
        for stream in ("stdout", "stderr"):
            name = process.get(stream)
            if isinstance(name, str) and GENERATED_STREAM_NAME.fullmatch(name):
                renames[name] = process[stream] = f"cwl.{stream}"
        for output in process.get("outputs") or []:
            binding = output.get("outputBinding") or {}
            if binding.get("glob") in renames:
                binding["glob"] = renames[binding["glob"]]


def _objects(value: Any) -> Iterator[dict[str, Any]]:
    """Every JSON object in ``value``, outermost first."""
    if isinstance(value, dict):
        yield value
        for item in list(value.values()):
            yield from _objects(item)
    elif isinstance(value, list):
        for item in value:
            yield from _objects(item)
