"""Replacing a paused transformation's process, for operators only.

A stored process never changes, since its key is its hash. What an operator
can change, for a hotfix such as a new software version, is which process a
transformation runs. Each parcel records the process it was created with, so
the change never rewrites what a parcel already ran. End users cannot make it.
See ``docs/dev/explanations/cwl-process-store.md``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any

from uuid_utils import UUID

from diracx.core.exceptions import (
    IncompatibleProcessError,
    ProcessReplacementError,
    ProcessReplacementForbiddenError,
    TransformationNotFoundError,
    TransformationNotPausedError,
)
from diracx.core.models.auth import UserInfo
from diracx.core.models.transformation import TransformationStatus
from diracx.core.properties import OPERATOR, PRODUCTION_MANAGEMENT
from diracx.db.sql import TransformationDB

from .processes import StoredProcess, check_submission, load_process, store_process
from .validation import load_entry

# The only properties allowed to change what a transformation runs. Neither is
# granted to end users, and no submission API offers the change.
REPLACE_PROCESS_PROPERTIES = frozenset({PRODUCTION_MANAGEMENT, OPERATOR})


@dataclass(frozen=True)
class ProcessReplacement:
    """The outcome of replacing a transformation's process.

    Attributes:
        old: Identity of the process replaced.
        new: Identity of the process the transformation runs from now on.
        repointed_parcels: ``Unassigned`` parcels moved to the new process.
    """

    old: bytes
    new: bytes
    repointed_parcels: int


async def replace_transformation_process(
    db: TransformationDB,
    transformation_id: UUID,
    document: dict[str, Any],
    entry_id: str = "#main",
    *,
    operator: UserInfo,
    properties: Collection[str],
    reason: str,
) -> ProcessReplacement:
    """Make a paused transformation run another process.

    The replacement is checked and stored as any submitted process is
    (:func:`~diracx.logic.transformations.processes.check_submission`, then
    :func:`~diracx.logic.transformations.processes.store_process`), and must
    keep the interface of the process it replaces: the names and types of its
    inputs and outputs, a named type compared by its definition. The feeder,
    the packer, the declared outputs and downstream edges all depend on it.

    The transformation and its ``Unassigned`` parcels are repointed; parcels
    already handed to a backend keep the process they were created with. The
    change is recorded in the transformation's log. Everything happens in the
    caller's transaction, and nothing changes unless every check passes.

    Args:
        db: Transformation database, inside a transaction.
        transformation_id: The compute transformation.
        document: The packed CWL document holding the replacement.
        entry_id: The entry of ``document`` the transformation runs from now on.
        operator: Who is making the change.
        properties: The caller's security properties.
        reason: Why, recorded in the log.

    Returns:
        What was replaced, and how many parcels were repointed.

    Raises:
        ProcessReplacementForbiddenError: Without an operator property.
        ProcessReplacementError: Without a reason.
        TransformationNotFoundError: If there is no such compute transformation.
        TransformationNotPausedError: If the transformation is not paused.
        IncompatibleProcessError: If the replacement's interface differs.
        diracx.logic.transformations.validation.InvalidProcessError: If
            cwl-utils rejects the document.
        diracx.core.cwl.PolicyViolationError: If it uses something DiracX does
            not support.
    """
    if not REPLACE_PROCESS_PROPERTIES & set(properties):
        raise ProcessReplacementForbiddenError(
            "Replacing a transformation's process needs one of "
            f"{sorted(REPLACE_PROCESS_PROPERTIES)}"
        )
    if not reason.strip():
        raise ProcessReplacementError(
            "A reason is required to replace a transformation's process"
        )

    locked = await db.lock_transformation_process(transformation_id)
    if locked is None:
        raise TransformationNotFoundError(transformation_id, "or not a compute one")
    status, old = locked
    if status != TransformationStatus.PAUSED:
        raise TransformationNotPausedError(
            f"Transformation {transformation_id} is {status.value}: pause it first"
        )

    try:
        await asyncio.to_thread(check_submission, document)
        new = await store_process(db, document, entry_id)
    # InvalidProcessError, NotSelfContainedError and PolicyViolationError are
    # ValueErrors; a missing entry is a KeyError
    except (KeyError, ValueError) as exc:
        raise ProcessReplacementError(
            f"The replacement is not a valid process: {exc}"
        ) from exc
    if new == old:
        return ProcessReplacement(old, new, 0)
    _check_compatible(
        _interface(await load_process(db, old)),
        _interface(await load_process(db, new)),
    )

    repointed = await db.replace_transformation_process(
        transformation_id,
        old,
        new,
        author=operator.preferred_username[:64],
        message=reason[:512],
        data={
            "old": old.hex(),
            "new": new.hex(),
            "operator": operator.sub,
        },
    )
    return ProcessReplacement(old, new, repointed)


def _check_compatible(before: Interface, after: Interface) -> None:
    """Refuse a replacement that does not take and produce what ``before`` did.

    Types and secondary files must match. An input may gain a default, but
    not lose one: parcels already made may rely on it.
    """
    types = {
        side: {n: p["type"] for n, p in params.items()}
        for side, params in before.items()
    }
    new_types = {
        side: {n: p["type"] for n, p in params.items()}
        for side, params in after.items()
    }
    if types != new_types:
        raise IncompatibleProcessError(
            f"The replacement changes the interface: {types} becomes {new_types}"
        )
    for side in ("inputs", "outputs"):
        for name, parameter in before[side].items():
            replacement = after[side][name]
            if parameter["secondaryFiles"] != replacement["secondaryFiles"]:
                raise IncompatibleProcessError(
                    f"The replacement changes the secondary files of {side[:-1]} {name}"
                )
            if parameter["default"] and not replacement["default"]:
                raise IncompatibleProcessError(
                    f"The replacement drops the default of input {name}"
                )


# Parameters by side ("inputs", "outputs"), then by name
Interface = dict[str, dict[str, dict[str, Any]]]

# What a type may say that is not part of what it accepts
_NOT_TYPE = frozenset({"doc", "label", "inputBinding", "outputBinding"})


def _interface(stored: StoredProcess) -> Interface:
    """The names and types a stored process takes and produces.

    Read through cwl-utils, so that map and list forms, the ids packing
    gives (``#merge.cwl/input-data``) and type shorthands (``File[]``) all
    compare as what they stand for. Every name is taken relative to what
    encloses it, so distinct names stay distinct. A named type is replaced by
    its definition, so that changing a
    record's fields or an enum's symbols behind an unchanged name changes
    the interface. Union members are compared in any order.
    """
    process = load_entry(stored.document, stored.entry_id)
    definitions: dict[str, dict[str, Any]] = {}
    for requirement in [*(process.requirements or []), *(process.hints or [])]:
        saved = (
            requirement.save(relative_uris=False)
            if hasattr(requirement, "save")
            else requirement
        )
        if isinstance(saved, dict) and saved.get("class") == "SchemaDefRequirement":
            definitions.update({t["name"]: t for t in saved["types"]})

    def resolve(value: Any, scope: str, seen: frozenset[str]) -> Any:
        if isinstance(value, str):
            if value in definitions and value not in seen:
                return resolve(definitions[value], value, seen | {value})
            return _fragment(value)
        if isinstance(value, list):
            # A union: its members in any order
            members = [resolve(v, scope, seen) for v in value]
            return sorted(members, key=lambda m: json.dumps(m, sort_keys=True))
        if isinstance(value, dict):
            result: dict[str, Any] = {}
            for key, item in value.items():
                if key in _NOT_TYPE or key == "name":
                    continue
                if key == "symbols":
                    result[key] = sorted(_relative(s, scope) for s in item)
                elif key == "fields":
                    result[key] = {
                        _relative(f["name"], scope): resolve(
                            {k: v for k, v in f.items() if k != "name"},
                            f["name"],
                            seen,
                        )
                        for f in item
                    }
                else:
                    result[key] = resolve(item, scope, seen)
            return result
        return value

    def describe(parameter: Any) -> dict[str, Any]:
        saved = parameter.save(relative_uris=False)
        return {
            "type": resolve(saved["type"], parameter.id, frozenset()),
            "secondaryFiles": saved.get("secondaryFiles"),
            "default": "default" in saved,
        }

    return {
        side: {
            _relative(parameter.id, process.id): describe(parameter)
            for parameter in getattr(process, side)
        }
        for side in ("inputs", "outputs")
    }


def _relative(name: str, scope: str) -> str:
    """``…#merge.cwl/input-data`` in scope ``…#merge.cwl`` as ``input-data``."""
    prefix = scope + "/"
    return name[len(prefix) :] if name.startswith(prefix) else _fragment(name)


def _fragment(name: str) -> str:
    """``file:///process.cwl#E`` as ``E``; ``File`` as it is."""
    return name.split("#", 1)[1] if "#" in name else name
