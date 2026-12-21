"""Systems: the parts of DiracX that are switched on or off as a whole.

A system groups the router of the same name and the tasks of the
``diracx.tasks.<name>`` entry point group. Systems are declared in the
``diracx.systems`` entry point group, and switched with
``DIRACX_SYSTEM_<NAME>_ENABLED``. A disabled system's routes are not mounted
and its tasks are neither loaded by the workers nor scheduled, so the
databases they use do not have to be configured.

Only the parts of DiracX which make sense to switch off are declared as
systems; routers and task groups without a system are always enabled.
"""

from __future__ import annotations

__all__ = [
    "RESOURCE_STATUS",
    "TRANSFORMATIONS",
    "System",
    "check_system_requirements",
    "discover_systems",
    "system_env_name",
    "system_name",
]

from dataclasses import dataclass, field
from functools import cache

from .extensions import DiracEntryPoint, select_from_extension


@dataclass(frozen=True, kw_only=True)
class System:
    """Declaration of a system, registered in the ``diracx.systems`` group.

    The name of the system is the name of its entry point.
    """

    enabled_by_default: bool = True
    """Whether the system is enabled when ``DIRACX_SYSTEM_<NAME>_ENABLED`` is unset."""

    requires: frozenset[str] = field(default_factory=frozenset)
    """Systems which must be enabled for this one to be enabled."""


RESOURCE_STATUS = System()
TRANSFORMATIONS = System(enabled_by_default=False)
"""Experimental, so disabled unless asked for."""


def system_name(name: str) -> str:
    """Return the system name for a router or task group name.

    Router names use either ``_`` or ``-`` (``my_pilots``, ``resource-status``)
    while entry point groups use ``_`` (per the PyPA entry-points spec), so
    both are compared as ``-``.

    Args:
        name: Name of a router, of the last part of a task group, or of a
            system.

    Returns:
        The name in lower case, with ``-`` in place of ``_``.
    """
    return name.lower().replace("_", "-")


def system_env_name(name: str) -> str:
    """Return the environment variable which enables a system.

    Args:
        name: Name of the system.

    Returns:
        ``DIRACX_SYSTEM_<NAME>_ENABLED``.
    """
    return f"DIRACX_SYSTEM_{name.upper().replace('-', '_')}_ENABLED"


@cache
def discover_systems() -> dict[str, System]:
    """Find the systems of the installed packages.

    A system is declared in the ``diracx.systems`` group; when DiracX and an
    extension both declare one, the extension's declaration is used.

    Returns:
        The systems by name.
    """
    systems: dict[str, System] = {}
    for entry_point in select_from_extension(group=DiracEntryPoint.SYSTEMS):
        name = system_name(entry_point.name)
        if name not in systems:
            system = entry_point.load()
            if not isinstance(system, System):
                raise TypeError(
                    f"Entry point {entry_point!r} must point to a System, not {system!r}"
                )
            systems[name] = system

    return systems


def check_system_requirements(
    enabled_systems: dict[str, bool], systems: dict[str, System]
) -> None:
    """Check that the systems each enabled system requires are enabled.

    Args:
        enabled_systems: Whether each system is enabled, by name.
        systems: The declared systems, by name.

    Raises:
        ValueError: If an enabled system requires one that is disabled or
            not declared.
    """
    problems = []
    for name, enabled in sorted(enabled_systems.items()):
        if not enabled:
            continue
        for required in sorted(map(system_name, systems.get(name, System()).requires)):
            if required not in systems:
                problems.append(
                    f"{name!r} requires {required!r}, which is not a declared system"
                )
            elif not enabled_systems.get(required, False):
                problems.append(
                    f"{name!r} requires {required!r}: "
                    f"set {system_env_name(required)}=true "
                    f"or {system_env_name(name)}=false"
                )
    if problems:
        raise ValueError("Inconsistent systems: " + "; ".join(problems))
