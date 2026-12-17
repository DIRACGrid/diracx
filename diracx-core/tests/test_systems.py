from __future__ import annotations

import pytest

from diracx.core.settings import FactorySettings
from diracx.core.systems import (
    System,
    check_system_requirements,
    discover_systems,
    system_env_name,
    system_name,
)


def test_names():
    assert system_name("my_pilots") == system_name("my-pilots") == "my-pilots"
    assert system_env_name("resource-status") == (
        "DIRACX_SYSTEM_RESOURCE_STATUS_ENABLED"
    )


def test_declared_systems():
    systems = discover_systems()
    assert systems["resource-status"].enabled_by_default
    assert not systems["transformations"].enabled_by_default
    # Routers and task groups which cannot be switched off are not systems
    assert "jobs" not in systems
    assert ".well-known" not in systems


def test_defaults(monkeypatch):
    monkeypatch.delenv("DIRACX_SYSTEM_RESOURCE_STATUS_ENABLED", raising=False)
    monkeypatch.delenv("DIRACX_SYSTEM_TRANSFORMATIONS_ENABLED", raising=False)
    enabled_systems = FactorySettings().enabled_systems
    assert enabled_systems["resource-status"] is True
    assert enabled_systems["transformations"] is False


def test_environment(monkeypatch):
    monkeypatch.setenv("DIRACX_SYSTEM_RESOURCE_STATUS_ENABLED", "false")
    monkeypatch.setenv("DIRACX_SYSTEM_TRANSFORMATIONS_ENABLED", "true")
    enabled_systems = FactorySettings().enabled_systems
    assert enabled_systems["resource-status"] is False
    assert enabled_systems["transformations"] is True


def test_explicit_values_take_precedence(monkeypatch):
    monkeypatch.setenv("DIRACX_SYSTEM_RESOURCE_STATUS_ENABLED", "false")
    settings = FactorySettings(enabled_systems={"resource_status": True})
    assert settings.enabled_systems["resource-status"] is True


def test_requirements():
    systems = {
        "a": System(requires=frozenset({"b"})),
        "b": System(),
        "c": System(requires=frozenset({"missing"})),
    }
    check_system_requirements({"a": True, "b": True, "c": False}, systems)
    # A disabled system may require a disabled one
    check_system_requirements({"a": False, "b": False, "c": False}, systems)

    with pytest.raises(ValueError, match="DIRACX_SYSTEM_B_ENABLED=true"):
        check_system_requirements({"a": True, "b": False, "c": False}, systems)
    with pytest.raises(ValueError, match="'missing', which is not a declared system"):
        check_system_requirements({"a": False, "b": False, "c": True}, systems)
