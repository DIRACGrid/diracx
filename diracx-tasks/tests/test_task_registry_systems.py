"""The tasks of a disabled system are not loaded."""

from __future__ import annotations

from diracx.tasks.plumbing.factory import load_task_registry

TASK = "transformations:DummyComputeBackendTask"


def test_disabled_system_tasks_not_loaded(monkeypatch):
    monkeypatch.delenv("DIRACX_SYSTEM_TRANSFORMATIONS_ENABLED", raising=False)
    registry = load_task_registry()
    assert not any(name.startswith("transformations:") for name in registry)
    assert "jobs:CleanSandboxStoreTask" in registry

    assert TASK in load_task_registry(include_disabled=True)


def test_enabled_system_tasks_loaded(monkeypatch):
    monkeypatch.setenv("DIRACX_SYSTEM_TRANSFORMATIONS_ENABLED", "true")
    assert TASK in load_task_registry()
