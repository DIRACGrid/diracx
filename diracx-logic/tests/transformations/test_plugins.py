"""Tests for the feeder/packer plugin contracts."""

from __future__ import annotations

from importlib.metadata import EntryPoint
from types import SimpleNamespace

import pytest
from pydantic import NonNegativeInt, PositiveInt, ValidationError

from diracx.core.exceptions import ConfigurationError
from diracx.core.models.transformation import (
    INJECTED,
    ComputeParcel,
    NoMoreFeederInputs,
    PluginArgs,
)
from diracx.logic.transformations import (
    FEEDER_KIND,
    PACKER_KIND,
    FixedSizePackerArgs,
    PluginKind,
    fixed_size_packer,
    load_plugin,
    validate_plugin_args,
)
from diracx.logic.transformations import plugins as plugins_module


class CountArgs(PluginArgs):
    max_count: NonNegativeInt = 0


class GroupArgs(PluginArgs):
    group_size: PositiveInt = 1


class CatalogSettings:
    """Stands in for a settings class an installation provides."""


async def feeder_with_injected(
    *,
    feeder_args: CountArgs,
    feeder_state,
    scouting: bool,
    catalog: CatalogSettings = INJECTED,
):
    yield NoMoreFeederInputs()


async def good_feeder(*, feeder_args: CountArgs, feeder_state, scouting: bool):
    yield NoMoreFeederInputs()


def sync_feeder(*, feeder_args: CountArgs, feeder_state, scouting: bool):
    yield NoMoreFeederInputs()


async def good_packer(
    *,
    packer_args: GroupArgs,
    inputs,
    flush: bool,
    feeder_active: bool,
    input_overview,
):
    async for packer_input in inputs:
        yield ComputeParcel(input_ids=[packer_input.input_id])


async def packer_missing_flush(
    *, packer_args: GroupArgs, inputs, feeder_active: bool, input_overview
):
    yield ComputeParcel(input_ids=[])


async def packer_injecting_flush(
    *,
    packer_args: GroupArgs,
    inputs,
    flush: bool = INJECTED,
    feeder_active: bool,
    input_overview,
):
    yield ComputeParcel(input_ids=[])


async def packer_with_kwargs(*, packer_args: GroupArgs, **kwargs):
    yield ComputeParcel(input_ids=[])


async def packer_with_extra_required(
    *, packer_args: GroupArgs, inputs, flush, feeder_active, input_overview, site
):
    yield ComputeParcel(input_ids=[])


async def packer_with_extra_optional(
    *, packer_args: GroupArgs, inputs, flush, feeder_active, input_overview, site=None
):
    yield ComputeParcel(input_ids=[])


async def packer_positional_or_keyword(
    packer_args: GroupArgs, inputs, flush, feeder_active, input_overview
):
    yield ComputeParcel(input_ids=[])


async def packer_with_var_positional(
    *args, packer_args: GroupArgs, inputs, flush, feeder_active, input_overview
):
    yield ComputeParcel(input_ids=[])


async def packer_positional_only(
    packer_args: GroupArgs, inputs, flush, feeder_active, input_overview, /
):
    yield ComputeParcel(input_ids=[])


async def packer_with_extra_positional(
    extra, /, *, packer_args: GroupArgs, inputs, flush, feeder_active, input_overview
):
    yield ComputeParcel(input_ids=[])


async def packer_untyped_args(
    *, packer_args: dict, inputs, flush, feeder_active, input_overview
):
    yield ComputeParcel(input_ids=[])


async def feeder_with_unresolvable_annotation(
    *,
    feeder_args: CountArgs,
    feeder_state: OnlyImportedForTypeChecking,  # noqa: F821
    scouting: bool,
):
    yield NoMoreFeederInputs()


@pytest.fixture(autouse=True)
def clear_plugin_cache():
    """Each test registers its own plugins, often under the same name."""
    plugins_module._load_plugin.cache_clear()
    yield
    plugins_module._load_plugin.cache_clear()


@pytest.fixture
def register(monkeypatch):
    """Make ``select_from_extension`` return the given plugin for any name."""

    def _register(plugin):
        entry_point = SimpleNamespace(load=lambda: plugin)
        monkeypatch.setattr(
            plugins_module, "select_from_extension", lambda **_: [entry_point]
        )

    return _register


def test_kinds_read_their_contract_from_the_protocol():
    assert FEEDER_KIND.args_param == "feeder_args"
    assert FEEDER_KIND.core_params == {"feeder_state", "scouting"}
    assert PACKER_KIND.args_param == "packer_args"
    assert PACKER_KIND.core_params == {
        "inputs",
        "flush",
        "feeder_active",
        "input_overview",
    }


def test_kind_name_must_match_the_protocol_args_param():
    with pytest.raises(TypeError, match="'hook_args'"):
        PluginKind(name="hook", group=FEEDER_KIND.group, protocol=FEEDER_KIND.protocol)


@pytest.mark.parametrize("kind", [FEEDER_KIND, PACKER_KIND], ids=["feeder", "packer"])
def test_load_unknown_name(kind):
    with pytest.raises(ConfigurationError, match=f"No {kind.name} named"):
        load_plugin(kind, "DoesNotExist")


@pytest.mark.parametrize(
    ("target", "cause"),
    [
        ("no_such_module:feeder", ModuleNotFoundError),
        ("diracx.logic.transformations:no_such_feeder", AttributeError),
    ],
    ids=["missing-module", "missing-attribute"],
)
def test_load_wraps_entry_point_errors(monkeypatch, target, cause):
    """An entry point whose target cannot be imported is a configuration error."""
    entry_point = EntryPoint(name="Broken", value=target, group=FEEDER_KIND.group)
    monkeypatch.setattr(
        plugins_module, "select_from_extension", lambda **_: [entry_point]
    )
    with pytest.raises(ConfigurationError, match="Error loading feeder 'Broken'") as e:
        load_plugin(FEEDER_KIND, "Broken")
    assert isinstance(e.value.__cause__, cause)


def test_load_feeder(register):
    register(good_feeder)
    assert load_plugin(FEEDER_KIND, "Count") == (good_feeder, CountArgs)


def test_load_packer(register):
    register(good_packer)
    assert load_plugin(PACKER_KIND, "Group") == (good_packer, GroupArgs)


def test_load_rejects_sync_generator(register):
    register(sync_feeder)
    with pytest.raises(ConfigurationError, match="async generator function"):
        load_plugin(FEEDER_KIND, "Sync")


def test_load_rejects_missing_core_param(register):
    register(packer_missing_flush)
    with pytest.raises(ConfigurationError, match="flush"):
        load_plugin(PACKER_KIND, "Broken")


def test_load_rejects_injected_core_param(register):
    register(packer_injecting_flush)
    with pytest.raises(ConfigurationError, match="flush as INJECTED"):
        load_plugin(PACKER_KIND, "Injecting")


def test_load_rejects_extra_required_param(register):
    register(packer_with_extra_required)
    with pytest.raises(ConfigurationError, match="site"):
        load_plugin(PACKER_KIND, "Extra")


def test_load_accepts_extra_optional_param(register):
    register(packer_with_extra_optional)
    assert load_plugin(PACKER_KIND, "Optional")[1] is GroupArgs


def test_load_rejects_injected_param_until_supported(register):
    """The tasks running plugins do not resolve INJECTED parameters yet."""
    register(feeder_with_injected)
    with pytest.raises(ConfigurationError, match="catalog, which are not supported"):
        load_plugin(FEEDER_KIND, "Catalog")


def test_load_rejects_unresolvable_annotation(register):
    register(feeder_with_unresolvable_annotation)
    with pytest.raises(ConfigurationError, match="OnlyImportedForTypeChecking"):
        load_plugin(FEEDER_KIND, "Unresolvable")


def test_load_is_cached(monkeypatch):
    loads = []
    entry_point = SimpleNamespace(load=lambda: loads.append(1) or good_feeder)
    monkeypatch.setattr(
        plugins_module, "select_from_extension", lambda **_: [entry_point]
    )
    assert load_plugin(FEEDER_KIND, "Count") == (good_feeder, CountArgs)
    assert validate_plugin_args(FEEDER_KIND, "Count", None) == CountArgs()
    assert len(loads) == 1


def test_load_shipped_fixed_size_packer():
    """Resolves through the real entry point, not a monkeypatched one."""
    assert load_plugin(PACKER_KIND, "FixedSize") == (
        fixed_size_packer,
        FixedSizePackerArgs,
    )
    assert validate_plugin_args(
        PACKER_KIND, "FixedSize", {"group_size": 3}
    ) == FixedSizePackerArgs(group_size=3)


def test_load_accepts_var_keyword(register):
    register(packer_with_kwargs)
    assert load_plugin(PACKER_KIND, "Kwargs")[1] is GroupArgs


@pytest.mark.parametrize(
    ("plugin", "error"),
    [
        (packer_positional_or_keyword, None),
        (packer_with_var_positional, None),
        (packer_positional_only, "positional only"),
        (packer_with_extra_positional, "'extra'"),
    ],
)
def test_load_checks_positional_parameters(register, plugin, error):
    """The core calls plugins with keywords only, so positional parameters matter."""
    register(plugin)
    if error is None:
        assert load_plugin(PACKER_KIND, "Packer")[0] is plugin
    else:
        with pytest.raises(ConfigurationError, match=error):
            load_plugin(PACKER_KIND, "Packer")


def test_load_requires_plugin_args_annotation(register):
    register(packer_untyped_args)
    with pytest.raises(ConfigurationError, match="PluginArgs subclass"):
        load_plugin(PACKER_KIND, "Untyped")


def test_validate_plugin_args(register):
    register(good_feeder)
    assert validate_plugin_args(FEEDER_KIND, "Count", {"max_count": 5}) == CountArgs(
        max_count=5
    )
    assert validate_plugin_args(FEEDER_KIND, "Count", None) == CountArgs()


def test_plugin_args_reject_unknown_keys(register):
    register(good_feeder)
    with pytest.raises(ValidationError, match="maxcount"):
        validate_plugin_args(FEEDER_KIND, "Count", {"maxcount": 5})
