"""Business logic of the Transformation System (DX-ADR-002 to DX-ADR-009)."""

from __future__ import annotations

__all__ = [
    "FEEDER_KIND",
    "PACKER_KIND",
    "CompiledWorkgraph",
    "FixedSizePackerArgs",
    "IntegerFeederArgs",
    "InvalidProcessError",
    "PluginKind",
    "ProcessReplacement",
    "StoredProcess",
    "check_submission",
    "compile_workgraph",
    "complete_on_dummy_backend",
    "feed_transformation",
    "fixed_size_packer",
    "integer_feeder",
    "list_feedable_transformation_ids",
    "list_packable_transformation_ids",
    "load_plugin",
    "load_process",
    "pack_transformation",
    "replace_transformation_process",
    "set_parcel_status",
    "start_workgraph",
    "store_process",
    "submit_to_dummy_backend",
    "submit_workgraph",
    "validate_plugin_args",
]

from .dummy_compute_backend import (
    complete_on_dummy_backend,
    submit_to_dummy_backend,
)
from .feeders import IntegerFeederArgs, integer_feeder
from .feeding import feed_transformation, list_feedable_transformation_ids
from .packers import FixedSizePackerArgs, fixed_size_packer
from .packing import list_packable_transformation_ids, pack_transformation
from .parcels import set_parcel_status
from .plugins import (
    FEEDER_KIND,
    PACKER_KIND,
    PluginKind,
    load_plugin,
    validate_plugin_args,
)
from .processes import StoredProcess, check_submission, load_process, store_process
from .replacement import ProcessReplacement, replace_transformation_process
from .validation import InvalidProcessError
from .workgraphs import (
    CompiledWorkgraph,
    compile_workgraph,
    start_workgraph,
    submit_workgraph,
)
