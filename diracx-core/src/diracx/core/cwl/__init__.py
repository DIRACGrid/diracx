"""Common Workflow Language utilities shared by the client and the services."""

from __future__ import annotations

__all__ = [
    "MAX_JSON_DEPTH",
    "Component",
    "NotSelfContainedError",
    "PolicyViolationError",
    "check_document_size",
    "check_policy",
    "check_self_contained",
    "decompose",
    "entry_identity",
    "format_reference",
    "json_depth",
    "subgraph",
]

from .identity import (
    MAX_JSON_DEPTH,
    Component,
    NotSelfContainedError,
    check_self_contained,
    decompose,
    entry_identity,
    format_reference,
    json_depth,
    subgraph,
)
from .policy import PolicyViolationError, check_document_size, check_policy
