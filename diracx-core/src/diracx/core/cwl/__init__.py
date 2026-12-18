"""Common Workflow Language utilities shared by the client and the services."""

from __future__ import annotations

__all__ = [
    "DIRAC_NAMESPACE",
    "Component",
    "DiracHints",
    "NotSelfContainedError",
    "PolicyViolationError",
    "check_document_size",
    "check_policy",
    "check_self_contained",
    "decompose",
    "dirac_items",
    "entry_identity",
    "format_reference",
    "subgraph",
]

from .hints import DIRAC_NAMESPACE, DiracHints, dirac_items
from .identity import (
    Component,
    NotSelfContainedError,
    check_self_contained,
    decompose,
    entry_identity,
    format_reference,
    subgraph,
)
from .policy import PolicyViolationError, check_document_size, check_policy
