"""Exception types raised by DiracX core components."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any
from uuid import UUID

__all__ = [
    "AuthorizationError",
    "DiracError",
    "DocumentUpsertError",
    "IAMClientError",
    "IAMServerError",
    "IncompatibleProcessError",
    "InputStatusConflictError",
    "InvalidCredentialsError",
    "InvalidFeederStateError",
    "InvalidParcelTransitionError",
    "InvalidQueryError",
    "InvalidWorkgraphError",
    "InvalidWorkgraphTransitionError",
    "NotReadyError",
    "PendingAuthorizationError",
    "PilotAlreadyAssociatedWithJobError",
    "PilotAlreadyExistsError",
    "PilotNotFoundError",
    "ProcessNotFoundError",
    "ProcessReplacementError",
    "ProcessReplacementForbiddenError",
    "SandboxAlreadyAssignedError",
    "SandboxAlreadyInsertedError",
    "SandboxNotFoundError",
    "TokenNotFoundError",
    "TransformationNotFoundError",
    "TransformationNotPausedError",
    "WorkgraphNotFoundError",
]


class DiracError(RuntimeError):
    """Base exception for errors raised by DiracX.

    Attributes:
        detail: Human-readable details about the error.
    """

    def __init__(self, detail: str = "Unknown"):
        self.detail = detail
        super().__init__(detail)


class AuthorizationError(DiracError):
    """Base exception for authorization failures."""


class PendingAuthorizationError(AuthorizationError):
    """Used to signal the device flow the authentication is still ongoing."""


class IAMServerError(DiracError):
    """Used whenever we encounter a server problem with the IAM server."""


class IAMClientError(DiracError):
    """Used whenever we encounter a client problem with the IAM server."""


class InvalidCredentialsError(DiracError):
    """Used whenever the credentials are invalid."""


class ConfigurationError(DiracError):
    """Used whenever we encounter a problem with the configuration."""


class BadConfigurationVersionError(ConfigurationError):
    """The requested version is not known."""


class InvalidQueryError(DiracError):
    """It was not possible to build a valid database query from the given input."""


class DocumentUpsertError(DiracError):
    """The backend rejected a document upsert, e.g. because it cannot be indexed."""


class TokenNotFoundError(DiracError):
    """Raised when a token cannot be found.

    Attributes:
        jti: Identifier of the missing token.
    """

    def __init__(self, jti: str, detail: str = ""):
        self.jti: str = jti
        super().__init__(f"Token {jti} not found" + (f" ({detail})" if detail else ""))


class JobNotFoundError(DiracError):
    """Raised when a job cannot be found.

    Attributes:
        job_id: Identifier of the missing job.
    """

    def __init__(self, job_id: int, detail: str = ""):
        self.job_id: int = job_id
        super().__init__(f"Job {job_id} not found" + (f" ({detail})" if detail else ""))


class SandboxNotFoundError(DiracError):
    """Raised when a sandbox cannot be found.

    Attributes:
        pfn: Physical file name of the missing sandbox.
        se_name: Storage element containing the sandbox.
    """

    def __init__(self, pfn: str, se_name: str, detail: str = ""):
        self.pfn: str = pfn
        self.se_name: str = se_name
        super().__init__(
            f"Sandbox with {pfn} and {se_name} not found"
            + (f" ({detail})" if detail else "")
        )


class ResourceNotFoundError(DiracError):
    """Raised when a named resource cannot be found.

    Attributes:
        name: Name of the missing resource.
    """

    def __init__(self, name: str, detail: str | None = None):
        self.name: str = name
        super().__init__(f"{name} not found" + (f" ({detail})" if detail else ""))


class SandboxAlreadyAssignedError(DiracError):
    """Raised when a sandbox is already assigned.

    Attributes:
        pfn: Physical file name of the sandbox.
        se_name: Storage element to which the sandbox is assigned.
    """

    def __init__(self, pfn: str, se_name: str, detail: str = ""):
        self.pfn: str = pfn
        self.se_name: str = se_name
        super().__init__(
            f"Sandbox with {pfn} and {se_name} already assigned"
            + (f" ({detail})" if detail else "")
        )


class SandboxAlreadyInsertedError(DiracError):
    """Raised when a sandbox is already inserted.

    Attributes:
        pfn: Physical file name of the sandbox.
        se_name: Storage element containing the sandbox.
    """

    def __init__(self, pfn: str, se_name: str, detail: str = ""):
        self.pfn: str = pfn
        self.se_name: str = se_name
        super().__init__(
            f"Sandbox with {pfn} and {se_name} already inserted"
            + (f" ({detail})" if detail else "")
        )


class JobError(DiracError):
    """Base exception for errors concerning a job.

    Attributes:
        job_id: Identifier of the affected job.
    """

    def __init__(self, job_id, detail: str = ""):
        self.job_id: int = job_id
        super().__init__(
            f"Error concerning job {job_id}" + (f" ({detail})" if detail else "")
        )


class NotReadyError(DiracError):
    """Tried to access a value which is asynchronously loaded but not yet available."""


class PilotNotFoundError(DiracError):
    """At least one pilot is not found."""


class PilotAlreadyExistsError(DiracError):
    """At least one pilot already exists, we avoid collisions."""


class PilotAlreadyAssociatedWithJobError(DiracError):
    """We can't associate a pilot with the same job twice."""


class TransformationNotFoundError(DiracError):
    """Raised when a transformation cannot be found.

    Attributes:
        transformation_id: Identifier of the missing transformation.
    """

    def __init__(self, transformation_id: UUID, detail: str = ""):
        self.transformation_id = transformation_id
        super().__init__(
            f"Transformation {transformation_id} not found"
            + (f" ({detail})" if detail else "")
        )


class WorkgraphNotFoundError(DiracError):
    """Raised when a workgraph cannot be found.

    Attributes:
        workgraph_id: Identifier of the missing workgraph.
    """

    def __init__(self, workgraph_id: UUID):
        self.workgraph_id = workgraph_id
        super().__init__(f"Workgraph {workgraph_id} not found")


class InputStatusConflictError(DiracError):
    """Raised when transformation inputs are not in the status a change expects.

    Attributes:
        transformation_id: Transformation the inputs belong to.
    """

    def __init__(self, transformation_id: UUID, detail: str = ""):
        self.transformation_id = transformation_id
        super().__init__(
            f"Inputs of transformation {transformation_id} changed status"
            + (f" ({detail})" if detail else "")
        )


class InvalidFeederStateError(DiracError):
    """A stored feeder bookmark that the feeder cannot read (DX-ADR-006).

    Feeders raise it when ``FeederState`` is not in the shape they store.

    Attributes:
        feeder_state: The bookmark as stored.
    """

    def __init__(self, feeder_state: Mapping[str, Any], detail: str = ""):
        self.feeder_state = feeder_state
        super().__init__(
            f"Unexpected feeder state {dict(feeder_state)!r}"
            + (f" ({detail})" if detail else "")
        )


class InvalidParcelTransitionError(DiracError):
    """A parcel status change that the state machine of DX-ADR-005 forbids.

    Attributes:
        from_status: Status the parcels were to leave.
        to_status: Status the parcels were to enter.
    """

    def __init__(self, from_status: str, to_status: str, detail: str = ""):
        self.from_status = from_status
        self.to_status = to_status
        super().__init__(
            f"Parcels cannot move from {from_status} to {to_status}"
            + (f" ({detail})" if detail else "")
        )


class ProcessNotFoundError(DiracError):
    """Raised when a CWL process is not in the process store (DX-ADR-004).

    Attributes:
        process_id: Identity of the missing process.
    """

    def __init__(self, process_id: bytes):
        self.process_id = process_id
        super().__init__(f"Process {process_id.hex()} not found")


class ProcessReplacementError(DiracError):
    """An operator's replacement of a transformation's process was refused."""


class ProcessReplacementForbiddenError(ProcessReplacementError):
    """The caller may not change what a transformation runs."""


class TransformationNotPausedError(ProcessReplacementError):
    """A transformation's process can only be replaced while it is paused."""


class IncompatibleProcessError(ProcessReplacementError):
    """A replacement does not take and produce what the process it replaces did."""


class InvalidWorkgraphError(DiracError):
    """A submitted workgraph document that cannot be compiled (DX-ADR-007).

    Attributes:
        errors: One message per problem found, each naming where it is.
    """

    def __init__(self, errors: list[str]):
        self.errors = errors
        super().__init__("Invalid workgraph: " + "; ".join(errors))


class InvalidWorkgraphTransitionError(DiracError):
    """A workgraph status change that the state machine of DX-ADR-005 forbids.

    Attributes:
        from_status: Status the workgraph is in.
        to_status: Status it was to enter.
    """

    def __init__(self, from_status: str, to_status: str, detail: str = ""):
        self.from_status = from_status
        self.to_status = to_status
        super().__init__(
            f"Workgraph cannot move from {from_status} to {to_status}"
            + (f" ({detail})" if detail else "")
        )
