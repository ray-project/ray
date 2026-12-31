"""Pydantic request/response models for the Ray Sandbox HTTP API (v1).

These models are the API contract: the OpenAPI schema FastAPI generates from
them is what clients (e.g. the Harbor ``ray-sandbox`` environment) are written
against. Changing a field here is a contract change; update the snapshot test
in ``tests/test_http_schemas.py`` deliberately when you do.
"""

import os
from datetime import datetime
from typing import Dict, List, Literal, Optional, Union

from pydantic import (
    BaseModel,
    Field,
    TypeAdapter,
    field_validator,
    model_validator,
)

# Re-exported so the wire contract documents its default in one place; the
# canonical definition (and rationale) lives in the core sandbox config.
# The API defaults to Docker's set so images behave the way they do under
# Docker; the sets are written exactly, so ``capabilities: []`` runs the
# sandbox with no capabilities at all.
from ray.experimental.sandbox.backend.registry import (  # noqa: E402
    BACKEND_NAMES,
    DEFAULT_BACKEND,
)
from ray.experimental.sandbox.config import (  # noqa: E402
    DOCKER_DEFAULT_CAPABILITIES,
    VALID_NETWORK_MODES,
    normalize_cidr_allowlist,
)
from ray.util.annotations import PublicAPI

SandboxStatusName = Literal[
    "pending", "pulling", "starting", "running", "error", "terminated"
]
ExecStatusName = Literal["running", "completed", "timeout", "error"]

_MAX_LABELS = 16
_MAX_LABEL_LENGTH = 256

# Reads a value the way a ``bool`` field does.
_BOOL_ADAPTER = TypeAdapter(bool)


@PublicAPI(stability="alpha")
class ResourceSpec(BaseModel):
    """Resource requests (cluster reservation) and limits (in-sandbox cgroup).

    Requests reserve capacity on the Ray cluster for the actor hosting the
    sandbox; limits cap the sandbox itself via its cgroup. When only a limit
    is given the request defaults to it, so a capped sandbox is also scheduled
    onto capacity that can honor the cap.

    A request alone sets no cgroup cap: a sandbox with ``cpu_request`` but no
    ``cpu_limit`` reserves that much CPU for its actor and may use idle CPU
    beyond it, and the same holds for memory.
    """

    cpu_request: Optional[float] = Field(default=None, gt=0)
    cpu_limit: Optional[float] = Field(default=None, gt=0)
    memory_request_mb: Optional[int] = Field(default=None, gt=0)
    memory_limit_mb: Optional[int] = Field(default=None, gt=0)
    disk_limit_mb: Optional[int] = Field(
        default=None,
        gt=0,
        description=(
            "Size cap of the sandbox's root filesystem overlay, in MiB. "
            "Writes past it fail with ENOSPC."
        ),
    )
    custom: Optional[Dict[str, float]] = Field(
        default=None,
        description=(
            "Custom Ray resources required to schedule the sandbox's hosting "
            'actor, e.g. {"gvisor": 1} to pin sandboxes to runsc-equipped nodes.'
        ),
    )


@PublicAPI(stability="alpha")
class CreateSandboxRequest(BaseModel):
    """Request body for ``POST /api/v1/sandboxes``."""

    image: str = Field(
        min_length=1,
        description=(
            "Container image reference (e.g. 'python:3.12-slim'). Pulled "
            "anonymously from the registry; the image must be public."
        ),
    )
    env: Dict[str, str] = Field(default_factory=dict)
    workdir: Optional[str] = Field(
        default=None,
        description=(
            "Sandbox-level working directory, as an absolute path; also the "
            "default cwd for execs. None uses the image's own WORKDIR, like "
            "Docker."
        ),
    )
    ttl_seconds: Optional[int] = Field(
        default=None,
        ge=1,
        description=(
            "Auto-cleanup TTL. The sandbox and its hosting actor are "
            "terminated this many seconds after creation. null (the default) "
            "applies the server's max_ttl_seconds; explicit values may not "
            "exceed it."
        ),
    )
    network: str = Field(
        default="none",
        description=(
            "runsc network mode; one of "
            f"{', '.join(VALID_NETWORK_MODES)}. The server accepts only its "
            "allowed_network_modes ('none' and 'public' by default) and "
            "answers 403 for the others."
        ),
    )
    dns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Nameserver IPs for a generated /etc/resolv.conf (mirroring "
            "docker --dns). Defaults to public resolvers for network="
            "'public'; overrides the host file for network='host'."
        ),
    )
    cidr_allowlist: Optional[List[str]] = Field(
        default=None,
        description=(
            "Egress allowlist for network='public': only the listed "
            "destinations are reachable, plus UDP/TCP port 53 to the dns "
            "resolvers. An entry is an IPv4/IPv6 address or network, or "
            "'internet' for every public address, optionally with a TCP/UDP "
            "port or port range: 10.0.1.5:8000, 10.0.1.0/24:8000-8010, "
            "[2001:db8::1]:443, internet:443. null means the public internet "
            "only, with internal addresses left out as a best effort; [] "
            "allows nothing but DNS. Instance metadata and the Kubernetes API "
            "service stay closed whatever the list says. Ray doesn't track the "
            "cluster's own nodes, so an entry that covers their addresses "
            "reaches them. "
            "Entries are normalized (10.0.1.5/24 becomes 10.0.1.0/24) and "
            "must be IP literals, not host names."
        ),
    )
    shell: Optional[str] = Field(
        default=None,
        description=(
            "Shell that runs string exec commands (e.g. '/bin/sh' for "
            "images without bash). null uses the sandbox default, /bin/bash."
        ),
    )
    rootless: bool = Field(
        default=True,
        description=(
            "Run gVisor rootless. false needs the server's allow_rootful and "
            "otherwise gets 403."
        ),
    )
    backend: Optional[str] = Field(
        default=None,
        description=(
            "How the sandbox is isolated; one of "
            f"{', '.join(BACKEND_NAMES)}. null uses the server's "
            "default_backend. The server accepts only its allowed_backends "
            f"({DEFAULT_BACKEND!r} by default) and answers 403 for the others."
        ),
    )
    resources: Optional[ResourceSpec] = None
    labels: Dict[str, str] = Field(default_factory=dict)
    capabilities: Optional[List[str]] = Field(
        default=None,
        description=(
            "Linux capabilities granted to the sandbox (the sets are "
            "written exactly). null applies the server default (Docker's "
            "14-capability set); [] runs with no capabilities."
        ),
    )
    image_pull_timeout_seconds: float = Field(default=600.0, gt=0)
    start_timeout_seconds: float = Field(default=60.0, gt=0)
    client_token: Optional[str] = Field(
        default=None,
        min_length=1,
        max_length=128,
        description=(
            "Idempotency token. Creates with the same token resolve to the "
            "same sandbox, so a client that lost a create response can retry "
            "without leaking a duplicate sandbox."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _reject_removed_readonly(cls, data):
        # Earlier versions had a ``readonly`` field, which defaulted to true.
        # readonly=false asked for what every sandbox has now, and is ignored
        # like any other unknown field. readonly=true asked for a restriction
        # that no longer exists; ignoring it would hand the client a sandbox
        # that can write where it was told not to. The value is read the way
        # the field read it, so "false" and 0 still mean false.
        if isinstance(data, dict) and data.get("readonly") is not None:
            readonly = _BOOL_ADAPTER.validate_python(data["readonly"])
        else:
            readonly = False
        if readonly:
            raise ValueError(
                "readonly=true is no longer supported: every sandbox has a "
                "writable root filesystem, private to it and discarded with "
                "it. Remove the readonly field."
            )
        return data

    @field_validator("workdir")
    @classmethod
    def _validate_workdir(cls, workdir: Optional[str]) -> Optional[str]:
        # runsc only rejects a relative path at container start, long after
        # this request was answered with 202.
        if workdir and not workdir.startswith("/"):
            raise ValueError("workdir must be an absolute path")
        return workdir

    @field_validator("backend")
    @classmethod
    def _validate_backend(cls, backend: Optional[str]) -> Optional[str]:
        if backend is not None and backend not in BACKEND_NAMES:
            raise ValueError(f"backend must be one of {BACKEND_NAMES}")
        return backend

    @field_validator("network")
    @classmethod
    def _validate_network(cls, network: str) -> str:
        # Sourced from the core sandbox config so a new Ray mode is accepted
        # here without an API change.
        if network not in VALID_NETWORK_MODES:
            raise ValueError(f"network must be one of {VALID_NETWORK_MODES}")
        return network

    @model_validator(mode="after")
    def _validate_cidr_allowlist(self) -> "CreateSandboxRequest":
        if self.cidr_allowlist is not None:
            if self.network != "public":
                raise ValueError("cidr_allowlist is only valid with network='public'")
            self.cidr_allowlist = normalize_cidr_allowlist(self.cidr_allowlist)
        return self

    @field_validator("labels")
    @classmethod
    def _validate_labels(cls, labels: Dict[str, str]) -> Dict[str, str]:
        if len(labels) > _MAX_LABELS:
            raise ValueError(f"at most {_MAX_LABELS} labels are allowed")
        for key, value in labels.items():
            if not key or len(key) > _MAX_LABEL_LENGTH:
                raise ValueError(f"label keys must be 1-{_MAX_LABEL_LENGTH} characters")
            if len(value) > _MAX_LABEL_LENGTH:
                raise ValueError(
                    f"label values must be at most {_MAX_LABEL_LENGTH} characters"
                )
        return labels


@PublicAPI(stability="alpha")
class SandboxInfo(BaseModel):
    """Sandbox state as reported by ``GET /api/v1/sandboxes/{id}``."""

    sandbox_id: str
    status: SandboxStatusName
    image: str
    created_at: datetime
    ttl_seconds: Optional[int] = None
    expires_at: Optional[datetime] = None
    network: str
    cidr_allowlist: Optional[List[str]] = Field(
        default=None,
        description=(
            "Egress allowlist in force for a network='public' sandbox "
            "(['internet'] unless it was created or updated with another); "
            "null for the other modes."
        ),
    )
    labels: Dict[str, str] = Field(default_factory=dict)
    error: Optional[str] = Field(
        default=None, description="Failure detail when status is 'error'."
    )


@PublicAPI(stability="alpha")
class SandboxList(BaseModel):
    """Response body for ``GET /api/v1/sandboxes``."""

    sandboxes: List[SandboxInfo]


@PublicAPI(stability="alpha")
class StartExecRequest(BaseModel):
    """Request body for ``POST /api/v1/sandboxes/{id}/execs``.

    A string command runs under the sandbox's shell (``/bin/bash`` unless
    the sandbox or this request configures another); a list is executed
    argv-style without a shell.
    """

    command: Union[str, List[str]]
    cwd: Optional[str] = None
    env: Dict[str, str] = Field(default_factory=dict)
    timeout_seconds: Optional[float] = Field(default=None, gt=0)
    shell: Optional[str] = Field(
        default=None,
        description="Override the sandbox's shell for this command only.",
    )
    user: Optional[str] = Field(
        default=None,
        description=(
            "Run as this user: a numeric uid, 'uid:gid', or a name from "
            "the image's /etc/passwd. Default: the image's user."
        ),
    )

    @field_validator("command")
    @classmethod
    def _validate_command(cls, command: Union[str, List[str]]) -> Union[str, List[str]]:
        if isinstance(command, str):
            if not command.strip():
                raise ValueError("command must be non-empty")
        elif not command or not all(isinstance(part, str) for part in command):
            raise ValueError("argv command must be a non-empty list of strings")
        return command


@PublicAPI(stability="alpha")
class ExecStarted(BaseModel):
    """Response body for ``POST /api/v1/sandboxes/{id}/execs``."""

    exec_id: str
    status: ExecStatusName


@PublicAPI(stability="alpha")
class ExecInfo(BaseModel):
    """Exec state as reported by ``GET /api/v1/sandboxes/{id}/execs/{exec_id}``."""

    exec_id: str
    status: ExecStatusName
    exit_code: Optional[int] = None
    stdout: Optional[str] = None
    stderr: Optional[str] = None
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    duration_seconds: Optional[float] = None
    error: Optional[str] = Field(
        default=None, description="Failure detail when status is 'timeout' or 'error'."
    )


@PublicAPI(stability="alpha")
class SandboxAPISettings(BaseModel):
    """Server-side settings, passed as Serve application builder args."""

    namespace: str = Field(
        default="ray_sandbox_api",
        description="Ray namespace holding the detached per-sandbox actors.",
    )
    token_env_var: str = Field(
        default="RAY_SANDBOX_API_TOKEN",
        description=(
            "Environment variable read at app construction for the bearer "
            "token, which the REST app and the gRPC facade both require on "
            "every call. Their Serve builders refuse to build without it, "
            "because Serve's proxies listen on every node's address; the "
            "REST builder accepts allow_unauthenticated instead. Without "
            "it, the facade's CLI serves only loopback addresses."
        ),
    )
    allow_unauthenticated: bool = Field(
        default=False,
        description=(
            "Let the REST app's Serve builder run without the API token, so "
            "it accepts every request. Only for a deployment where nothing "
            "but an authenticating proxy can reach Serve's proxies: other "
            "pods and processes on the cluster's network reach them "
            "directly. The gRPC facade's builder refuses this setting."
        ),
    )
    allowed_network_modes: List[str] = Field(
        default_factory=lambda: ["none", "public"],
        description=(
            "Network modes REST clients may request. 'host' shares the "
            "node's network, loopback, and every Ray port with the sandbox, "
            "and 'sandbox' needs a rootful runsc, so both are opt-in."
        ),
    )
    allow_rootful: bool = Field(
        default=False,
        description=(
            "Let REST clients request rootless=false, which runs runsc as "
            "the worker's real user rather than in a user namespace."
        ),
    )
    default_backend: Optional[str] = Field(
        default=None,
        description=(
            "The backend of a REST sandbox whose request names none, and of "
            "every gRPC facade sandbox, whose clients can't name one. null "
            "(default) leaves it to the RAY_SANDBOX_BACKEND of the worker "
            "that hosts the sandbox, and gVisor without it. Set, it must be "
            "in allowed_backends."
        ),
    )
    allowed_backends: List[str] = Field(
        default_factory=lambda: [DEFAULT_BACKEND],
        description=(
            "Backends REST clients may request. 'cloud-hypervisor' needs "
            "/dev/kvm and a Kata Containers 4.4 install on the worker nodes, so "
            "it's opt-in."
        ),
    )
    num_replicas: int = Field(default=1, ge=1)
    max_output_bytes: int = Field(
        default=10 * 1024 * 1024,
        gt=0,
        description=(
            "Per-stream cap on retained exec stdout/stderr. The sandbox's "
            "host reads the rest and drops it rather than buffering it."
        ),
    )
    max_file_bytes: int = Field(
        default=256 * 1024 * 1024,
        gt=0,
        description=(
            "Cap on the size of a file written or read through the API "
            "(HTTP 413 above it). A read stops once the file passes it."
        ),
    )
    max_ttl_seconds: int = Field(default=7 * 24 * 3600, gt=0)
    max_exec_timeout_seconds: float = Field(default=6 * 3600.0, gt=0)
    max_exec_history: int = Field(
        default=256,
        gt=0,
        description="Completed exec records retained per sandbox.",
    )
    max_exec_history_bytes: Optional[int] = Field(
        default=None,
        gt=0,
        description=(
            "Total bytes of completed exec results, their output or a file "
            "read's content, retained per sandbox. Above it the oldest results "
            "are dropped, but never the one that just finished. A full result "
            "is the larger of max_file_bytes and twice max_output_bytes; the "
            "default holds four (1 GiB with the default caps), and a value "
            "you set must hold one."
        ),
    )
    scheduling_grace_seconds: float = Field(
        default=60.0,
        gt=0,
        description=(
            "How long a request may wait on a sandbox whose hosting actor "
            "has not been scheduled yet before reporting the sandbox as "
            "pending instead of blocking. A cluster that is adding nodes "
            "routinely takes tens of seconds to place an actor; requests "
            "never fail on this budget, they report pending and the client "
            "polls."
        ),
    )
    default_actor_num_cpus: float = Field(
        default=1.0,
        ge=0,
        description="Actor CPU reservation when the request has no cpu_request.",
    )
    default_capabilities: List[str] = Field(
        default_factory=lambda: list(DOCKER_DEFAULT_CAPABILITIES)
    )

    @field_validator("allowed_network_modes")
    @classmethod
    def _validate_allowed_network_modes(cls, modes: List[str]) -> List[str]:
        unknown = [mode for mode in modes if mode not in VALID_NETWORK_MODES]
        if unknown:
            raise ValueError(
                f"allowed_network_modes has unknown modes {unknown}; expected "
                f"a subset of {VALID_NETWORK_MODES}"
            )
        return modes

    @model_validator(mode="after")
    def _validate_backends(self) -> "SandboxAPISettings":
        unknown = [b for b in self.allowed_backends if b not in BACKEND_NAMES]
        if unknown:
            raise ValueError(
                f"allowed_backends has unknown backends {unknown}; expected "
                f"a subset of {BACKEND_NAMES}"
            )
        if (
            self.default_backend is not None
            and self.default_backend not in self.allowed_backends
        ):
            raise ValueError(
                f"default_backend {self.default_backend!r} isn't in "
                f"allowed_backends {self.allowed_backends}"
            )
        return self

    @model_validator(mode="after")
    def _resolve_exec_history_bytes(self) -> "SandboxAPISettings":
        largest = max(self.max_file_bytes, 2 * self.max_output_bytes)
        if self.max_exec_history_bytes is None:
            # Derived from the caps, so raising one keeps room for four
            # full-size results.
            self.max_exec_history_bytes = 4 * largest
        elif self.max_exec_history_bytes < largest:
            # A smaller budget would drop a full-size result as soon as any
            # other result finished, possibly before its client read it.
            raise ValueError(
                f"max_exec_history_bytes ({self.max_exec_history_bytes}) must "
                f"hold one full result, {largest} bytes: the larger of "
                "max_file_bytes and twice max_output_bytes"
            )
        return self


def _require_token_env(settings: SandboxAPISettings) -> None:
    """Refuse to serve without the API token in this process's environment.

    An app serves every call unchecked without one, and Serve's proxies
    listen on every node's address, which other pods and processes on the
    cluster's network can reach.

    Args:
        settings: The app's settings; ``token_env_var`` names the variable.

    Raises:
        ValueError: If the variable is unset or empty.
    """
    if not os.environ.get(settings.token_env_var):
        raise ValueError(
            f"set {settings.token_env_var} to the API token that clients must "
            "present: Serve's proxies listen on every node's address, which "
            "other pods and processes on the cluster's network can reach"
        )
