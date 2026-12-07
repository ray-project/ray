from ray.serve.exceptions import DeploymentUnavailableError


class DeploymentIsBeingDeletedError(Exception):
    """Raised when an operation is attempted on a deployment that is being deleted."""

    pass


class ExternalScalerDisabledError(Exception):
    """Raised when the external scaling API is used but external_scaler_enabled is False."""

    pass


class DeploymentUnhealthyError(DeploymentUnavailableError):
    """Raised by `choose_replica(_wait_while_unhealthy=False)` when the deployment is
    unhealthy and has no running replicas."""

    @property
    def message(self) -> str:
        return f"{self._deployment_id} is unhealthy and has no running replicas."
