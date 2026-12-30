from typing import Any, Dict, Optional

import ray
from ray.serve._private.common import TargetCapacityDirection
from ray.serve._private.config import DeploymentConfig, ReplicaConfig
from ray.serve.generated.serve_pb2 import (
    DeploymentInfo as DeploymentInfoProto,
    TargetCapacityDirection as TargetCapacityDirectionProto,
)


class DeploymentInfo:
    def __init__(
        self,
        deployment_config: DeploymentConfig,
        replica_config: ReplicaConfig,
        start_time_ms: int,
        deployer_job_id: str,
        actor_name: Optional[str] = None,
        version: Optional[str] = None,
        end_time_ms: Optional[int] = None,
        route_prefix: Optional[str] = None,
        ingress: bool = False,
        ingress_request_router: bool = False,
        target_capacity: Optional[float] = None,
        target_capacity_direction: Optional[TargetCapacityDirection] = None,
        router_application: bool = False,
        router_application_target: bool = False,
        router_route_timeout_s: Optional[float] = None,
    ):
        self.deployment_config = deployment_config
        self.replica_config = replica_config
        # The time when .deploy() was first called for this deployment.
        self.start_time_ms = start_time_ms
        self.actor_name = actor_name
        self.version = version
        self.deployer_job_id = deployer_job_id
        # The time when this deployment was deleted.
        self.end_time_ms = end_time_ms

        # ephermal state
        self._cached_actor_def = None

        self.route_prefix = route_prefix
        self.ingress = ingress
        self.ingress_request_router = ingress_request_router
        self.router_application = router_application
        self.router_application_target = router_application_target
        self.router_route_timeout_s = router_route_timeout_s

        self.target_capacity = target_capacity
        self.target_capacity_direction = target_capacity_direction

    def __getstate__(self) -> Dict[Any, Any]:
        clean_dict = self.__dict__.copy()
        del clean_dict["_cached_actor_def"]
        return clean_dict

    def __setstate__(self, d: Dict[Any, Any]) -> None:
        d.setdefault("router_application", False)
        d.setdefault("router_application_target", False)
        d.setdefault("router_route_timeout_s", None)
        self.__dict__ = d
        self._cached_actor_def = None

    def update(
        self,
        deployment_config: Optional[DeploymentConfig] = None,
        replica_config: Optional[ReplicaConfig] = None,
        version: Optional[str] = None,
        route_prefix: Optional[str] = None,
    ) -> "DeploymentInfo":
        return DeploymentInfo(
            deployment_config=deployment_config or self.deployment_config,
            replica_config=replica_config or self.replica_config,
            start_time_ms=self.start_time_ms,
            deployer_job_id=self.deployer_job_id,
            actor_name=self.actor_name,
            version=version or self.version,
            end_time_ms=self.end_time_ms,
            route_prefix=route_prefix or self.route_prefix,
            ingress=self.ingress,
            ingress_request_router=self.ingress_request_router,
            target_capacity=self.target_capacity,
            target_capacity_direction=self.target_capacity_direction,
            router_application=self.router_application,
            router_application_target=self.router_application_target,
            router_route_timeout_s=self.router_route_timeout_s,
        )

    def set_target_capacity(
        self,
        new_target_capacity: Optional[float],
        new_target_capacity_direction: Optional[TargetCapacityDirection],
    ):
        self.target_capacity = new_target_capacity
        self.target_capacity_direction = new_target_capacity_direction

    def config_changed(self, other) -> bool:
        """Whether applying `other` over this info needs a deployment update.

        This runs in every control loop, so it must be False for equal options.
        """
        return (
            self.deployment_config != other.deployment_config
            or any(
                getattr(self.replica_config, option)
                != getattr(other.replica_config, option)
                for option in [
                    "ray_actor_options",
                    "placement_group_bundles",
                    "placement_group_strategy",
                    "placement_group_bundle_label_selector",
                    "placement_group_fallback_strategy",
                    "max_replicas_per_node",
                ]
            )
            or other.version is None
            or self.version != other.version
        )

    @property
    def actor_def(self):
        if self._cached_actor_def is None:
            assert self.actor_name is not None

            # Break circular import :(.
            from ray.serve._private.replica import ReplicaActor

            # Dynamically create a new class with custom name here so Ray picks it up
            # correctly in actor metadata table and observability stack.
            self._cached_actor_def = ray.remote(
                type(
                    self.actor_name,
                    (ReplicaActor,),
                    dict(ReplicaActor.__dict__),
                )
            )

        return self._cached_actor_def

    @classmethod
    def from_proto(cls, proto: DeploymentInfoProto):
        deployment_config = (
            DeploymentConfig.from_proto(proto.deployment_config)
            if proto.deployment_config
            else None
        )

        target_capacity = proto.target_capacity if proto.target_capacity != -1 else None

        target_capacity_direction = TargetCapacityDirectionProto.Name(
            proto.target_capacity_direction
        )
        if target_capacity_direction == "UNSET":
            target_capacity_direction = None
        else:
            target_capacity_direction = TargetCapacityDirection(
                target_capacity_direction
            )

        data = {
            "deployment_config": deployment_config,
            "replica_config": ReplicaConfig.from_proto(
                proto.replica_config,
                deployment_config.needs_pickle() if deployment_config else True,
            ),
            "start_time_ms": proto.start_time_ms,
            "actor_name": proto.actor_name if proto.actor_name != "" else None,
            "version": proto.version if proto.version != "" else None,
            "end_time_ms": proto.end_time_ms if proto.end_time_ms != 0 else None,
            "deployer_job_id": ray.get_runtime_context().get_job_id(),
            "target_capacity": target_capacity,
            "target_capacity_direction": target_capacity_direction,
            "ingress_request_router": proto.ingress_request_router,
            "router_application": proto.router_application,
            "router_application_target": proto.router_application_target,
            "router_route_timeout_s": (
                proto.router_route_timeout_s
                if proto.HasField("router_route_timeout_s")
                else None
            ),
        }

        return cls(**data)

    def to_proto(self):
        data: Dict[str, Any] = {
            "start_time_ms": self.start_time_ms,
            "actor_name": self.actor_name,
            "version": self.version,
            "end_time_ms": self.end_time_ms,
        }
        if self.deployment_config:
            data["deployment_config"] = self.deployment_config.to_proto()
        if self.replica_config:
            data["replica_config"] = self.replica_config.to_proto()
        if self.target_capacity is None:
            data["target_capacity"] = -1
        else:
            data["target_capacity"] = self.target_capacity
        if self.target_capacity_direction is None:
            data["target_capacity_direction"] = TargetCapacityDirectionProto.UNSET
        else:
            data["target_capacity_direction"] = self.target_capacity_direction.name
        data["ingress_request_router"] = self.ingress_request_router
        data["router_application"] = self.router_application
        data["router_application_target"] = self.router_application_target
        if self.router_route_timeout_s is not None:
            data["router_route_timeout_s"] = self.router_route_timeout_s
        return DeploymentInfoProto(**data)

    def to_dict(self):
        # only use for logging purposes
        return {
            "deployment_config": (
                self.deployment_config.to_dict() if self.deployment_config else None
            ),
            "replica_config": (
                self.replica_config.to_dict() if self.replica_config else None
            ),
            "start_time_ms": self.start_time_ms,
            "actor_name": self.actor_name,
            "version": self.version,
            "end_time_ms": self.end_time_ms,
        }
