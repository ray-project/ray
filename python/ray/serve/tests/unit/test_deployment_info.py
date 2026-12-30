from copy import deepcopy
from typing import Optional
from unittest.mock import patch

import pytest

from ray.serve._private.common import TargetCapacityDirection
from ray.serve._private.config import DeploymentConfig, ReplicaConfig
from ray.serve._private.deployment_info import DeploymentInfo


@patch("ray.serve._private.deployment_info.ray.get_runtime_context")
@pytest.mark.parametrize("target_capacity", [0, 25.809, 73, 100.0, None])
@pytest.mark.parametrize(
    "target_capacity_direction",
    [TargetCapacityDirection.UP, TargetCapacityDirection.DOWN, None],
)
def test_deployment_info_serialization(
    mock_runtime_context,
    target_capacity: Optional[float],
    target_capacity_direction: Optional[TargetCapacityDirection],
):
    """Checks that deploymet infos can be serialized without losing data."""
    # Mock out the runtime_context call, so Ray doesn't start.
    class MockRuntimeContext:
        def get_job_id(self) -> str:
            return ""

    mock_runtime_context.return_value = MockRuntimeContext()

    def compare_replica_configs(config1: ReplicaConfig, config2: ReplicaConfig):
        """Check whether two replica configs contain the same data."""

        assert config1.serialized_deployment_def == config2.serialized_deployment_def
        assert config1.serialized_init_args == config2.serialized_init_args
        assert config1.serialized_init_kwargs == config2.serialized_init_kwargs
        assert config1.ray_actor_options == config2.ray_actor_options
        assert config1.placement_group_bundles == config2.placement_group_bundles
        assert config1.placement_group_strategy == config2.placement_group_strategy
        assert config1.max_replicas_per_node == config2.max_replicas_per_node

    def compare_deployment_info(info1: DeploymentInfo, info2: DeploymentInfo):
        """Checks that two deployment infos contain the same data.

        Does not compare job_ids because those are mocked out to avoid starting
        Ray
        """

        assert info1.version == info2.version
        assert info1.deployment_config == info2.deployment_config
        compare_replica_configs(info1.replica_config, info2.replica_config)
        assert info1.start_time_ms == info2.start_time_ms
        assert info1.target_capacity == info2.target_capacity
        assert info1.target_capacity_direction == info2.target_capacity_direction

    deployment_info_args = dict(
        version="123",
        deployment_config=DeploymentConfig(num_replicas=1),
        replica_config=ReplicaConfig.create(lambda x: x),
        start_time_ms=0,
        deployer_job_id="",
    )

    # Check that serialization works correctly when the DeploymentInfo is
    # initialized with the target_capacity info directly.
    info = DeploymentInfo(
        target_capacity=target_capacity,
        target_capacity_direction=target_capacity_direction,
        **deployment_info_args
    )
    serialized_info = info.to_proto()
    reconstructed_info = DeploymentInfo.from_proto(serialized_info)
    compare_deployment_info(reconstructed_info, info)

    # Check that serialization works correctly when the DeploymentInfo's
    # target_capacity has been set using set_target_capacity().
    info = DeploymentInfo(**deployment_info_args)
    info.set_target_capacity(
        new_target_capacity=target_capacity,
        new_target_capacity_direction=target_capacity_direction,
    )
    serialized_info = info.to_proto()
    reconstructed_info = DeploymentInfo.from_proto(serialized_info)
    compare_deployment_info(reconstructed_info, info)


PLACEMENT_GROUP = {
    "placement_group_bundles": [{"CPU": 1}, {"CPU": 1}],
    "placement_group_strategy": "PACK",
    "placement_group_bundle_label_selector": [{"region": "a"}],
    "placement_group_fallback_strategy": [{"bundles": [{"CPU": 1}]}],
}


@patch("ray.serve._private.deployment_info.ray.get_runtime_context")
@pytest.mark.parametrize(
    "options,change",
    [
        ({}, {"ray_actor_options": {"num_cpus": 0}}),
        ({}, {"max_replicas_per_node": 1}),
        ({"max_replicas_per_node": 1}, {"max_replicas_per_node": 2}),
        ({"max_replicas_per_node": 1}, {"max_replicas_per_node": None}),
        ({}, PLACEMENT_GROUP),
        (PLACEMENT_GROUP, {"placement_group_bundles": [{"CPU": 1}, {"CPU": 2}]}),
        (PLACEMENT_GROUP, {"placement_group_strategy": "SPREAD"}),
        (PLACEMENT_GROUP, {"placement_group_strategy": None}),
        (
            PLACEMENT_GROUP,
            {"placement_group_bundle_label_selector": [{"region": "b"}]},
        ),
        (PLACEMENT_GROUP, {"placement_group_fallback_strategy": None}),
    ],
)
def test_config_changed_replica_config(mock_runtime_context, options, change):
    """Changed replica options are detected; copies of the same options are not."""

    def make_info(**replica_options):
        return DeploymentInfo(
            version="1",
            deployment_config=DeploymentConfig(),
            replica_config=ReplicaConfig.create("import.path", **replica_options),
            start_time_ms=0,
            deployer_job_id="",
        )

    info = make_info(**deepcopy(options))
    reconstructed_info = DeploymentInfo.from_proto(info.to_proto())
    for same_info in [
        make_info(**deepcopy(options)),
        deepcopy(info),
        reconstructed_info,
        DeploymentInfo.from_proto(reconstructed_info.to_proto()),
    ]:
        assert not info.config_changed(same_info)
        assert not same_info.config_changed(info)

    new_info = make_info(**deepcopy({**options, **change}))
    assert info.config_changed(new_info)
    assert new_info.config_changed(info)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-s", __file__]))
