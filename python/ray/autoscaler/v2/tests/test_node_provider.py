import copy
import logging
import os
import sys
import time
import unittest

# coding: utf-8
# coding: utf-8
from collections import defaultdict
from typing import Any, Callable, Dict, List, Optional, Union
from unittest import mock
from unittest.mock import MagicMock

import pytest  # noqa
import requests

import ray
from ray._common.test_utils import wait_for_condition
from ray._private.test_utils import get_test_config_path
from ray.autoscaler._private.constants import (
    AUTOSCALER_MAX_CONCURRENT_LAUNCHES,
    AUTOSCALER_MAX_LAUNCH_BATCH,
)
from ray.autoscaler._private.fake_multi_node.node_provider import FakeMultiNodeProvider
from ray.autoscaler._private.kuberay.node_provider import IKubernetesHttpApiClient
from ray.autoscaler.v2.instance_manager.cloud_providers.kuberay.cloud_provider import (
    IDLE_SUSPEND_KEY,
    IDLE_TERMINATION_CLEANUP_FINALIZER,
    IDLE_TERMINATION_OPTIONS_KEY,
    KUBERAY_LABEL_KEY_REPLICA_NAME,
    KubeRayProvider,
)
from ray.autoscaler.v2.instance_manager.config import (
    AutoscalingConfig,
    FileConfigReader,
)
from ray.autoscaler.v2.instance_manager.node_provider import (
    CloudInstance,
    ICloudInstanceProvider,
    LaunchNodeError,
    NodeProviderAdapter,
    ReconcileStepContext,
    TerminateNodeError,
    logger,
)
from ray.autoscaler.v2.instance_manager.subscribers.cloud_instance_updater import (
    CloudInstanceUpdater,
)
from ray.core.generated.instance_manager_pb2 import (
    Instance,
    InstanceUpdateEvent,
    NodeKind,
)
from ray.tests.autoscaler_test_utils import MockProvider
from ray.tests.kuberay.test_autoscaling_config import get_basic_ray_cr
from ray.tests.kuberay.test_kuberay_node_provider import _get_test_yaml

logger.setLevel(logging.DEBUG)


class CloudInstanceProviderTesterBase(ICloudInstanceProvider):
    def __init__(
        self,
        inner_provider: ICloudInstanceProvider,
        config: AutoscalingConfig,
    ):
        self.inner_provider = inner_provider
        self.config = config

    def __del__(self):
        self.shutdown()

    def shutdown(self):
        pass

    def launch(self, request_id, shape):
        self.inner_provider.launch(shape=shape, request_id=request_id)

    def terminate(self, request_id, ids):
        self.inner_provider.terminate(ids=ids, request_id=request_id)

    def poll_errors(self):
        return self.inner_provider.poll_errors()

    def get_non_terminated(self):
        return self.inner_provider.get_non_terminated()

    ############################
    # Test mock methods
    ############################
    def _add_creation_error(self, e: Exception):
        raise NotImplementedError("Subclass should implement it")

    def _add_termination_errors(self, e: Exception):
        raise NotImplementedError("Subclass should implement it")


class FakeMultiNodeProviderTester(CloudInstanceProviderTesterBase):
    def __init__(self, **kwargs):
        self.config_reader = FileConfigReader(
            get_test_config_path("test_ray_complex.yaml"), skip_content_hash=True
        )
        self.config = self.config_reader.get_cached_autoscaling_config()
        self.ray_session = None

        os.environ["RAY_FAKE_CLUSTER"] = "1"
        provider_config = self.config.get_provider_config()
        # This is a bit hacky but we need a fake head node.
        self.ray_session = ray.init()
        provider_config["gcs_address"] = self.ray_session.address_info["gcs_address"]
        provider_config["head_node_id"] = self.ray_session.address_info["node_id"]
        provider_config["launch_multiple"] = True
        self.base_provider = FakeMultiNodeProvider(
            provider_config,
            cluster_name="test",
        )

        provider = NodeProviderAdapter(
            self.base_provider,
            self.config_reader,
        )
        super().__init__(provider, self.config)

    def get_non_terminated(self):
        nodes = self.inner_provider.get_non_terminated()
        nodes.pop(self.ray_session.address_info["node_id"], None)
        return nodes

    def shutdown(self):
        ray.shutdown()

    def _add_creation_error(self, e: Exception):
        self.base_provider._test_set_creation_error(e)

    def _add_termination_errors(self, e: Exception):
        self.base_provider._test_add_termination_errors(e)


class MockProviderTester(CloudInstanceProviderTesterBase):
    def __init__(self, **kwargs):
        self.config_reader = FileConfigReader(
            get_test_config_path("test_ray_complex.yaml"), skip_content_hash=True
        )
        self.config = self.config_reader.get_cached_autoscaling_config()
        self.base_provider = MockProvider()
        provider = NodeProviderAdapter(
            self.base_provider,
            self.config_reader,
        )
        super().__init__(provider, self.config)

    def _add_creation_error(self, e: Exception):
        self.base_provider.creation_error = e

    def _add_termination_errors(self, e: Exception):
        self.base_provider.termination_errors = e


class MagicMockProviderTester(CloudInstanceProviderTesterBase):
    def __init__(
        self,
        max_concurrent_launches=AUTOSCALER_MAX_CONCURRENT_LAUNCHES,
        max_launch_batch_per_type=AUTOSCALER_MAX_LAUNCH_BATCH,
        **kwargs,
    ):
        self.config_reader = FileConfigReader(
            get_test_config_path("test_ray_complex.yaml"), skip_content_hash=True
        )
        self.config = self.config_reader.get_cached_autoscaling_config()
        self.base_provider = MagicMock()
        provider = NodeProviderAdapter(
            self.base_provider,
            self.config_reader,
            max_launch_batch_per_type=max_launch_batch_per_type,
            max_concurrent_launches=max_concurrent_launches,
        )
        super().__init__(provider, self.config)

    def _add_creation_error(self, e: Exception):
        self.base_provider.create_node_with_resources_and_labels.side_effect = e

    def _add_termination_errors(self, e: Exception):
        self.base_provider.terminate_nodes.side_effect = e


@pytest.fixture(scope="function")
def get_provider():
    def _get_provider(name, **kwargs):
        if name == "fake_multi":
            provider = FakeMultiNodeProviderTester(**kwargs)
        elif name == "mock":
            provider = MockProviderTester(**kwargs)
        elif name == "magic_mock":
            provider = MagicMockProviderTester(**kwargs)
        else:
            raise ValueError(f"Invalid provider type: {name}")

        return provider

    yield _get_provider


@pytest.mark.parametrize(
    "provider_name",
    ["fake_multi", "mock"],
)
def test_node_providers_basic(get_provider, provider_name):
    # Test launching.
    provider = get_provider(name=provider_name)
    timeout_s = 30 if provider_name == "fake_multi" else 10
    provider.launch(
        shape={"worker_nodes": 2},
        request_id="1",
    )

    provider.launch(
        request_id="2",
        shape={"worker_nodes": 2, "worker_nodes1": 1},
    )

    def verify():
        nodes_by_type = defaultdict(int)
        for node in provider.get_non_terminated().values():
            nodes_by_type[node.node_type] += 1
        errors = provider.poll_errors()
        print(errors)
        assert nodes_by_type == {"worker_nodes": 4, "worker_nodes1": 1}
        return True

    wait_for_condition(verify, timeout=timeout_s)

    nodes = provider.get_non_terminated().keys()

    # Terminate them all
    provider.terminate(
        ids=nodes,
        request_id="3",
    )

    # Launch some.
    provider.launch(
        shape={"worker_nodes": 1},
        request_id="4",
    )

    def verify():
        nodes_by_type = defaultdict(int)
        for node in provider.get_non_terminated().values():
            nodes_by_type[node.node_type] += 1

        assert nodes_by_type == {"worker_nodes": 1}
        for node in provider.get_non_terminated().values():
            assert node.request_id == "4"
        return True

    wait_for_condition(verify, timeout=timeout_s)


@pytest.mark.parametrize(
    "provider_name",
    ["fake_multi", "mock"],
)
def test_launch_failure(get_provider, provider_name):
    provider = get_provider(name=provider_name)
    provider._add_creation_error(Exception("failed to create node"))

    provider.launch(
        shape={"worker_nodes": 2},
        request_id="2",
    )

    def verify():
        errors = provider.poll_errors()
        assert len(errors) == 1
        assert isinstance(errors[0], LaunchNodeError)
        assert errors[0].node_type == "worker_nodes"
        assert errors[0].request_id == "2"
        return True

    wait_for_condition(verify)


@pytest.mark.parametrize(
    "provider_name",
    ["fake_multi", "mock"],
)
def test_terminate_node_failure(get_provider, provider_name):
    provider = get_provider(name=provider_name)
    provider._add_termination_errors(Exception("failed to terminate node"))

    provider.launch(request_id="launch1", shape={"worker_nodes": 1})

    def nodes_launched():
        nodes = provider.get_non_terminated()
        return len(nodes) == 1

    wait_for_condition(nodes_launched)

    provider.terminate(request_id="terminate1", ids=["0"])

    def verify():
        errors = provider.poll_errors()
        nodes = provider.get_non_terminated()
        assert len(nodes) == 1
        assert len(errors) == 1
        assert isinstance(errors[0], TerminateNodeError)
        assert errors[0].cloud_instance_id == "0"
        assert errors[0].request_id == "terminate1"
        return True

    wait_for_condition(verify)


def test_launch_executor_concurrency(get_provider):
    import threading

    provider = get_provider(
        name="magic_mock", max_concurrent_launches=1, max_launch_batch_per_type=1
    )

    launch_event = threading.Event()

    def loop(*args, **kwargs):
        launch_event.wait()

    provider.base_provider.create_node_with_resources_and_labels.side_effect = loop

    provider.launch(
        shape={
            "worker_nodes": 1,
            "worker_nodes1": 1,
        },  # 2 types, but concurrent types to launch is 1.
        request_id="1",
    )
    # Assert called only once.
    for _ in range(10):
        assert (
            provider.base_provider.create_node_with_resources_and_labels.call_count <= 1
        )
        time.sleep(0.1)

    # Finish the call.
    launch_event.set()

    def verify():
        assert (
            provider.base_provider.create_node_with_resources_and_labels.call_count == 2
        )
        return True

    wait_for_condition(verify)


#######################################
# Integration test for KubeRay Provider
#######################################
class MockKubernetesHttpApiClient(IKubernetesHttpApiClient):
    def __init__(self, pod_list: List[Dict[str, Any]], ray_cluster: Dict[str, Any]):
        self._ray_cluster = ray_cluster
        self._pod_list = pod_list
        self._patches = {}
        self._deletes = []

    def get(self, path: str) -> Dict[str, Any]:
        if "pods" in path:
            return self._pod_list
        if "rayclusters" in path:
            return self._ray_cluster

        raise NotImplementedError(f"get {path}")

    def patch(
        self,
        path: str,
        patches: Union[List[Dict[str, Any]], Dict[str, Any]],
        content_type: str = "application/json-patch+json",
    ):
        self._patches[path] = patches
        return {path: patches}

    def get_patches(self, path: str) -> Union[List[Dict[str, Any]], Dict[str, Any]]:
        return self._patches[path]

    def delete(self, path: str) -> Dict[str, Any]:
        self._deletes.append(path)
        return {}


_UNSET = object()


class FakeK8sApiClient(MockKubernetesHttpApiClient):
    """Programmable fake K8s API client for KubeRayProvider tests."""

    def __init__(self, pod_list: Dict[str, Any], ray_cluster: Dict[str, Any]):
        super().__init__(pod_list, ray_cluster)
        self.get_calls: List[str] = []
        self.patch_history: List[List[Dict[str, Any]]] = []
        self.rv_checks: List[tuple] = []
        self.strict_rv: bool = False
        self.enforce_cr_rv: bool = False
        self.fail_patch_error: Optional[Exception] = None
        self.on_patch: Optional[Callable[["FakeK8sApiClient", str, Any], None]] = None

    def get(self, path: str) -> Dict[str, Any]:
        self.get_calls.append(path)
        if self.strict_rv and path.startswith("pods?") and "resourceVersion=" in path:
            floor = int(path.split("resourceVersion=")[1].split("&")[0])
            current = int(self._pod_list["metadata"]["resourceVersion"])
            self.rv_checks.append((floor, current))
            if floor > current:
                raise RuntimeError(
                    f"504 Too large resource version: {floor}, current: {current}"
                )
        if "rayclusters" in path and self.enforce_cr_rv:
            return copy.deepcopy(self._ray_cluster)
        return super().get(path)

    def patch(
        self,
        path: str,
        patches: Union[List[Dict[str, Any]], Dict[str, Any]],
        content_type: str = "application/json-patch+json",
    ):
        self.patch_history.append(list(patches))
        if self.fail_patch_error is not None:
            raise self.fail_patch_error
        if self.enforce_cr_rv and isinstance(patches, list):
            cur_rv = (self._ray_cluster.get("metadata") or {}).get("resourceVersion")
            for op in patches:
                if (
                    op.get("op") == "test"
                    and op.get("path") == "/metadata/resourceVersion"
                ):
                    if op.get("value") != cur_rv:
                        resp = requests.Response()
                        resp.status_code = 422
                        raise requests.HTTPError(
                            f"422 Unprocessable Entity: resourceVersion mismatch "
                            f"{op.get('value')!r} != {cur_rv!r}",
                            response=resp,
                        )
            for op in patches:
                if op.get("op") == "replace":
                    _, _, _, idx, field = op["path"].split("/")
                    self.wg(int(idx))[field] = copy.deepcopy(op["value"])
            if cur_rv is not None and str(cur_rv).isdigit():
                self._ray_cluster["metadata"]["resourceVersion"] = str(int(cur_rv) + 1)
            self._patches[path] = patches
            if self.on_patch is not None:
                self.on_patch(self, path, patches)
            return copy.deepcopy(self._ray_cluster)
        if self.on_patch is not None:
            self.on_patch(self, path, patches)
        return super().patch(path, patches, content_type)

    def wg(self, idx: int = 0) -> Dict[str, Any]:
        return self._ray_cluster["spec"]["workerGroupSpecs"][idx]

    def set_rv(self, rv: str) -> None:
        self._pod_list["metadata"]["resourceVersion"] = rv

    def set_cr_rv(self, rv: Optional[str]) -> None:
        if rv is None:
            self._ray_cluster.setdefault("metadata", {}).pop("resourceVersion", None)
        else:
            self._ray_cluster.setdefault("metadata", {})["resourceVersion"] = rv

    def rm_pods(self, *names: str) -> None:
        drop = set(names)
        self._pod_list["items"] = [
            p for p in self._pod_list["items"] if p["metadata"]["name"] not in drop
        ]

    def pod_paths(self) -> List[str]:
        return [p for p in self.get_calls if "pods" in p]

    def replica_patches(self) -> List[int]:
        return [
            op["value"]
            for ops in self.patch_history
            for op in ops
            if op["path"].endswith("/replicas")
        ]

    def replica_path_patches(self) -> List[tuple]:
        return [
            (op["path"], op["value"])
            for ops in self.patch_history
            for op in ops
            if op["path"].endswith("/replicas")
        ]

    def apply_recorded_patches(self, path: str = "rayclusters/test") -> None:
        for op in self.get_patches(path):
            if op.get("op") == "test":
                continue
            _, _, _, idx, field = op["path"].split("/")
            self.wg(int(idx))[field] = op["value"]
        self._patches.clear()


class KubeRayProviderIntegrationTest(unittest.TestCase):
    def setUp(self):
        raycluster_cr = get_basic_ray_cr()
        # Remove fake TPU and GPU worker groups from CR since podlist1 only
        # contains small-group.
        raycluster_cr["spec"]["workerGroupSpecs"][1]["replicas"] = 0
        raycluster_cr["spec"]["workerGroupSpecs"][2]["replicas"] = 0
        self.mock_client = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist1.yaml"), raycluster_cr
        )
        self.provider = KubeRayProvider(
            cluster_name="test",
            provider_config={
                "namespace": "default",
                "head_node_type": "headgroup",
            },
            gcs_client=MagicMock(),
            k8s_api_client=self.mock_client,
        )
        # In production _sync_with_api_server caches the CR before the
        # no-driver annotation is set; mirror that for the dispatch tests.
        self.provider._ray_cluster = raycluster_cr

    def test_get_nodes(self):
        nodes = self.provider.get_non_terminated()
        errors = self.provider.poll_errors()

        assert len(nodes) == 2
        assert len(errors) == 0

        assert sorted(nodes) == sorted(
            {
                "raycluster-autoscaler-head-8zsc8": CloudInstance(
                    cloud_instance_id="raycluster-autoscaler-head-8zsc8",
                    node_kind=NodeKind.HEAD,
                    node_type="headgroup",
                    is_running=True,
                ),  # up-to-date status because the Ray container is in running status
                "raycluster-autoscaler-worker-small-group-dkz2r": CloudInstance(
                    cloud_instance_id="raycluster-autoscaler-worker-small-group-dkz2r",
                    node_kind=NodeKind.WORKER,
                    node_type="small-group",
                    is_running=False,
                ),  # waiting status, because Ray container's state is pending.
            }
        )

    def test_launch_node(self):
        launch_request = {"small-group": 1}
        self.provider.launch(shape=launch_request, request_id="launch-1")

        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 2,  # 1 + 1
            },
        ]

    def test_launch_total_max_replicas_cap_fails_and_caches_request(self):
        """A fully capped launch is cached and reports LaunchNodeError."""
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] = 1
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["maxReplicas"] = 1

        self.provider.launch(shape={"small-group": 2}, request_id="launch-cap")

        assert "launch-cap" in self.provider._requests
        assert self.mock_client._patches == {}

        errors = self.provider.poll_errors()
        assert len(errors) == 1
        assert isinstance(errors[0], LaunchNodeError)
        assert errors[0].request_id == "launch-cap"
        assert errors[0].node_type == "small-group"
        assert errors[0].count == 2
        assert "maxReplicas" in str(errors[0])

        # Replay of the same request id must not try again.
        self.provider.launch(shape={"small-group": 2}, request_id="launch-cap")
        assert self.provider.poll_errors() == []
        assert self.mock_client._patches == {}

    def test_launch_partial_max_replicas_cap_fails_leftover(self):
        """A partial cap patches what fits, caches the id, and fails the leftover."""
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] = 1
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["maxReplicas"] = 2

        self.provider.launch(shape={"small-group": 2}, request_id="launch-partial")

        assert "launch-partial" in self.provider._requests
        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 2,
            },
        ]

        errors = self.provider.poll_errors()
        assert len(errors) == 1
        assert isinstance(errors[0], LaunchNodeError)
        assert errors[0].request_id == "launch-partial"
        assert errors[0].node_type == "small-group"
        assert errors[0].count == 1

    def test_terminate_node(self):
        self.provider.terminate(
            ids=["raycluster-autoscaler-worker-small-group-dkz2r"], request_id="term-1"
        )
        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 0,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {
                    "workersToDelete": [
                        "raycluster-autoscaler-worker-small-group-dkz2r"
                    ]
                },
            },
        ]

    def test_terminate_node_at_min_replicas(self):
        # KubeRay keeps minReplicas Pods, so terminating a Pod at minReplicas
        # only lists it in workersToDelete and keeps replicas unchanged.
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["minReplicas"] = 1
        self.provider.terminate(
            ids=["raycluster-autoscaler-worker-small-group-dkz2r"], request_id="term-1"
        )
        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {
                    "workersToDelete": [
                        "raycluster-autoscaler-worker-small-group-dkz2r"
                    ]
                },
            },
        ]

    def test_terminate_nodes_below_min_replicas(self):
        # Terminating several Pods at once doesn't take replicas below
        # minReplicas either.
        raycluster_cr = get_basic_ray_cr()
        raycluster_cr["spec"]["workerGroupSpecs"][0]["replicas"] = 2
        raycluster_cr["spec"]["workerGroupSpecs"][0]["minReplicas"] = 1
        mock_client = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist2.yaml"), raycluster_cr
        )
        provider = KubeRayProvider(
            cluster_name="test",
            provider_config={
                "namespace": "default",
                "head_node_type": "headgroup",
            },
            gcs_client=MagicMock(),
            k8s_api_client=mock_client,
        )
        provider._sync_with_api_server()
        pods_to_terminate = [
            instance_id
            for instance_id, instance in provider.instances.items()
            if instance.node_type == "small-group"
        ]
        assert len(pods_to_terminate) == 2

        provider.terminate(ids=pods_to_terminate, request_id="term-2")

        patches = mock_client.get_patches(f"rayclusters/{provider._cluster_name}")
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 1,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {
                    "workersToDelete": pods_to_terminate,
                },
            },
        ]

    def test_pending_deletes(self):
        # Modify the cr.yaml to have a pending delete.
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0][
            "scaleStrategy"
        ] = {"workersToDelete": ["raycluster-autoscaler-worker-small-group-dkz2r"]}
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] = 0

        # Launching new nodes should fail.
        self.provider.launch(shape={"small-group": 1}, request_id="launch-1")
        errors = self.provider.poll_errors()
        assert errors[0].node_type == "small-group"
        assert errors[0].request_id == "launch-1"
        assert "There are workers to be deleted" in str(errors[0]), errors[0]

        # Terminating new nodes should fail.
        self.provider.terminate(
            ids=["raycluster-autoscaler-worker-small-group-dkz2r"], request_id="term-1"
        )
        errors = self.provider.poll_errors()
        assert (
            errors[0].cloud_instance_id
            == "raycluster-autoscaler-worker-small-group-dkz2r"
        )
        assert errors[0].request_id == "term-1"
        assert "There are workers to be deleted" in str(errors[0]), errors[0]

        # Remove the pod from the pod list.
        self.mock_client._pod_list["items"] = [
            pod
            for pod in self.mock_client._pod_list["items"]
            if pod["metadata"]["name"]
            != "raycluster-autoscaler-worker-small-group-dkz2r"
        ]

        # Launch OK now, and we should also clears the pending delete.
        self.provider.launch(shape={"small-group": 1}, request_id="launch-2")
        errors = self.provider.poll_errors()
        assert len(errors) == 0
        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 1,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {"workersToDelete": []},
            },
        ]

    def test_increase_min_replicas_to_scale_up(self):
        # Simulate the case where users manually increase the `minReplicas` field
        # from 0 to $num_pods. KubeRay will create $num_pods worker Pods to meet the new
        # `minReplicas`, even though the `replicas` field is still 0.
        small_group = "small-group"
        num_pods = 0
        assert (
            self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["groupName"]
            == small_group
        )
        for pod in self.mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == small_group:
                num_pods += 1
        assert num_pods > 0
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] = 0
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0][
            "minReplicas"
        ] = num_pods

        # Launching a new node and `replicas` should be
        # `max(replicas, minReplicas) + 1`.
        self.provider.launch(shape={small_group: 1}, request_id="launch-1")
        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": num_pods + 1,
            },
        ]

    def test_inconsistent_pods_raycr_scale_up(self):
        """
        Test the case where the cluster state has not yet reached the desired state.
        Specifically, the replicas field in the RayCluster CR does not match the actual
        number of Pods.
        """
        # Check the assumptions of the test
        small_group = "small-group"
        num_pods = 0
        for pod in self.mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == small_group:
                num_pods += 1

        assert (
            self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["groupName"]
            == small_group
        )
        desired_replicas = num_pods + 1
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0][
            "replicas"
        ] = desired_replicas

        # Launch a new node. The replicas field should be incremented by 1, even though
        # the cluster state has not yet reached the goal state.
        launch_request = {"small-group": 1}
        self.provider.launch(shape=launch_request, request_id="launch-1")

        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": desired_replicas + 1,
            },
        ]

    def test_inconsistent_pods_raycr_scale_down(self):
        """
        Test the case where the cluster state has not yet reached the desired state.
        Specifically, the replicas field in the RayCluster CR does not match the actual
        number of Pods.
        """
        # Check the assumptions of the test
        small_group = "small-group"
        num_pods = 0
        pod_to_delete = None
        for pod in self.mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == small_group:
                num_pods += 1
                pod_to_delete = pod["metadata"]["name"]
        assert pod_to_delete is not None

        assert (
            self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0]["groupName"]
            == small_group
        )
        desired_replicas = num_pods + 1
        self.mock_client._ray_cluster["spec"]["workerGroupSpecs"][0][
            "replicas"
        ] = desired_replicas

        # Terminate a node. The replicas field should be decremented by 1, even though
        # the cluster state has not yet reached the goal state.
        self.provider.terminate(ids=[pod_to_delete], request_id="term-1")
        patches = self.mock_client.get_patches(
            f"rayclusters/{self.provider._cluster_name}"
        )
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": desired_replicas - 1,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {
                    "workersToDelete": [
                        pod_to_delete,
                    ]
                },
            },
        ]

    def test_decrease_cr_replicas_below_observed_then_scale_down(self):
        """
        If a user/operator decreases the CR's replicas below the observed number of
        Pods without specifying workersToDelete, scaling down should base the
        new desired on observed (floor), decrement by one, and add the pod to
        workersToDelete.
        """
        # Prepare a RayCluster CR with replicas set to 0 for the small-group
        # while the pod list contains multiple small-group pods.
        raycluster_cr = get_basic_ray_cr()
        mock_client = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist2.yaml"), raycluster_cr
        )

        small_group = "small-group"
        pod_names = []
        for pod in mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == small_group:
                pod_names.append(pod["metadata"]["name"])
        assert len(pod_names) >= 2

        # Decrease CR replicas below observed without workersToDelete.
        assert raycluster_cr["spec"]["workerGroupSpecs"][0]["groupName"] == small_group
        raycluster_cr["spec"]["workerGroupSpecs"][0]["replicas"] = 0

        provider = KubeRayProvider(
            cluster_name="test",
            provider_config={
                "namespace": "default",
                "head_node_type": "headgroup",
            },
            gcs_client=MagicMock(),
            k8s_api_client=mock_client,
        )

        # Terminate a single observed pod.
        pod_to_delete = pod_names[0]
        provider.terminate(ids=[pod_to_delete], request_id="term-decrease")

        # Expected: replicas becomes observed-1; workersToDelete contains the pod.
        patches = mock_client.get_patches(f"rayclusters/{provider._cluster_name}")
        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": len(pod_names) - 1,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {
                    "workersToDelete": [
                        pod_to_delete,
                    ]
                },
            },
        ]

    def test_scale_down_multiple_pods_of_node_type(self):
        """
        Test the case where multiple pods of the same node type are scaled
        down on one autoscaler iteration. This test verifies that the provider
        properly handles multiple pod deletions and counting workers_to_delete.
        """
        # Setup provider with multiple worker pods in podlist. We use podlist2
        # here because podlist1 only contains one running worker.
        raycluster_cr = get_basic_ray_cr()
        raycluster_cr["spec"]["workerGroupSpecs"][0]["replicas"] = 2
        mock_client = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist2.yaml"), raycluster_cr
        )
        provider = KubeRayProvider(
            cluster_name="test",
            provider_config={
                "namespace": "default",
                "head_node_type": "headgroup",
            },
            gcs_client=MagicMock(),
            k8s_api_client=mock_client,
        )

        # Identify all pods in the target group
        small_group = "small-group"
        pod_names = []
        for pod in mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == small_group:
                pod_names.append(pod["metadata"]["name"])

        # Terminate all pods in the group
        provider._sync_with_api_server()
        cur_instance_ids = set(provider.instances.keys())
        pods_to_terminate = [name for name in pod_names if name in cur_instance_ids]

        assert (
            len(pods_to_terminate) > 1
        ), "Expected multiple pods to terminate in the target group."

        provider.terminate(ids=pods_to_terminate, request_id="term-2")

        # Check the patches applied to the RayCluster resource
        patches = mock_client.get_patches(f"rayclusters/{provider._cluster_name}")

        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/replicas",
                "value": 0,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/0/scaleStrategy",
                "value": {
                    "workersToDelete": pods_to_terminate,
                },
            },
        ]

    def test_worker_to_delete_info(self):
        """
        Validate _get_workers_delete_info correctly returns the worker groups with pending
        deletes, worker groups with finished deletes, and the set of workers to delete.
        """
        # Create a RayCluster CR and set replicas to 0 to simulate the case where the autoscaler
        # patches the RayCluster with `replicas: 0`, but alive Pods still exist in workersToDelete.
        raycluster_cr = get_basic_ray_cr()
        raycluster_cr["spec"]["workerGroupSpecs"][0]["replicas"] = 0
        mock_client = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist2.yaml"), raycluster_cr
        )

        # Add some workers to workersToDelete.
        small_group = "small-group"
        pod_names = []
        for pod in mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == small_group:
                pod_names.append(pod["metadata"]["name"])
        raycluster_cr["spec"]["workerGroupSpecs"][0]["scaleStrategy"] = {
            "workersToDelete": pod_names,
        }

        (
            pending_deletes,
            finished_deletes,
            workers_to_delete,
        ) = KubeRayProvider._get_workers_delete_info(raycluster_cr, set(pod_names))

        # Validate _get_workers_delete_info populates sets as expected.
        assert pending_deletes == {"small-group"}
        assert finished_deletes == set()
        assert workers_to_delete == {pod_names[0], pod_names[1]}

    def _overwrite_patch_to_persist_finalizer(self) -> None:
        """Overwrite mock_client.patch() to behave like a real K8s API server for
        the RayCluster finalizer patch. Add the finalizer to the cached CR and
        return the patched resource.
        """

        def patch_and_persist(
            path: str,
            patches: Union[List[Dict[str, Any]], Dict[str, Any]],
            content_type="application/json-patch+json",
        ):
            self.mock_client._patches[path] = patches  # what the default patch() does
            self.provider._ray_cluster.setdefault("metadata", {}).setdefault(
                "finalizers", []
            ).append(IDLE_TERMINATION_CLEANUP_FINALIZER)
            return self.provider._ray_cluster

        self.mock_client.patch = patch_and_persist

    def test_apply_idle_termination_policy_delete_adds_finalizer_then_deletes(self):
        self.provider._idle_termination_policy = "Delete"
        self._overwrite_patch_to_persist_finalizer()
        path = f"rayclusters/{self.provider._cluster_name}"
        self.provider._apply_idle_termination_policy()
        patch = self.mock_client.get_patches(path)

        assert patch == [
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": "123456",
            },
            {
                "op": "add",
                "path": "/metadata/finalizers",
                "value": [IDLE_TERMINATION_CLEANUP_FINALIZER],
            },
        ]
        assert self.mock_client._deletes == [path]

    def test_apply_idle_termination_policy_delete_finalizer_idempotent(self):
        self.provider._ray_cluster.setdefault("metadata", {})["finalizers"] = [
            IDLE_TERMINATION_CLEANUP_FINALIZER
        ]
        self.provider._idle_termination_policy = "Delete"
        self.provider._apply_idle_termination_policy()
        path = f"rayclusters/{self.provider._cluster_name}"
        # Finalizer already present: no patch needed, only the delete.
        assert path not in self.mock_client._patches
        assert self.mock_client._deletes == [path]

    def test_apply_idle_termination_policy_delete_finalizer_appends_when_others_present(
        self,
    ):
        other_finalizer = "GCSFTFinalizer"  # e.g. set by kuberay-operator
        self.provider._ray_cluster.setdefault("metadata", {})["finalizers"] = [
            other_finalizer
        ]
        self._overwrite_patch_to_persist_finalizer()
        path = f"rayclusters/{self.provider._cluster_name}"
        self.provider._idle_termination_policy = "Delete"
        self.provider._apply_idle_termination_policy()

        assert self.mock_client.get_patches(path) == [
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": "123456",
            },
            {
                "op": "add",
                "path": "/metadata/finalizers/-",
                "value": IDLE_TERMINATION_CLEANUP_FINALIZER,
            },
        ]
        # The pre-existing finalizer must survive the append, not get clobbered.
        assert self.provider._ray_cluster["metadata"]["finalizers"] == [
            other_finalizer,
            IDLE_TERMINATION_CLEANUP_FINALIZER,
        ]
        assert self.mock_client._deletes == [path]

    def test_apply_idle_termination_policy_delete_swallows_patch_failure(self):
        path = f"rayclusters/{self.provider._cluster_name}"

        def failing_patch(*args, **kwargs):
            raise RuntimeError("k8s unreachable")

        self.mock_client.patch = failing_patch
        self.provider._idle_termination_policy = "Delete"
        # Should not raise, and should not proceed to delete.
        self.provider._apply_idle_termination_policy()
        assert path not in self.mock_client._patches
        assert self.mock_client._deletes == []

    def test_apply_idle_termination_policy_delete_swallows_delete_failure(self):
        self._overwrite_patch_to_persist_finalizer()
        path = f"rayclusters/{self.provider._cluster_name}"

        delete_calls = []

        def failing_delete(path):
            delete_calls.append(path)
            raise RuntimeError("k8s unreachable")

        self.mock_client.delete = failing_delete
        self.provider._idle_termination_policy = "Delete"
        # Should not raise, even though DELETE itself failed.
        self.provider._apply_idle_termination_policy()

        assert delete_calls == [path]
        assert self.mock_client.get_patches(path) == [
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": "123456",
            },
            {
                "op": "add",
                "path": "/metadata/finalizers",
                "value": [IDLE_TERMINATION_CLEANUP_FINALIZER],
            },
        ]

    def test_apply_idle_termination_policy_delete_skips_delete_on_patch_conflict(self):
        def conflicting_patch(*args, **kwargs):
            resp = requests.Response()
            resp.status_code = 422
            raise requests.HTTPError(response=resp)

        self.mock_client.patch = conflicting_patch
        self.provider._idle_termination_policy = "Delete"
        self.provider._apply_idle_termination_policy()

        assert self.mock_client._deletes == []

    def test_apply_idle_termination_policy_suspend_patches_idle_suspend(self):
        self.provider._idle_termination_policy = "Suspend"
        self.provider._apply_idle_termination_policy()
        path = f"rayclusters/{self.provider._cluster_name}"
        assert self.mock_client.get_patches(path) == {"spec": {IDLE_SUSPEND_KEY: True}}
        assert self.mock_client._deletes == []

    def test_apply_idle_termination_policy_suspend_patches_idempotent(self):
        self.provider._idle_termination_policy = "Suspend"
        self.provider._ray_cluster.setdefault("spec", {}).setdefault(
            IDLE_SUSPEND_KEY, True
        )
        self.provider._apply_idle_termination_policy()
        path = f"rayclusters/{self.provider._cluster_name}"
        assert path not in self.mock_client._patches
        assert self.mock_client._deletes == []

    def test_apply_idle_termination_policy_suspend_swallows_patch_failure(self):
        path = f"rayclusters/{self.provider._cluster_name}"

        def failing_patch(*args, **kwargs):
            raise RuntimeError("k8s unreachable")

        self.mock_client.patch = failing_patch
        self.provider._idle_termination_policy = "Suspend"
        # Should not raise.
        self.provider._apply_idle_termination_policy()
        assert path not in self.mock_client._patches
        assert self.mock_client._deletes == []

    def test_apply_idle_termination_policy_unknown_takes_no_action(self):
        self.provider._idle_termination_policy = "Bogus"
        self.provider._apply_idle_termination_policy()
        path = f"rayclusters/{self.provider._cluster_name}"
        assert path not in self.mock_client._patches
        assert self.mock_client._deletes == []

    # --- No-driver termination predicate + dispatch ---

    def _make_gcs(self, *jobs):
        class _Config:
            def __init__(self, ray_namespace):
                self.ray_namespace = ray_namespace

        class _Job:
            def __init__(self, dead, ray_namespace, end_time=0):
                self.is_dead = dead
                self.end_time = end_time
                self.config = _Config(ray_namespace)

        class _Gcs:
            def get_all_job_info(self, **_):
                return {i: _Job(*job) for i, job in enumerate(jobs)}

        return _Gcs()

    def test_driver_status_filters_internal(self):
        gcs = self._make_gcs(
            (False, "_ray_internal_dashboard"),
            (False, "_ray_internal_something"),
        )
        self.provider._gcs_client = gcs
        assert self.provider._driver_status()[0] is False

    def test_driver_status_counts_user_driver(self):
        gcs = self._make_gcs(
            (False, "_ray_internal_dashboard"),
            (False, "default"),
        )
        self.provider._gcs_client = gcs
        assert self.provider._driver_status()[0] is True

    def test_driver_status_ignores_dead(self):
        gcs = self._make_gcs((True, "default", 42))
        self.provider._gcs_client = gcs
        assert self.provider._driver_status() == (False, 42)

    def test_driver_status_fail_closed(self):
        class _FailingGcs:
            def get_all_job_info(self, **_):
                raise RuntimeError("gcs unreachable")

        self.provider._gcs_client = _FailingGcs()
        assert self.provider._driver_status()[0] is True

    def test_evaluate_idle_termination_disabled_when_timeout_none(self):
        path = f"rayclusters/{self.provider._cluster_name}"
        self.provider._gcs_client = self._make_gcs()  # no drivers
        self.provider._idle_termination_timeout_seconds = None
        self.provider._evaluate_idle_termination()
        assert path not in self.mock_client._patches
        assert self.provider._no_driver_observed_since is None

    def test_evaluate_idle_termination_waits_for_timeout(self):
        self.provider._gcs_client = self._make_gcs()  # no drivers
        self.provider._idle_termination_timeout_seconds = 100.0
        self.provider._idle_termination_policy = "Delete"

        self._overwrite_patch_to_persist_finalizer()

        def evaluate_at(t):
            with mock.patch("time.monotonic", return_value=t):
                self.provider._evaluate_idle_termination()

        path = f"rayclusters/{self.provider._cluster_name}"
        evaluate_at(0.0)
        assert path not in self.mock_client._patches  # anchored, not yet
        evaluate_at(50.0)
        assert path not in self.mock_client._patches  # still below timeout
        evaluate_at(100.0)
        assert self.mock_client._patches.get(path) == [
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": "123456",
            },
            {
                "op": "add",
                "path": "/metadata/finalizers",
                "value": [IDLE_TERMINATION_CLEANUP_FINALIZER],
            },
        ]
        assert self.mock_client._deletes == [path]

    def test_evaluate_idle_termination_resets_when_driver_attaches(self):
        path = f"rayclusters/{self.provider._cluster_name}"
        self.provider._idle_termination_timeout_seconds = 100.0

        with mock.patch("time.monotonic", return_value=0.0):
            self.provider._gcs_client = self._make_gcs()  # no drivers
            self.provider._evaluate_idle_termination()
        assert self.provider._no_driver_observed_since == 0.0

        # Driver attaches → anchor cleared, no patch.
        with mock.patch("time.monotonic", return_value=50.0):
            self.provider._gcs_client = self._make_gcs((False, "default"))
            self.provider._evaluate_idle_termination()
        assert self.provider._no_driver_observed_since is None
        assert path not in self.mock_client._patches

    def test_evaluate_idle_termination_resets_on_intermittent_driver(self):
        self.provider._idle_termination_timeout_seconds = 100.0

        # No driver: anchor at t=0.
        with mock.patch("time.monotonic", return_value=0.0):
            self.provider._gcs_client = self._make_gcs()
            self.provider._evaluate_idle_termination()
        assert self.provider._no_driver_observed_since == 0.0

        # A short-lived driver started and finished between loops (a dead job
        # with a newer end time): the timer must restart.
        with mock.patch("time.monotonic", return_value=50.0):
            self.provider._gcs_client = self._make_gcs((True, "default", 42))
            self.provider._evaluate_idle_termination()
        assert self.provider._no_driver_observed_since == 50.0
        assert self.provider._last_seen_job_end_time == 42

    def test_refresh_idle_termination_config_reads_value(self):
        self.provider._ray_cluster = {
            "spec": {
                "idleTerminationOptions": {
                    "timeoutSeconds": 1800,
                    "policy": "Suspend",
                }
            }
        }
        self.provider._refresh_idle_termination_config()
        assert self.provider._idle_termination_timeout_seconds == 1800.0
        assert self.provider._idle_termination_policy == "Suspend"

    def test_refresh_idle_termination_config_unset(self):
        self.provider._ray_cluster = {"spec": {IDLE_TERMINATION_OPTIONS_KEY: {}}}
        self.provider._refresh_idle_termination_config()
        assert self.provider._idle_termination_timeout_seconds is None
        assert self.provider._idle_termination_policy == "Suspend"

    def test_refresh_idle_termination_config_policy_defaults_to_suspend(self):
        self.provider._ray_cluster = {
            "spec": {"idleTerminationOptions": {"timeoutSeconds": 1800}}
        }
        self.provider._refresh_idle_termination_config()
        assert self.provider._idle_termination_timeout_seconds == 1800.0
        assert self.provider._idle_termination_policy == "Suspend"

    def test_refresh_idle_termination_config_no_idle_termination_options(self):
        self.provider._ray_cluster = {"spec": {}}
        self.provider._refresh_idle_termination_config()
        assert self.provider._idle_termination_timeout_seconds is None

    def test_scale_down_with_multi_host_group(self):
        """
        Test the case where a worker group has numOfHosts > 1.
        This ensures that the KubeRay provider accounts for multi-host replicas
        during scale down and properly updates the workersToDelete field.
        """
        # Setup mock RayCluster CR with numOfHosts: 2 and replicas: 1,
        # resulting in 2 workers total.
        raycluster_cr = get_basic_ray_cr()
        raycluster_cr["spec"]["workerGroupSpecs"][0]["replicas"] = 2
        mock_client = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist2.yaml"), raycluster_cr
        )
        provider = KubeRayProvider(
            cluster_name="test",
            provider_config={
                "namespace": "default",
                "head_node_type": "headgroup",
            },
            gcs_client=MagicMock(),
            k8s_api_client=mock_client,
        )

        # Identify all pods in the multi-host group
        pod_names = []
        for pod in mock_client._pod_list["items"]:
            if pod["metadata"]["labels"]["ray.io/group"] == "tpu-group":
                pod_names.append(pod["metadata"]["name"])

        # Expect 2 pods since replicas=1 and numOfHosts=2
        assert len(pod_names) == 2, "Expected 2 pods in the multi-host group."

        # Sync provider state and mark all pods for deletion
        provider._sync_with_api_server()
        cur_instance_ids = set(provider.instances.keys())
        pods_to_terminate = [name for name in pod_names if name in cur_instance_ids]

        assert (
            len(pods_to_terminate) == 2
        ), "Expected all multi-host pods to be tracked by the provider."

        # Terminate all pods in the group
        provider.terminate(ids=pods_to_terminate, request_id="term-multi")

        # Check that scale request successfully created
        patches = mock_client.get_patches(f"rayclusters/{provider._cluster_name}")

        assert patches == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/2/replicas",
                "value": 0,
            },
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/2/scaleStrategy",
                "value": {
                    "workersToDelete": pods_to_terminate,
                },
            },
        ]

        # When minReplicas >= 1, deleting dead pods via workersToDelete never patches
        # replicas below minReplicas (allowing KubeRay to recreate a healthy replica).
        raycluster_min1 = get_basic_ray_cr()
        raycluster_min1["spec"]["workerGroupSpecs"][0]["replicas"] = 2
        raycluster_min1["spec"]["workerGroupSpecs"][2]["minReplicas"] = 1
        raycluster_min1["spec"]["workerGroupSpecs"][2]["replicas"] = 1
        mock_client_min1 = MockKubernetesHttpApiClient(
            _get_test_yaml("podlist2.yaml"), raycluster_min1
        )
        provider_min1 = KubeRayProvider(
            cluster_name="test",
            provider_config={"namespace": "default", "head_node_type": "headgroup"},
            gcs_client=MagicMock(),
            k8s_api_client=mock_client_min1,
        )
        provider_min1._sync_with_api_server()
        provider_min1.terminate(ids=pods_to_terminate, request_id="term-min1")
        assert mock_client_min1.get_patches(
            f"rayclusters/{provider_min1._cluster_name}"
        ) == [
            self._rv_op(),
            {
                "op": "replace",
                "path": "/spec/workerGroupSpecs/2/scaleStrategy",
                "value": {"workersToDelete": pods_to_terminate},
            },
        ]

    @staticmethod
    def _wg(
        name: str,
        replicas: int = 0,
        *,
        min_r: int = 0,
        max_r: int = 10,
        hosts: Any = _UNSET,
        wtd: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        spec: Dict[str, Any] = {
            "groupName": name,
            "replicas": replicas,
            "minReplicas": min_r,
            "maxReplicas": max_r,
            "template": {"spec": {"containers": [{}]}},
        }
        if hosts is not _UNSET:
            spec["numOfHosts"] = hosts
        if wtd is not None:
            spec["scaleStrategy"] = {"workersToDelete": list(wtd)}
        return spec

    @staticmethod
    def _rep_op(val: int, idx: int = 0) -> Dict[str, Any]:
        return {
            "op": "replace",
            "path": f"/spec/workerGroupSpecs/{idx}/replicas",
            "value": val,
        }

    @staticmethod
    def _wtd_op(names: List[str], idx: int = 0) -> Dict[str, Any]:
        return {
            "op": "replace",
            "path": f"/spec/workerGroupSpecs/{idx}/scaleStrategy",
            "value": {"workersToDelete": list(names)},
        }

    @staticmethod
    def _req_events(
        prefix: str, count: int, nt: str, hosts: int = 4, im_prefix: str = "im"
    ) -> List[InstanceUpdateEvent]:
        return [
            InstanceUpdateEvent(
                new_instance_status=Instance.REQUESTED,
                launch_request_id=f"{prefix}-{r}",
                instance_type=nt,
                instance_id=f"{im_prefix}-{r}-{h}",
            )
            for r in range(count)
            for h in range(hosts)
        ]

    @staticmethod
    def _rv_op(rv: str = "123456") -> Dict[str, Any]:
        return {
            "op": "test",
            "path": "/metadata/resourceVersion",
            "value": rv,
        }

    @staticmethod
    def _make_multihost_pod(
        name: str,
        kind: str = "worker",
        group: str = "tpu-group",
        rep: Optional[str] = None,
        deleting: bool = False,
        phase: str = "Running",
    ) -> Dict[str, Any]:
        labels = {
            "ray.io/cluster": "test",
            "ray.io/node-type": kind,
            "ray.io/group": group,
        }
        if rep is not None:
            labels[KUBERAY_LABEL_KEY_REPLICA_NAME] = rep
        metadata: Dict[str, Any] = {"name": name, "labels": labels}
        if deleting:
            metadata["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        status: Dict[str, Any] = {
            "phase": phase,
            "containerStatuses": [{"state": {"running": {}}}]
            if phase == "Running"
            else [{"state": {"terminated": {"exitCode": 1}}}],
        }
        return {
            "metadata": metadata,
            "status": status,
        }

    @classmethod
    def _make_kuberay_provider(
        cls,
        worker_groups: List[Dict[str, Any]],
        pods: List[Dict[str, Any]],
        head_rep: Optional[str] = None,
    ):
        cr = get_basic_ray_cr()
        cr["spec"]["workerGroupSpecs"] = worker_groups
        head = cls._make_multihost_pod(
            "head-0", kind="head", group="headgroup", rep=head_rep
        )
        plist = {"metadata": {"resourceVersion": "1"}, "items": [head, *pods]}
        client = FakeK8sApiClient(plist, cr)
        prov = KubeRayProvider(
            cluster_name="test",
            provider_config={"namespace": "default", "head_node_type": "headgroup"},
            gcs_client=MagicMock(),
            k8s_api_client=client,
        )
        return prov, client

    @classmethod
    def _make_tpu_group_provider(
        cls,
        replicas: int,
        min_rep: int,
        pods: List[Dict[str, Any]],
        max_rep: int = 10,
        num_of_hosts: int = 4,
    ):
        wg = cls._wg(
            "tpu-group", replicas, min_r=min_rep, max_r=max_rep, hosts=num_of_hosts
        )
        return cls._make_kuberay_provider([wg], pods, head_rep="ign")

    def test_multihost_replica_id_extraction(self):
        """KubeRay v1.6+ replica label sets CloudInstance.replica_id on workers only."""
        _pod = self._make_multihost_pod
        prov, _ = self._make_tpu_group_provider(
            1,
            0,
            [
                *(_pod(f"r0-{i}", rep="test-tpu-worker-abc") for i in range(4)),
                _pod("r1-boot-0", rep="test-tpu-worker-def"),
                _pod("empty-lbl", rep=""),
            ],
        )
        nodes = prov.get_non_terminated()
        assert nodes["head-0"].replica_id is None
        assert nodes["r0-0"].replica_id == "test-tpu-worker-abc"
        assert nodes["r1-boot-0"].replica_id == "test-tpu-worker-def"
        assert nodes["empty-lbl"].replica_id is None

    def test_multihost_terminate_preserves_partial_surviving_replicas(self):
        """Scale-down counts whole replicas so mid-boot survivors are not truncated."""
        _pod = self._make_multihost_pod
        prov_sd, client_sd = self._make_tpu_group_provider(
            1,
            0,
            [
                *(_pod(f"r0-{i}", rep="rep-0") for i in range(4)),
                _pod("r1-0", rep="rep-1"),
            ],
        )
        prov_sd.terminate(ids=[f"r0-{i}" for i in range(4)], request_id="sd-1")
        assert client_sd.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._wtd_op([f"r0-{i}" for i in range(4)]),
        ]

        prov_deg, client_deg = self._make_tpu_group_provider(
            3,
            0,
            [
                _pod("r0-0", rep="rep-0"),
                _pod("r0-1", rep="rep-0"),
                _pod("r1-0", rep="rep-1"),
                _pod("r2-0", rep="rep-2"),
                _pod("r2-1", rep="rep-2"),
            ],
        )
        prov_deg.terminate(ids=["r0-0", "r0-1", "r1-0"], request_id="sd-deg")
        assert client_deg.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(1),
            self._wtd_op(["r0-0", "r0-1", "r1-0"]),
        ]

    def test_multihost_terminate_expands_to_full_replicas_and_blocks_mid_delete(self):
        """Terminating any pod of a labeled replica expands workersToDelete to all
        siblings so mid-deletion pod lists keep blocking premature launches."""
        _pod = self._make_multihost_pod
        two_reps = [
            *(_pod(f"r0-{i}", rep="rep-0") for i in range(4)),
            *(_pod(f"r1-{i}", rep="rep-1") for i in range(4)),
        ]
        prov_z, client_z = self._make_tpu_group_provider(2, 0, copy.deepcopy(two_reps))
        prov_z.terminate(["r0-2", "r0-3", "r1-2", "r1-3"], "evict-faulted-pods")
        assert client_z.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(0),
            self._wtd_op(
                ["r0-2", "r0-3", "r1-2", "r1-3", "r0-0", "r0-1", "r1-0", "r1-1"]
            ),
        ]

        prov_half, client_half = self._make_tpu_group_provider(2, 0, two_reps)
        prov_half.terminate(["r0-2"], "term-single")
        client_half.apply_recorded_patches()
        client_half.rm_pods("r0-2")
        prov_half.launch({"tpu-group": 4}, "launch-mid-del")
        assert client_half._patches == {}
        assert [(e.node_type, e.count) for e in prov_half.poll_errors()] == [
            ("tpu-group", 4)
        ]

    def test_multihost_launch_partial_and_unaligned_counts(self):
        """Scale-up preserves partial existing replicas, keeps legacy standalone
        unaligned launches quiet (R1), and reports unaligned remainders only for
        replica-managed groups in a reconcile step."""
        _pod = self._make_multihost_pod
        prov_up, client_up = self._make_tpu_group_provider(
            0, 0, [_pod("r0-0", rep="rep-0"), _pod("r0-1", rep="rep-0")]
        )
        prov_up.launch({"tpu-group": 4}, "up-1")
        assert client_up.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(2),
        ]

        # Standalone / legacy multi-host without replica_config stays quiet (R1).
        prov_leg, client_leg = self._make_tpu_group_provider(0, 0, [])
        prov_leg.launch({"tpu-group": 6}, "up-legacy")
        assert client_leg.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(1),
        ]
        assert prov_leg.poll_errors() == []

        # Replica-managed group inside reconcile_step reports unaligned remainder.
        prov_un, client_un = self._make_tpu_group_provider(0, 0, [])
        ctx = ReconcileStepContext(
            known_cloud_instance_ids={"head-0"},
            unclaimed_replicas_by_lid={"tpu-group": {}},
        )
        with prov_un.reconcile_step(ctx):
            prov_un.launch({"tpu-group": 6}, "up-unaligned")
        assert client_un.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(1),
        ]
        errs = prov_un.poll_errors()
        assert [(e.node_type, e.count, e.request_id) for e in errs] == [
            ("tpu-group", 2, "up-unaligned")
        ]

    def test_multihost_mixed_and_unlabeled_replica_scaling(self):
        """Mixed labeled/unlabeled accounting and per-pod unlabeled removal so
        multi-tick unlabeled scale-down converges cleanly."""
        _pod = self._make_multihost_pod
        prov_s, client_s = self._make_tpu_group_provider(
            1, 0, [*(_pod(f"r0-{i}", rep="rep-0") for i in range(4)), _pod("stray")]
        )
        prov_s.launch({"tpu-group": 4}, "up-stray")
        assert client_s.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(3),
        ]
        assert prov_s.poll_errors() == []

        prov_m, client_m = self._make_tpu_group_provider(
            2,
            0,
            [
                *(_pod(f"r0-{i}", rep="rep-0") for i in range(4)),
                _pod("legacy-0"),
                _pod("legacy-1"),
            ],
        )
        prov_m.terminate(["r0-0"], "del-mix")
        assert client_m.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(1),
            self._wtd_op([f"r0-{i}" for i in range(4)]),
        ]

        # Deleting unlabeled pods when spec.replicas=0 clamps cleanly to 0.
        prov_neg, client_neg = self._make_tpu_group_provider(0, 0, [_pod("legacy-0")])
        prov_neg.terminate(["legacy-0"], "del-legacy")
        assert client_neg.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._wtd_op(["legacy-0"]),
        ]

        # Unlabeled scale-down: 3 of 4 -> replicas 0; 1 of 8 -> replicas 1.
        for reps, n_pods, del_ids, exp_rep in (
            (1, 4, ["u-0", "u-1", "u-2"], 0),
            (2, 8, ["u-0"], 1),
        ):
            prov_u, client_u = self._make_tpu_group_provider(
                reps, 0, [_pod(f"u-{i}") for i in range(n_pods)]
            )
            prov_u.terminate(del_ids, f"leg-{len(del_ids)}")
            assert client_u.get_patches("rayclusters/test") == [
                self._rv_op(),
                self._rep_op(exp_rep),
                self._wtd_op(del_ids),
            ]

        # Unlabeled scale-up preserves partial unlabeled replicas via ceil units.
        prov_up, client_up = self._make_tpu_group_provider(
            1, 0, [_pod(f"u-{i}") for i in range(7)]
        )
        prov_up.launch({"tpu-group": 4}, "leg-up")
        assert client_up.get_patches("rayclusters/test") == [
            self._rv_op(),
            self._rep_op(3),
        ]
        assert prov_up.poll_errors() == []

    def test_reconcile_step_single_sync_and_untargeted_group_isolation(self):
        """A reconcile step fetches CR + pods once across multiple calls and leaves
        untargeted or zero-count groups untouched."""
        prov, client = self._make_kuberay_provider(
            [self._wg("cpu", 5, max_r=10), self._wg("tpu-a", 0, max_r=5, hosts=4)], []
        )
        ctx = ReconcileStepContext(
            known_cloud_instance_ids={"head-0"}, unclaimed_replicas_by_lid={"tpu-a": {}}
        )
        with prov.reconcile_step(ctx):
            assert prov.get_node_types_with_pending_deletes() == set()
            prov.launch({"cpu": 0, "tpu-a": 4}, "rep-req-1")
            prov.launch({"tpu-a": 4}, "rep-req-2")
        assert len(client.get_calls) == 2
        assert client.patch_history == [
            [self._rv_op(), self._rep_op(1, 1)],
            [self._rv_op(), self._rep_op(2, 1)],
        ]
        assert prov.poll_errors() == []

    def test_reconcile_step_max_replicas_and_pending_delete_group_isolation(self):
        """In-step launches respect maxReplicas with partial existing replicas, and
        pending deletes isolate only the affected worker group."""
        _pod = self._make_multihost_pod
        prov2, client2 = self._make_kuberay_provider(
            [self._wg("tpu-a", 2, min_r=1, max_r=3, hosts=4)],
            [
                *(_pod(f"r0-{i}", group="tpu-a", rep="rep-0") for i in range(3)),
                *(_pod(f"r1-{i}", group="tpu-a", rep="rep-1") for i in range(4)),
            ],
        )
        known2 = {
            "head-0",
            *(f"r0-{i}" for i in range(3)),
            *(f"r1-{i}" for i in range(4)),
        }
        ctx2 = ReconcileStepContext(
            known_cloud_instance_ids=known2, unclaimed_replicas_by_lid={"tpu-a": {}}
        )
        with prov2.reconcile_step(ctx2):
            prov2.launch({"tpu-a": 4}, "heal-req-1")
            assert prov2.poll_errors() == []
            prov2.launch({"tpu-a": 4}, "heal-req-2")
            assert [
                (e.request_id, e.node_type, e.count) for e in prov2.poll_errors()
            ] == [("heal-req-2", "tpu-a", 4)]
        assert client2.patch_history == [[self._rv_op(), self._rep_op(3)]]

        prov3, client3 = self._make_kuberay_provider(
            [
                self._wg("tpu-a", 1, max_r=4, hosts=2, wtd=["a-0"]),
                self._wg("tpu-b", 1, max_r=4, hosts=2),
            ],
            [
                _pod("a-0", group="tpu-a", rep="ra-0"),
                _pod("a-1", group="tpu-a", rep="ra-0"),
                _pod("b-0", group="tpu-b", rep="rb-0"),
                _pod("b-1", group="tpu-b", rep="rb-0"),
            ],
        )
        assert prov3.get_node_types_with_pending_deletes() == {"tpu-a"}
        assert prov3.get_node_types_with_pending_deletes({"b-0"}) == {"tpu-a", "tpu-b"}
        prov3.launch({"tpu-b": 2}, "b-up")
        assert prov3.poll_errors() == [] and client3.patch_history[-1] == [
            self._rv_op(),
            self._rep_op(2, 1),
        ]
        prov3.launch({"tpu-a": 2}, "a-up")
        assert [(e.request_id, e.node_type, e.count) for e in prov3.poll_errors()] == [
            ("a-up", "tpu-a", 2)
        ]
        prov3.terminate(["a-1"], "a-del")
        assert [e.cloud_instance_id for e in prov3.poll_errors()] == ["a-1"]
        prov3.terminate(["b-0"], "b-del")
        assert prov3.poll_errors() == []

    def test_reconcile_step_legacy_multihost_and_invalid_num_of_hosts(self):
        """Legacy numOfHosts>1 groups preserve additive launches, and numOfHosts<=0
        fails both launches and terminations cleanly without patching workersToDelete."""
        _pod = self._make_multihost_pod
        prov4, client4 = self._make_kuberay_provider(
            [self._wg("tpu-a", 0, max_r=5, hosts=4)], []
        )
        with prov4.reconcile_step(
            ReconcileStepContext(known_cloud_instance_ids={"head-0"})
        ):
            prov4.launch({"tpu-a": 4}, "legacy-1")
            prov4.launch({"tpu-a": 4}, "legacy-2")
        assert client4.patch_history == [
            [self._rv_op(), self._rep_op(1)],
            [self._rv_op(), self._rep_op(2)],
        ]

        # Split sub-replica launches (1 + 3) accumulate across in-flight request_ids.
        prov_sp, client_sp = self._make_kuberay_provider(
            [self._wg("tpu-a", 0, max_r=5, hosts=4)], []
        )
        ctx_sp = ReconcileStepContext(
            known_cloud_instance_ids={"head-0"},
            single_host_in_flight={"tpu-a": {"split-1": 1}},
        )
        with prov_sp.reconcile_step(ctx_sp):
            prov_sp.launch({"tpu-a": 3}, "split-2")
        assert prov_sp.poll_errors() == [] and client_sp.patch_history == [
            [self._rv_op(), self._rep_op(1)]
        ]

        # Invalid numOfHosts <= 0 fails both launch and terminate closed; None defaults to 1.
        for raw_hosts in (0, -1, None):
            for in_step in (False, True):
                with self.subTest(numOfHosts=raw_hosts, in_step=in_step):
                    if raw_hosts is None:
                        p, c = self._make_kuberay_provider(
                            [self._wg("cpu-none", 0, max_r=5, hosts=None)], []
                        )
                        ctx = ReconcileStepContext(known_cloud_instance_ids={"head-0"})
                        if in_step:
                            with p.reconcile_step(ctx):
                                p.launch({"cpu-none": 2}, "none-hosts")
                        else:
                            p.launch({"cpu-none": 2}, "none-hosts")
                        assert p.poll_errors() == [] and c.patch_history == [
                            [self._rv_op(), self._rep_op(2)]
                        ]
                        continue

                    p, c = self._make_kuberay_provider(
                        [self._wg("tpu-a", 2, max_r=5, hosts=raw_hosts)],
                        [_pod("bad-0", group="tpu-a"), _pod("bad-1", group="tpu-a")],
                    )
                    ctx = ReconcileStepContext(
                        known_cloud_instance_ids={"head-0", "bad-0", "bad-1"}
                    )
                    if in_step:
                        with p.reconcile_step(ctx):
                            p.launch({"tpu-a": 4}, "bad-hosts")
                    else:
                        p.launch({"tpu-a": 4}, "bad-hosts")
                    assert c.patch_history == []
                    assert [
                        (e.request_id, e.node_type, e.count) for e in p.poll_errors()
                    ] == [("bad-hosts", "tpu-a", 4)]

                    if in_step:
                        with p.reconcile_step(ctx):
                            p.terminate(["bad-0"], "bad-term")
                    else:
                        p.terminate(["bad-0"], "bad-term")
                    assert c.patch_history == []
                    errs = p.poll_errors()
                    assert len(errs) == 1 and isinstance(errs[0], TerminateNodeError)
                    assert (errs[0].cloud_instance_id, errs[0].request_id) == (
                        "bad-0",
                        "bad-term",
                    )

        # Mixed multi-group terminate rejects invalid group while terminating sibling.
        prov_mix, client_mix = self._make_kuberay_provider(
            [
                self._wg("bad-grp", 1, max_r=5, hosts=0),
                self._wg("good-grp", 2, max_r=5, hosts=1),
            ],
            [
                _pod("bad-a", group="bad-grp"),
                _pod("good-a", group="good-grp"),
                _pod("good-b", group="good-grp"),
            ],
        )
        ctx_m = ReconcileStepContext(
            known_cloud_instance_ids={"head-0", "bad-a", "good-a", "good-b"}
        )
        with prov_mix.reconcile_step(ctx_m):
            prov_mix.terminate(["bad-a", "good-a"], "mix-term")
        assert client_mix.patch_history == [
            [self._rv_op(), self._rep_op(1, 1), self._wtd_op(["good-a"], 1)]
        ]
        assert [e.cloud_instance_id for e in prov_mix.poll_errors()] == ["bad-a"]

    def test_reconcile_step_intra_tick_pod_deduplication(self):
        """Intra-tick newly materialized pods deduplicate against in-flight counts,
        replayed multi-host request_ids are excluded from prior_reps, and unlabeled
        multi-host backfills scale cleanly without LaunchNodeError."""
        _pod = self._make_multihost_pod
        prov7, client7 = self._make_kuberay_provider(
            [self._wg("cpu", 1, max_r=5), self._wg("tpu-a", 2, max_r=5, hosts=4)],
            [
                _pod("cpu-new", group="cpu"),
                _pod("tpu-new-0", group="tpu-a", rep="rep-new"),
                _pod("u-0", group="tpu-a"),
                _pod("u-1", group="tpu-a"),
                _pod("u-new-same-rep", group="tpu-a"),
            ],
        )
        ctx7 = ReconcileStepContext(
            known_cloud_instance_ids={"head-0", "u-0", "u-1"},
            single_host_in_flight={"cpu": {"cpu-in-flight": 1}},
            unclaimed_replicas_by_lid={"tpu-a": {"tpu-in-flight": 1, "tpu-next": 1}},
        )
        with prov7.reconcile_step(ctx7):
            prov7.launch({"cpu": 1}, "cpu-next")
            prov7.launch({"tpu-a": 4}, "tpu-next")
        assert client7.patch_history == [
            [self._rv_op(), self._rep_op(2, 0)],
            [self._rv_op(), self._rep_op(3, 1)],
        ]

        # Unlabeled 1-pod backfill at 11/12 pods scales 2 -> 3 cleanly.
        prov_bf, client_bf = self._make_tpu_group_provider(
            2, 0, [_pod(f"u-{i}") for i in range(11)], max_rep=3, num_of_hosts=4
        )
        ctx_bf = ReconcileStepContext(
            known_cloud_instance_ids=set(prov_bf.get_non_terminated()),
            unclaimed_replicas_by_lid={"tpu-group": {}},
        )
        with prov_bf.reconcile_step(ctx_bf):
            prov_bf.launch({"tpu-group": 1}, "bf-1")
        assert prov_bf.poll_errors() == [] and client_bf.patch_history == [
            [self._rv_op(), self._rep_op(3)]
        ]

    def test_reconcile_step_not_older_than_and_rv_rollback(self):
        """In-step sync forwards the last pod-list resourceVersion with NotOlderThan
        and recovers cleanly when API-server resourceVersion rolls back (e.g. etcd restore)."""
        _pod = self._make_multihost_pod
        prov, client = self._make_kuberay_provider(
            [self._wg("cpu", 5)], [_pod(f"cpu-{i}", group="cpu") for i in range(5)]
        )
        client.set_rv("10")
        known = set(prov.get_non_terminated())
        client.get_calls.clear()
        with prov.reconcile_step(ReconcileStepContext(known_cloud_instance_ids=known)):
            prov.launch({"cpu": 1}, "scale-6")
        assert any(
            "resourceVersion=10&resourceVersionMatch=NotOlderThan" in p
            for p in client.pod_paths()
        )
        assert client.patch_history == [[self._rv_op(), self._rep_op(6)]]

        # RV rollback (5000 -> 4000) raises once, clears _last_pod_list_rv, and succeeds.
        prov_rb, client_rb = self._make_kuberay_provider(
            [self._wg("cpu", 2)], [_pod(f"cpu-{i}", group="cpu") for i in range(2)]
        )
        client_rb.set_rv("5000")
        known_rb = set(prov_rb.get_non_terminated())
        assert prov_rb._last_pod_list_rv == "5000"
        client_rb.set_rv("4000")
        client_rb.strict_rv = True
        with prov_rb.reconcile_step(
            ReconcileStepContext(known_cloud_instance_ids=known_rb)
        ):
            prov_rb.launch({"cpu": 1}, "rb-fail")
            assert len(prov_rb.poll_errors()) == 1 and prov_rb._last_pod_list_rv is None
            prov_rb.launch({"cpu": 1}, "rb-ok")
        assert client_rb.rv_checks == [(5000, 4000)]
        assert prov_rb._last_pod_list_rv == "4000"
        assert client_rb.replica_patches() == [3]

    def test_reconcile_step_preserves_user_cr_replicas_scale(self):
        """User increases to CR spec.replicas before operator creates pods are preserved
        across both single-host and multi-host in-step launches and terminations."""
        _pod = self._make_multihost_pod
        for cold_start in (True, False):
            for action, expected in (("launch", 7), ("terminate", 4)):
                prov, client = self._make_kuberay_provider(
                    [self._wg("cpu", 6 if cold_start else 2)],
                    [_pod(f"cpu-{i}", group="cpu") for i in range(2)],
                )
                known = set(prov.get_non_terminated())
                if not cold_start:
                    client.wg()["replicas"] = 6
                with prov.reconcile_step(
                    ReconcileStepContext(known_cloud_instance_ids=known)
                ):
                    if action == "launch":
                        prov.launch({"cpu": 1}, "u-l1")
                    else:
                        prov.terminate(["cpu-0", "cpu-1"], "u-t1")
                assert client.replica_patches() == [expected]

        for action, expected in (("launch", 4), ("terminate", 2)):
            prov_mh, client_mh = self._make_kuberay_provider(
                [self._wg("tpu", 1, max_r=6, hosts=4)],
                [_pod(f"tpu-{i}", group="tpu", rep="rep-0") for i in range(4)],
            )
            known_mh = set(prov_mh.get_non_terminated())
            client_mh.wg()["replicas"] = 3
            ctx_mh = ReconcileStepContext(
                known_cloud_instance_ids=known_mh, unclaimed_replicas_by_lid={"tpu": {}}
            )
            with prov_mh.reconcile_step(ctx_mh):
                if action == "launch":
                    prov_mh.launch({"tpu": 4}, "mh-l1")
                else:
                    prov_mh.terminate(["tpu-0"], "mh-t1")
            assert client_mh.replica_patches() == [expected]

        # Counter-case 1: genuine operator deletion advances RV 10 -> 11 -> no patch.
        prov_del, client_del = self._make_kuberay_provider(
            [self._wg("cpu", 5)], [_pod(f"cpu-{i}", group="cpu") for i in range(5)]
        )
        client_del.set_rv("10")
        known_del = set(prov_del.get_non_terminated())
        client_del.set_rv("11")
        client_del.rm_pods("cpu-4")
        with prov_del.reconcile_step(
            ReconcileStepContext(known_cloud_instance_ids=known_del)
        ):
            prov_del.launch({"cpu": 1}, "refill-5")
        assert client_del.patch_history == []

        # Counter-case 2: pod with deletionTimestamp dropped even without RV advance.
        prov_ts, client_ts = self._make_kuberay_provider(
            [self._wg("cpu", 5)], [_pod(f"cpu-{i}", group="cpu") for i in range(5)]
        )
        client_ts.set_rv("10")
        known_ts = set(prov_ts.get_non_terminated())
        for p in client_ts._pod_list["items"]:
            if p["metadata"]["name"] == "cpu-4":
                p["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        with prov_ts.reconcile_step(
            ReconcileStepContext(known_cloud_instance_ids=known_ts)
        ):
            prov_ts.launch({"cpu": 1}, "refill-ts")
        assert client_ts.patch_history == []

    def test_reconcile_step_noop_standalone_sibling_patch_and_replay_rejection(self):
        """Preserves external user CR scale-ups after cold-start no-op launches,
        avoids double-counting standalone launches, preserves concurrent user edits on
        unpatched sibling groups during PATCH, handles external CR decreases, and
        retains partial maxReplicas rejections across idempotent request_id replays."""
        # 1. Cold-start no-op launch + user scale-up (2 -> 5 -> 6) and decrease (6 -> 2 -> 3).
        prov_n, client_n = self._make_kuberay_provider(
            [self._wg("cpu", 2, min_r=2)], []
        )
        with prov_n.reconcile_step(
            ReconcileStepContext(set(prov_n.get_non_terminated()))
        ):
            prov_n.launch({"cpu": 2}, "noop-0")
        assert client_n.patch_history == []
        client_n.wg()["replicas"] = 5
        ctx1 = ReconcileStepContext(
            set(prov_n.get_non_terminated()),
            single_host_in_flight={"cpu": {"noop-0": 2}},
        )
        with prov_n.reconcile_step(ctx1):
            prov_n.launch({"cpu": 1}, "step-1")
        assert client_n.replica_patches() == [6]

        client_n.patch_history.clear()
        client_n.wg()["replicas"] = 2
        ctx2 = ReconcileStepContext(
            set(prov_n.get_non_terminated()),
            single_host_in_flight={"cpu": {"noop-0": 2}},
        )
        with prov_n.reconcile_step(ctx2):
            prov_n.launch({"cpu": 1}, "step-after-dec")
        assert client_n.replica_patches() == [3]

        # 2. Standalone launch(2) followed by in-step launch(2) patches to 4 (not 6).
        prov_sa, client_sa = self._make_kuberay_provider([self._wg("cpu", 0)], [])
        prov_sa.launch({"cpu": 2}, "sa-0")
        ctx_sa = ReconcileStepContext(
            set(prov_sa.get_non_terminated()),
            single_host_in_flight={"cpu": {"sa-0": 2}},
        )
        with prov_sa.reconcile_step(ctx_sa):
            prov_sa.launch({"cpu": 2}, "sa-step-1")
        assert client_sa.replica_patches() == [2, 4]

        # 3. Concurrent external CR scale-up on sibling "gpu" during PATCH is preserved.
        prov_sib, client_sib = self._make_kuberay_provider(
            [self._wg("cpu", 0), self._wg("gpu", 0)], []
        )
        client_sib.on_patch = lambda c, _p, _ops: c.wg(1).__setitem__("replicas", 4)
        with prov_sib.reconcile_step(
            ReconcileStepContext(set(prov_sib.get_non_terminated()))
        ):
            prov_sib.launch({"cpu": 1}, "cpu-1")
        client_sib.on_patch = None
        ctx_sib = ReconcileStepContext(
            set(prov_sib.get_non_terminated()),
            single_host_in_flight={"cpu": {"cpu-1": 1}},
        )
        with prov_sib.reconcile_step(ctx_sib):
            prov_sib.launch({"gpu": 1}, "gpu-1")
        assert client_sib.replica_path_patches() == [
            ("/spec/workerGroupSpecs/0/replicas", 1),
            ("/spec/workerGroupSpecs/1/replicas", 5),
        ]

        # 4. Replaying request_id after partial maxReplicas=2 rejection retains accepted=2.
        prov_rep, client_rep = self._make_kuberay_provider(
            [self._wg("cpu", 0, max_r=2)], []
        )
        with prov_rep.reconcile_step(
            ReconcileStepContext(set(prov_rep.get_non_terminated()))
        ):
            prov_rep.launch({"cpu": 4}, "req-cap")
            errs = prov_rep.poll_errors()
            assert len(errs) == 1 and errs[0].count == 2
            prov_rep.launch({"cpu": 4}, "req-cap")
            prov_rep._ray_cluster["spec"]["workerGroupSpecs"][0]["maxReplicas"] = 6
            prov_rep.launch({"cpu": 1}, "req-more")
        assert client_rep.replica_patches() == [2, 3]

    def test_single_host_timeout_replay_clamping_and_live_min_replicas_update(self):
        """Verify:
        1. Replaying a shared single-host request_id on partial timeout retry
           clamps to the retried shape rather than re-adding materialized pods
           or co-launched sibling single-host worker groups.
        2. Live RayCluster updates raising minReplicas alongside replicas do
           not credit minReplicas capacity to _external_unmaterialized, while
           surplus external replicas above minReplicas remain preserved."""
        _pod = self._make_multihost_pod
        prov_sh, client_sh = self._make_kuberay_provider(
            [self._wg("sh-a", 0), self._wg("sh-b", 0)], []
        )
        with prov_sh.reconcile_step(
            ReconcileStepContext(set(prov_sh.get_non_terminated()))
        ):
            prov_sh.launch({"sh-a": 2, "sh-b": 3}, "L1")
        assert prov_sh._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 2
        assert prov_sh._ray_cluster["spec"]["workerGroupSpecs"][1]["replicas"] == 3

        client_sh._pod_list["items"].extend(
            [
                _pod("sh-a-0", group="sh-a"),
                *(_pod(f"sh-b-{i}", group="sh-b") for i in range(3)),
            ]
        )
        client_sh.set_rv("2")
        with prov_sh.reconcile_step(
            ReconcileStepContext(set(prov_sh.get_non_terminated()))
        ):
            prov_sh.launch({"sh-a": 1}, "L1")
            prov_sh.launch({"sh-a": 1, "sh-b": 1}, "L2")
        assert prov_sh._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 3
        assert prov_sh._ray_cluster["spec"]["workerGroupSpecs"][1]["replicas"] == 4

        # 2. Live RayCluster update raising minReplicas alongside replicas.
        prov_min, client_min = self._make_kuberay_provider(
            [self._wg("cpu", 0), self._wg("tpu", 0, hosts=4)], []
        )
        prov_min.get_non_terminated()
        client_min.wg(0).update(minReplicas=2, replicas=2)
        client_min.wg(1).update(minReplicas=1, replicas=3)
        known_min = set(prov_min.get_non_terminated())
        assert prov_min._external_unmaterialized["cpu"] == 0
        assert prov_min._external_unmaterialized["tpu"] == 8
        ctx_min = ReconcileStepContext(
            known_cloud_instance_ids=known_min, unclaimed_replicas_by_lid={"tpu": {}}
        )
        with prov_min.reconcile_step(ctx_min):
            prov_min.launch({"cpu": 2}, "min-cpu")
            prov_min.launch({"tpu": 4}, "min-tpu")
        assert prov_min._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 2
        assert prov_min._ray_cluster["spec"]["workerGroupSpecs"][1]["replicas"] == 3

    def test_bounded_request_and_pre_step_lid_history(self):
        """Request IDs and pre-step launch IDs stay FIFO-bounded and prune retired entries."""
        _pod = self._make_multihost_pod
        prov, _ = self._make_kuberay_provider(
            [self._wg("cpu", 2, max_r=20), self._wg("tpu", 4, max_r=20, hosts=4)],
            [_pod(f"cpu-pod-{i}", group="cpu") for i in range(2)],
        )
        prov._max_tracked_request_entries = 3
        known = set(prov.get_non_terminated())

        # 1-2. Below cap (zero evictions) then exceeding cap (FIFO eviction).
        prov.launch({"cpu": 1}, "req-0")
        prov.launch({"cpu": 1}, "req-1")
        assert list(prov._requests) == ["req-0", "req-1"]
        assert list(prov._accepted_launch_workers) == ["req-0", "req-1"]

        prov.launch({"cpu": 1}, "req-2")
        prov.launch({"cpu": 1}, "req-3")
        prov.terminate(["cpu-pod-0"], "term-4")
        assert list(prov._requests) == ["req-2", "req-3", "term-4"]
        assert len(prov._accepted_launch_workers) <= 3
        assert "req-0" not in prov._requests and "req-1" not in prov._requests

        # 3. Pre-step claimed lids: no double subtraction and immediate pruning.
        assert prov._external_unmaterialized["tpu"] == 16
        step_ctx = ReconcileStepContext(
            known,
            unclaimed_replicas_by_lid={
                "tpu": {"lid-a": 1, "lid-b": 1, "lid-c": 1, "lid-d": 1}
            },
        )
        with prov.reconcile_step(step_ctx):
            assert prov._external_unmaterialized["tpu"] == 0
            assert len(prov._claimed_pre_step_lids) == 4
            assert ("tpu", "lid-a") in prov._claimed_pre_step_lids
            assert ("tpu", "lid-d") in prov._claimed_pre_step_lids
            prov.update_reconcile_step(
                ReconcileStepContext(
                    known,
                    unclaimed_replicas_by_lid={
                        "tpu": {"lid-b": 1, "lid-c": 1, "lid-d": 1}
                    },
                )
            )
            assert prov._external_unmaterialized["tpu"] == 0
        with prov.reconcile_step(
            ReconcileStepContext(known, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            assert len(prov._claimed_pre_step_lids) == 0

        # 4. FIFO eviction of an active pre-step lid retains _claimed_pre_step_lids.
        prov_f, client_f = self._make_kuberay_provider(
            [self._wg("ga", 2, max_r=3, hosts=8), self._wg("gb", 0, max_r=4, hosts=4)],
            [],
        )
        prov_f._max_tracked_request_entries = 4
        known_f = set(prov_f.get_non_terminated())
        assert prov_f._external_unmaterialized["ga"] == 16
        ctx_f = ReconcileStepContext(
            known_f, unclaimed_replicas_by_lid={"ga": {"lid-pre-0": 1}}
        )
        with prov_f.reconcile_step(ctx_f):
            assert prov_f._external_unmaterialized["ga"] == 8
            prov_f.launch_many(
                {
                    "lid-pre-0": {"ga": 8},
                    "lid-0": {"ga": 8},
                    **{f"lid-{i}": {"gb": 4} for i in range(1, 5)},
                }
            )
            assert "lid-pre-0" not in prov_f._requests
            assert ("ga", "lid-pre-0") in prov_f._claimed_pre_step_lids
            assert prov_f._external_unmaterialized["ga"] == 8
            assert prov_f._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 3
            assert self._rep_op(3, 0) in client_f.patch_history[-1]

    def test_launch_many_coalesces_multihost_scale_up_and_rolls_back_atomically(self):
        """Verify KubeRayProvider.launch_many coalesces N replica UUIDs into one PATCH,
        rolls back bounded dict and external-CR state atomically on 409 Conflict without
        a GET/LIST storm, and accumulates replicas correctly for standalone callers."""
        # 1. 25 distinct 4-host replica UUIDs coalesce into 1 atomic HTTP PATCH.
        prov, client = self._make_kuberay_provider(
            [self._wg("tpu-4h", 0, max_r=50, hosts=4)], []
        )
        ctx = ReconcileStepContext(
            set(prov.get_non_terminated()), unclaimed_replicas_by_lid={"tpu-4h": {}}
        )
        with prov.reconcile_step(ctx):
            CloudInstanceUpdater(prov).notify(self._req_events("rep", 25, "tpu-4h"))
        assert client.patch_history == [[self._rv_op(), self._rep_op(25)]]
        assert isinstance(prov._requests, dict) and len(prov._requests) == 25
        assert prov.poll_errors() == []

        # 2. 409 Conflict on a 20-replica batch rolls back atomically and retries cleanly.
        prov_e, client_e = self._make_kuberay_provider(
            [self._wg("tpu-4h", 0, max_r=50, hosts=4)], []
        )
        prov_e._max_tracked_request_entries = 16
        known_e = set(prov_e.get_non_terminated())
        assert prov_e._last_seen_cr_workers == {"tpu-4h": 0}
        client_e.fail_patch_error = RuntimeError(
            "409 Conflict: object has been modified"
        )
        events_20 = self._req_events("fail", 20, "tpu-4h", im_prefix="im-f")
        with prov_e.reconcile_step(
            ReconcileStepContext(known_e, unclaimed_replicas_by_lid={"tpu-4h": {}})
        ):
            gets_before = len(client_e.get_calls)
            CloudInstanceUpdater(prov_e).notify(events_20)
            gets_after = len(client_e.get_calls)

        assert len(client_e.patch_history) == 1 and gets_after - gets_before <= 2
        assert prov_e._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 0
        assert prov_e._last_seen_cr_workers == {"tpu-4h": 0}
        assert isinstance(prov_e._requests, dict) and len(prov_e._requests) == 0
        assert isinstance(prov_e._claimed_pre_step_lids, dict)
        errs_20 = prov_e.poll_errors()
        assert len(errs_20) == 20
        assert {e.request_id for e in errs_20} == {f"fail-{i}" for i in range(20)}
        assert all(e.count == 4 and e.node_type == "tpu-4h" for e in errs_20)

        # External scale-up after rolled-back 409 is still detected; retry stays bounded.
        client_e.fail_patch_error = None
        client_e.wg()["replicas"] = 2
        known_r = set(prov_e.get_non_terminated())
        assert prov_e._external_unmaterialized["tpu-4h"] == 8
        with prov_e.reconcile_step(
            ReconcileStepContext(known_r, unclaimed_replicas_by_lid={"tpu-4h": {}})
        ):
            CloudInstanceUpdater(prov_e).notify(events_20)
        assert len(client_e.patch_history) == 2 and client_e.patch_history[-1] == [
            self._rv_op(),
            self._rep_op(22),
        ]
        assert isinstance(prov_e._requests, dict) and len(prov_e._requests) == 16

        # 3. Standalone launch_many outside reconcile_step with capped sibling group.
        _pod = self._make_multihost_pod
        prov_m, client_m = self._make_kuberay_provider(
            [
                self._wg("capped", 1, max_r=1, hosts=4),
                self._wg("scalable", 1, min_r=1, max_r=10, hosts=4),
            ],
            [_pod(f"cap-p-{h}", group="capped", rep="capped-rep-0") for h in range(4)],
        )
        mix_events = self._req_events(
            "cap", 1, "capped", im_prefix="c"
        ) + self._req_events("sc", 3, "scalable", im_prefix="s")
        gets_before = len(client_m.get_calls)
        CloudInstanceUpdater(prov_m).notify(mix_events)
        assert (
            prov_m._active_step is None and len(client_m.get_calls) - gets_before <= 2
        )
        assert client_m.patch_history == [[self._rv_op(), self._rep_op(4, 1)]]
        assert [(e.request_id, e.node_type, e.count) for e in prov_m.poll_errors()] == [
            ("cap-0", "capped", 4)
        ]

    def test_active_pre_step_lids_exceeding_cap_and_single_request_launch_many(self):
        """Active pre-step LIDs are never FIFO-evicted and single-request launch_many
        preserves untargeted worker groups."""
        _pod = self._make_multihost_pod
        wgs1 = [
            self._wg("ga", 1, max_r=6, hosts=2),
            self._wg("gb", 3, max_r=3, hosts=8),
        ]
        pods1 = [_pod(f"pa-0-{h}", group="ga", rep="ga-r0") for h in range(2)] + [
            _pod(f"pb-{r}-{h}", group="gb", rep=f"gb-r{r}")
            for r in range(3)
            for h in range(8)
        ]
        p_fast, c_fast = self._make_kuberay_provider(
            copy.deepcopy(wgs1), copy.deepcopy(pods1)
        )
        p_seq, c_seq = self._make_kuberay_provider(
            copy.deepcopy(wgs1), copy.deepcopy(pods1)
        )
        p_fast._max_tracked_request_entries = p_seq._max_tracked_request_entries = 3
        known = set(p_fast.get_non_terminated())
        p_seq.get_non_terminated()

        ctx1 = ReconcileStepContext(
            known,
            unclaimed_replicas_by_lid={"ga": {"pre-a-0": 1, "pre-a-1": 1}, "gb": {}},
        )
        with p_fast.reconcile_step(ctx1), p_seq.reconcile_step(ctx1):
            pass

        c_fast.wg()["replicas"] = c_seq.wg()["replicas"] = 5
        known = set(p_fast.get_non_terminated())
        p_seq.get_non_terminated()
        assert (
            p_fast._external_unmaterialized["ga"]
            == p_seq._external_unmaterialized["ga"]
            == 8
        )

        ctx2 = ReconcileStepContext(
            known,
            unclaimed_replicas_by_lid={
                "ga": {"pre-a-0": 1, "pre-a-1": 1},
                "gb": {"pre-b-0": 1, "pre-b-1": 1},
            },
        )
        batch = {
            "pre-a-0": {"ga": 2},
            "pre-a-1": {"ga": 2},
            "req-2-0": {"ga": 2},
            "req-2-1": {"gb": 16},
            "req-2-2": {"gb": 8},
        }
        with p_fast.reconcile_step(ctx2):
            p_fast.launch_many(batch)
        with p_seq.reconcile_step(ctx2):
            for rid, sh in batch.items():
                p_seq.launch(shape=sh, request_id=rid)
        assert (
            p_fast._external_unmaterialized["ga"]
            == p_seq._external_unmaterialized["ga"]
            == 8
        )

        # 2. RG-4: standalone 1-request launch_many preserves untargeted groups.
        wgs4 = [
            self._wg("ga", 2, max_r=4, hosts=2),
            self._wg("gb", 0, max_r=4, hosts=4),
        ]
        pods4 = [_pod(f"pa-0-{h}", group="ga", rep="ga-r0") for h in range(2)]
        p1, c1 = self._make_kuberay_provider(copy.deepcopy(wgs4), copy.deepcopy(pods4))
        p2, c2 = self._make_kuberay_provider(copy.deepcopy(wgs4), copy.deepcopy(pods4))
        ctx4 = ReconcileStepContext(
            set(p1.get_non_terminated()),
            unclaimed_replicas_by_lid={"ga": {"pre-a": 1}, "gb": {}},
        )
        p2.get_non_terminated()
        with p1.reconcile_step(ctx4), p2.reconcile_step(ctx4):
            pass
        p1.launch_many({"r1": {"gb": 4}})
        p2.launch_many({"r1": {"gb": 4}, "r2": {"gb": 4}})
        assert p1._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 2
        assert p2._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 2
        for c in (c1, c2):
            assert all(
                op["path"] != "/spec/workerGroupSpecs/0/replicas"
                for patch in c.patch_history
                for op in patch
            )

    def test_launch_many_rollback_does_not_mutate_shared_client_cr(self):
        """A transient PATCH failure in launch_many must not mutate the shared CR
        dict returned by k8s_api_client.get() so the next retry sends the patch."""
        prov, client = self._make_kuberay_provider(
            [self._wg("tpu-4h", 0, max_r=2, hosts=4)], []
        )
        ctx = ReconcileStepContext(
            set(prov.get_non_terminated()), unclaimed_replicas_by_lid={"tpu-4h": {}}
        )
        client.fail_patch_error = RuntimeError("409 Conflict")
        with prov.reconcile_step(ctx):
            prov.launch_many({"req-0": {"tpu-4h": 4}, "req-1": {"tpu-4h": 4}})
        assert client.wg()["replicas"] == 0
        assert prov._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 0
        assert len(prov.poll_errors()) == 2

        client.fail_patch_error = None
        with prov.reconcile_step(ctx):
            prov.launch_many({"req-0": {"tpu-4h": 4}, "req-1": {"tpu-4h": 4}})
        assert len(client.patch_history) == 2 and client.patch_history[-1] == [
            self._rv_op(),
            self._rep_op(2),
        ]
        assert prov._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 2
        assert prov.poll_errors() == []

    def test_reconcile_step_untargeted_group_upward_sync_only(self):
        """Untargeted worker groups in reconcile_step sync spec.replicas upward to
        max(minReplicas, observed) (Buildkite #77950 e2e sequence) without ever
        scaling downward or mutating groups with pending deletes or capped excess."""
        _pod = self._make_multihost_pod
        # 1. Exact e2e failure sequence: small-group minReplicas bumped to 2 while
        # spec.replicas=1 and KubeRay materialized pod 2; fake-gpu-group launches.
        prov, client = self._make_kuberay_provider(
            [
                self._wg("small-group", 1, min_r=2, max_r=300),
                self._wg("fake-gpu-group", 0, min_r=0, max_r=1),
            ],
            [
                _pod("small-0", group="small-group"),
                _pod("small-1", group="small-group"),
            ],
        )
        known = set(prov.get_non_terminated())
        with prov.reconcile_step(ReconcileStepContext(known_cloud_instance_ids=known)):
            prov.launch_many({"gpu-req": {"fake-gpu-group": 1}})
        assert client.replica_path_patches() == [
            ("/spec/workerGroupSpecs/0/replicas", 2),
            ("/spec/workerGroupSpecs/1/replicas", 1),
        ]
        assert prov._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 2
        assert prov._ray_cluster["spec"]["workerGroupSpecs"][1]["replicas"] == 1
        assert prov._external_unmaterialized["small-group"] == 0
        assert prov.poll_errors() == []

        # 2. Multi-host untargeted group with minReplicas=2 > replicas=1 also syncs
        # upward, while an untargeted group with replicas=5 > observed=0 is NEVER
        # scaled downward and a pending-delete group is untouched.
        prov_mh, client_mh = self._make_kuberay_provider(
            [
                self._wg("tpu-up", 1, min_r=2, max_r=4, hosts=4),
                self._wg("cpu-no-down", 5, min_r=0, max_r=10),
                self._wg("cpu-del", 1, min_r=2, max_r=10, wtd=["del-0"]),
                self._wg("cpu-target", 0, min_r=0, max_r=10),
            ],
            [
                *(_pod(f"tu-0-{h}", group="tpu-up", rep="r0") for h in range(4)),
                *(_pod(f"tu-1-{h}", group="tpu-up", rep="r1") for h in range(4)),
                _pod("del-0", group="cpu-del"),
                _pod("del-1", group="cpu-del"),
            ],
        )
        known_mh = set(prov_mh.get_non_terminated())
        ctx_mh = ReconcileStepContext(
            known_cloud_instance_ids=known_mh,
            unclaimed_replicas_by_lid={"tpu-up": {}},
        )
        with prov_mh.reconcile_step(ctx_mh):
            prov_mh.launch({"cpu-target": 1}, "launch-target")
        assert client_mh.replica_path_patches() == [
            ("/spec/workerGroupSpecs/0/replicas", 2),
            ("/spec/workerGroupSpecs/3/replicas", 1),
        ]
        assert prov_mh._ray_cluster["spec"]["workerGroupSpecs"][1]["replicas"] == 5
        assert prov_mh._ray_cluster["spec"]["workerGroupSpecs"][2]["replicas"] == 1
        assert prov_mh.poll_errors() == []

        # 3. Negative counter-cases:
        #    (a) Untargeted group with replicas=3 > maxReplicas=1 is NOT scaled down.
        #    (b) Untargeted group with replicas=0, maxReplicas=1, observed=2 caps upward
        #        sync at maxReplicas=1 without error.
        #    (c) Untargeted multi-host group with replicas=1 and 1 degraded + 1 healthy
        #        replacement overlap does NOT overshoot to 2.
        prov_neg, client_neg = self._make_kuberay_provider(
            [
                self._wg("over-max", 3, min_r=0, max_r=1),
                self._wg("cap-up", 0, min_r=0, max_r=1),
                self._wg("tpu-overlap", 1, min_r=0, max_r=4, hosts=4),
                self._wg("gpu-go", 0, min_r=0, max_r=2),
            ],
            [
                *(_pod(f"om-{i}", group="over-max") for i in range(3)),
                *(_pod(f"cu-{i}", group="cap-up") for i in range(2)),
                *(_pod(f"old-{h}", group="tpu-overlap", rep="r-old") for h in range(3)),
                _pod("old-3", group="tpu-overlap", rep="r-old", deleting=True),
                *(_pod(f"new-{h}", group="tpu-overlap", rep="r-new") for h in range(4)),
            ],
        )
        known_neg = set(prov_neg.get_non_terminated())
        ctx_neg = ReconcileStepContext(
            known_cloud_instance_ids=known_neg,
            unclaimed_replicas_by_lid={"tpu-overlap": {}},
        )
        with prov_neg.reconcile_step(ctx_neg):
            prov_neg.launch({"gpu-go": 1}, "gpu-1")
        assert client_neg.replica_path_patches() == [
            ("/spec/workerGroupSpecs/1/replicas", 1),
            ("/spec/workerGroupSpecs/3/replicas", 1),
        ]
        assert prov_neg._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 3
        assert prov_neg._ray_cluster["spec"]["workerGroupSpecs"][2]["replicas"] == 1
        assert prov_neg.poll_errors() == []

    def test_scaling_patches_include_resource_version_cas_and_retry_on_conflict(self):
        """Scaling JSON patches prepend /metadata/resourceVersion test CAS when present,
        roll back cleanly on stale-RV 422 conflict, retry with fresh RV, and omit the
        test op when CR metadata lacks resourceVersion."""
        _pod = self._make_multihost_pod
        # 1. Stale-RV conflict on launch_many -> atomic rollback -> resync -> retry succeeds.
        prov, client = self._make_kuberay_provider(
            [self._wg("tpu", 0, max_r=6, hosts=4)], []
        )
        client.enforce_cr_rv = True
        client.set_cr_rv("100")
        known = set(prov.get_non_terminated())
        ctx = ReconcileStepContext(
            known_cloud_instance_ids=known, unclaimed_replicas_by_lid={"tpu": {}}
        )
        with prov.reconcile_step(ctx):
            # Sync inside step reads RV=100; simulate concurrent external CR edit
            # bumping replicas 0 -> 1 and RV 100 -> 101 before PATCH lands.
            prov._ensure_synced_for_step()
            client.wg()["replicas"] = 1
            client.set_cr_rv("101")
            prov.launch_many({"r1": {"tpu": 4}, "r2": {"tpu": 4}})

        assert len(client.patch_history) == 1
        assert client.patch_history[0] == [
            self._rv_op("100"),
            self._rep_op(2),
        ]
        errs = prov.poll_errors()
        assert len(errs) == 2
        assert all(isinstance(e, LaunchNodeError) for e in errs)
        assert prov._requests == {}
        assert client.wg()["replicas"] == 1

        # Next tick re-syncs RV=101 and external replicas=1, then coalesces to 3.
        known2 = set(prov.get_non_terminated())
        with prov.reconcile_step(
            ReconcileStepContext(known2, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov.launch_many({"r1": {"tpu": 4}, "r2": {"tpu": 4}})
        assert client.patch_history[-1] == [
            self._rv_op("101"),
            self._rep_op(3),
        ]
        assert client.wg()["replicas"] == 3
        assert client._ray_cluster["metadata"]["resourceVersion"] == "102"
        assert prov.poll_errors() == []

        # 2. Direct launch() and terminate() also emit RV CAS and recover from 422.
        prov_t, client_t = self._make_kuberay_provider(
            [self._wg("cpu", 1, max_r=4)], [_pod("cpu-0", group="cpu")]
        )
        client_t.enforce_cr_rv = True
        client_t.set_cr_rv("200")
        known_t = set(prov_t.get_non_terminated())
        with prov_t.reconcile_step(ReconcileStepContext(known_t)):
            prov_t._ensure_synced_for_step()
            client_t.set_cr_rv("201")
            prov_t.terminate(["cpu-0"], "term-stale")
        assert client_t.patch_history[-1][0] == self._rv_op("200")
        t_errs = prov_t.poll_errors()
        assert len(t_errs) == 1 and isinstance(t_errs[0], TerminateNodeError)
        assert "term-stale" not in prov_t._requests
        assert client_t.wg()["replicas"] == 1

        with prov_t.reconcile_step(ReconcileStepContext(known_t)):
            prov_t.terminate(["cpu-0"], "term-stale")
        assert client_t.patch_history[-1] == [
            self._rv_op("201"),
            self._rep_op(0),
            self._wtd_op(["cpu-0"]),
        ]
        assert client_t.wg()["replicas"] == 0
        assert prov_t.poll_errors() == []

        # 3. Negative counter-case: CR omitting metadata.resourceVersion still patches
        # cleanly without emitting a test op.
        prov_no_rv, client_no_rv = self._make_kuberay_provider(
            [self._wg("cpu", 0, max_r=4)], []
        )
        client_no_rv.enforce_cr_rv = True
        client_no_rv.set_cr_rv(None)
        prov_no_rv.launch({"cpu": 1}, "no-rv-launch")
        assert client_no_rv.patch_history == [[self._rep_op(1)]]
        client_no_rv._pod_list["items"].append(_pod("cpu-0", group="cpu"))
        prov_no_rv.launch_many({"no-rv-batch": {"cpu": 1}})
        assert client_no_rv.patch_history[-1] == [self._rep_op(2)]
        assert prov_no_rv.poll_errors() == []

    def test_multihost_degraded_replica_suppresses_duplicate_launch_without_overshoot(
        self,
    ):
        """Passive S7a: a multi-host replica with a deleting or Failed sibling suppresses
        duplicate replacement launches without decrementing CR.replicas or editing
        workersToDelete, while still scaling genuine excess demand and healthy slices."""
        _pod = self._make_multihost_pod

        # 1. Positive (partial deletion): 3 live pods + 1 deleting pod in rep-0,
        # CR.replicas=1. Launching 1 slice must emit ZERO patches and NOT touch wtd.
        prov_del, client_del = self._make_kuberay_provider(
            [self._wg("tpu", 1, max_r=4, hosts=4)],
            [
                *(_pod(f"p-{h}", group="tpu", rep="rep-0") for h in range(3)),
                _pod("p-3", group="tpu", rep="rep-0", deleting=True),
            ],
        )
        known_del = set(prov_del.get_non_terminated())
        assert "p-3" not in known_del and len(known_del) == 4  # head + 3 surviving
        ctx_del = ReconcileStepContext(
            known_cloud_instance_ids=known_del,
            unclaimed_replicas_by_lid={"tpu": {}},
        )
        with prov_del.reconcile_step(ctx_del):
            prov_del.launch_many({"rep-replace": {"tpu": 4}})
        assert client_del.patch_history == []
        assert prov_del._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 1
        assert (
            prov_del._ray_cluster["spec"]["workerGroupSpecs"][0]
            .get("scaleStrategy", {})
            .get("workersToDelete", [])
            == []
        )
        assert prov_del.poll_errors() == []

        # 2. Positive (Failed phase sibling): 3 Running + 1 Failed pod in rep-0.
        prov_fail, client_fail = self._make_kuberay_provider(
            [self._wg("tpu", 1, max_r=4, hosts=4)],
            [
                *(_pod(f"p-{h}", group="tpu", rep="rep-0") for h in range(3)),
                _pod("p-3", group="tpu", rep="rep-0", phase="Failed"),
            ],
        )
        known_fail = set(prov_fail.get_non_terminated())
        assert "p-3" not in known_fail and len(known_fail) == 4
        ctx_fail = ReconcileStepContext(
            known_cloud_instance_ids=known_fail,
            unclaimed_replicas_by_lid={"tpu": {}},
        )
        with prov_fail.reconcile_step(ctx_fail):
            prov_fail.launch({"tpu": 4}, "rep-replace-failed")
        assert client_fail.patch_history == []
        assert prov_fail._ray_cluster["spec"]["workerGroupSpecs"][0]["replicas"] == 1
        assert prov_fail.poll_errors() == []

        # 3. Negative counter-case (genuine demand above healthy + replacing launches):
        # 1 healthy (rep-0) + 1 degraded (rep-1), CR.replicas=2. Demand for 2 slices
        # suppresses only the 1 replacing slice and patches CR.replicas 2 -> 3 (not 4).
        prov_ex, client_ex = self._make_kuberay_provider(
            [self._wg("tpu", 2, max_r=6, hosts=4)],
            [
                *(_pod(f"h-{h}", group="tpu", rep="rep-0") for h in range(4)),
                *(_pod(f"d-{h}", group="tpu", rep="rep-1") for h in range(3)),
                _pod("d-3", group="tpu", rep="rep-1", deleting=True),
            ],
        )
        known_ex = set(prov_ex.get_non_terminated())
        ctx_ex = ReconcileStepContext(
            known_cloud_instance_ids=known_ex,
            unclaimed_replicas_by_lid={"tpu": {}},
        )
        with prov_ex.reconcile_step(ctx_ex):
            prov_ex.launch_many({"req-a": {"tpu": 4}, "req-b": {"tpu": 4}})
        assert client_ex.replica_patches() == [3]
        assert prov_ex.poll_errors() == []

        # 4. Negative counter-case (healthy slices NOT suppressed & recovery resumes):
        # Once rep-0 completes replacement with healthy 4-pod rep-1, normal scale-up
        # from 1 -> 2 is NOT suppressed.
        client_del._pod_list["items"] = [
            _pod("head-0", kind="head", group="headgroup"),
            *(_pod(f"q-{h}", group="tpu", rep="rep-1") for h in range(4)),
        ]
        client_del.set_rv("2")
        known_rec = set(prov_del.get_non_terminated())
        with prov_del.reconcile_step(
            ReconcileStepContext(known_rec, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov_del.launch({"tpu": 4}, "scale-after-recovery")
        assert client_del.replica_patches() == [2]
        assert prov_del.poll_errors() == []

        # 5. Negative counter-case (all old pods terminated cleanly -> normal launches):
        prov_gone, client_gone = self._make_kuberay_provider(
            [self._wg("tpu", 1, max_r=4, hosts=4)],
            [_pod(f"g-{h}", group="tpu", rep="rep-0", deleting=True) for h in range(4)],
        )
        known_gone = set(prov_gone.get_non_terminated())
        assert known_gone == {"head-0"}
        with prov_gone.reconcile_step(
            ReconcileStepContext(known_gone, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov_gone.launch_many({"r-slot1": {"tpu": 4}, "r-slot2": {"tpu": 4}})
        assert client_gone.replica_patches() == [2]
        assert prov_gone.poll_errors() == []

        # 6. Negative counter-case (single-host group with Failed/deleting sibling is
        # NOT suppressed).
        prov_sh, client_sh = self._make_kuberay_provider(
            [self._wg("cpu", 2, max_r=4)],
            [
                _pod("c-0", group="cpu"),
                _pod("c-1", group="cpu", phase="Failed"),
            ],
        )
        known_sh = set(prov_sh.get_non_terminated())
        assert "c-1" in known_sh
        with prov_sh.reconcile_step(ReconcileStepContext(known_sh)):
            prov_sh.launch({"cpu": 1}, "cpu-up")
        assert client_sh.replica_patches() == [3]
        assert prov_sh.poll_errors() == []

    def test_initialize_scale_request_avoids_deepcopying_cached_instances(self):
        """launch_many reads _cached_instances directly without deepcopying per request
        and never mutates cached CloudInstance entries."""
        _pod = self._make_multihost_pod
        prov, client = self._make_kuberay_provider(
            [self._wg("tpu", 1, max_r=20, hosts=4)],
            [_pod(f"p-{h}", group="tpu", rep="rep-0") for h in range(4)],
        )
        known = set(prov.get_non_terminated())
        snapshot_before = copy.deepcopy(prov._cached_instances)
        orig_deepcopy = copy.deepcopy
        cached_deepcopy_calls = 0

        def tracking_deepcopy(x, *args, **kwargs):
            nonlocal cached_deepcopy_calls
            if x is prov._cached_instances:
                cached_deepcopy_calls += 1
            return orig_deepcopy(x, *args, **kwargs)

        ctx = ReconcileStepContext(
            known_cloud_instance_ids=known, unclaimed_replicas_by_lid={"tpu": {}}
        )
        with prov.reconcile_step(ctx):
            with mock.patch(
                "ray.autoscaler.v2.instance_manager.cloud_providers.kuberay."
                "cloud_provider.copy.deepcopy",
                side_effect=tracking_deepcopy,
            ):
                prov.launch_many({f"req-{i}": {"tpu": 4} for i in range(10)})
        assert cached_deepcopy_calls == 0
        assert prov._cached_instances == snapshot_before
        assert client.replica_patches() == [11]
        assert prov.poll_errors() == []

    def test_stale_over_max_replicas_clamp_coalescing_cas_and_boundaries(self):
        """Downward clamp coalesces with sibling launches, honors RV CAS 422 retry,
        skips GETs on normal idle ticks, respects minReplicas > maxReplicas, and
        guards degraded slices with > maxReplicas live replicas."""
        _pod = self._make_multihost_pod
        # 1. Coalesces untargeted over-max clamp into a sibling group's launch patch
        # and clears phantom _external_unmaterialized capacity.
        prov, client = self._make_kuberay_provider(
            [
                self._wg("tpu", 2, min_r=0, max_r=1, hosts=4),
                self._wg("cpu", 0, min_r=0, max_r=4),
            ],
            [_pod(f"p-{h}", group="tpu", rep="rep-0") for h in range(4)],
        )
        known = set(prov.get_non_terminated())
        assert prov._external_unmaterialized["tpu"] == 4
        with prov.reconcile_step(
            ReconcileStepContext(known, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov.launch_many({"cpu-req": {"cpu": 1}})
            gets_after_launch = len(client.get_calls)
            prov.reconcile_over_max_replicas()
            # Already clamped by sibling launch; zero extra GETs or patches.
            assert len(client.get_calls) == gets_after_launch
        assert len(client.patch_history) == 1
        assert client.replica_path_patches() == [
            ("/spec/workerGroupSpecs/0/replicas", 1),
            ("/spec/workerGroupSpecs/1/replicas", 1),
        ]
        assert prov._external_unmaterialized["tpu"] == 0

        # 2. RV CAS 422 conflict on reconcile_over_max_replicas does not raise and
        # converges cleanly on retry next tick.
        prov_rv, client_rv = self._make_kuberay_provider(
            [self._wg("tpu", 2, min_r=0, max_r=1, hosts=4)],
            [_pod(f"p-{h}", group="tpu", rep="rep-0") for h in range(4)],
        )
        client_rv.enforce_cr_rv = True
        client_rv.set_cr_rv("50")
        known_rv = set(prov_rv.get_non_terminated())
        with prov_rv.reconcile_step(
            ReconcileStepContext(known_rv, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov_rv._ensure_synced_for_step()
            client_rv.set_cr_rv("51")
            prov_rv.reconcile_over_max_replicas()
        assert client_rv.wg()["replicas"] == 2
        assert client_rv.patch_history == [[self._rv_op("50"), self._rep_op(1)]]

        with prov_rv.reconcile_step(
            ReconcileStepContext(known_rv, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov_rv.reconcile_over_max_replicas()
        assert client_rv.wg()["replicas"] == 1
        assert client_rv.patch_history[-1] == [self._rv_op("51"), self._rep_op(1)]

        # 3. Normal idle tick (replicas <= maxReplicas) issues zero GETs and zero patches.
        gets_before = len(client_rv.get_calls)
        patches_before = len(client_rv.patch_history)
        with prov_rv.reconcile_step(
            ReconcileStepContext(known_rv, unclaimed_replicas_by_lid={"tpu": {}})
        ):
            prov_rv.reconcile_over_max_replicas()
        assert len(client_rv.get_calls) == gets_before
        assert len(client_rv.patch_history) == patches_before

        # 4. Degraded slice boundaries and minReplicas > maxReplicas floor:
        #    (a) 1 degraded slice (3 live + 1 deleting) with replicas=2, max=1 -> clamps to 1
        #        (preserving the 1 in-place replacement slot).
        #    (b) 1 healthy + 1 degraded (2 observed live reps > max=1) -> does NOT clamp.
        #    (c) minReplicas=2 > maxReplicas=1 with replicas=2 -> no-op (respects minReplicas).
        prov_b, client_b = self._make_kuberay_provider(
            [
                self._wg("tpu-deg-1", 2, min_r=0, max_r=1, hosts=4),
                self._wg("tpu-deg-2", 2, min_r=0, max_r=1, hosts=4),
                self._wg("min-gt-max", 2, min_r=2, max_r=1, hosts=1),
            ],
            [
                *(_pod(f"d1-{h}", group="tpu-deg-1", rep="r1") for h in range(3)),
                _pod("d1-3", group="tpu-deg-1", rep="r1", deleting=True),
                *(_pod(f"h2-{h}", group="tpu-deg-2", rep="rh") for h in range(4)),
                *(_pod(f"d2-{h}", group="tpu-deg-2", rep="rd") for h in range(3)),
                _pod("d2-3", group="tpu-deg-2", rep="rd", deleting=True),
                _pod("m-0", group="min-gt-max"),
            ],
        )
        known_b = set(prov_b.get_non_terminated())
        with prov_b.reconcile_step(ReconcileStepContext(known_b)):
            prov_b.reconcile_over_max_replicas()
        assert client_b.replica_path_patches() == [
            ("/spec/workerGroupSpecs/0/replicas", 1)
        ]
        assert prov_b._ray_cluster["spec"]["workerGroupSpecs"][1]["replicas"] == 2
        assert prov_b._ray_cluster["spec"]["workerGroupSpecs"][2]["replicas"] == 2


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
