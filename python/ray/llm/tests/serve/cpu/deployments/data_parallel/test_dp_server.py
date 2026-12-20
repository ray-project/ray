import asyncio
import os
import sys
import types
from copy import deepcopy
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ray.llm._internal.serve.core.configs.accelerators import TPUConfig
from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.serving_patterns.data_parallel.dp_server import (
    DPServer,
    GangMasterInfoRegistry,
)
from ray.serve.config import (
    GangPlacementStrategy,
    GangRuntimeFailurePolicy,
    GangSchedulingConfig,
)


class TestGetDeploymentOptions:
    """Mirrors test_dp_server.py but verifies gang scheduling config."""

    @pytest.mark.parametrize(
        "data_parallel_size,num_replicas",
        [
            (None, 1),
            (2, None),
            (1, 1),
            (2, 4),
        ],
    )
    def test_num_replicas_dp_validation(self, data_parallel_size, num_replicas):
        engine_kwargs = (
            {}
            if data_parallel_size is None
            else {"data_parallel_size": data_parallel_size}
        )
        deployment_config = (
            {} if num_replicas is None else {"num_replicas": num_replicas}
        )
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            engine_kwargs=deepcopy(engine_kwargs),
            deployment_config=deepcopy(deployment_config),
        )

        opts = DPServer.get_deployment_options(llm_config)
        dp_size = data_parallel_size or 1
        if dp_size > 1:
            expected_replicas = (
                num_replicas * dp_size if num_replicas is not None else dp_size
            )
            assert opts["num_replicas"] == expected_replicas
            assert isinstance(opts["gang_scheduling_config"], GangSchedulingConfig)
            assert opts["gang_scheduling_config"].gang_size == dp_size
            assert (
                opts["gang_scheduling_config"].gang_placement_strategy
                == GangPlacementStrategy.PACK
            )
            assert (
                opts["gang_scheduling_config"].runtime_failure_policy
                == GangRuntimeFailurePolicy.RESTART_GANG
            )
        else:
            assert "gang_scheduling_config" not in opts

    def test_autoscaling_config(self):
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            engine_kwargs={"data_parallel_size": 4},
            deployment_config={
                "autoscaling_config": {
                    "target_ongoing_requests": 10,
                    "min_replicas": 2,
                    "max_replicas": 8,
                    "initial_replicas": 3,
                }
            },
        )
        opts = DPServer.get_deployment_options(llm_config)
        assert isinstance(opts["gang_scheduling_config"], GangSchedulingConfig)
        assert opts["gang_scheduling_config"].gang_size == 4
        # Autoscaling config should have min/max/initial replicas multiplied by dp_size
        autoscaling_config = opts["autoscaling_config"]
        assert autoscaling_config["target_ongoing_requests"] == 10
        assert autoscaling_config["min_replicas"] == 2 * 4
        assert autoscaling_config["max_replicas"] == 8 * 4
        assert autoscaling_config["initial_replicas"] == 3 * 4

    def test_tpu_topology_dp_populates_gang_bundles(self, monkeypatch):
        """DPServer with dp_size > 1 and single-host-per-rank TPU topology populates
        placement_group_bundles so Serve reserves TPU bundles rather than a CPU-only gang PG.
        """
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V6E",
            accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
            engine_kwargs={"data_parallel_size": 4, "tensor_parallel_size": 4},
            deployment_config={
                "placement_group_bundle_label_selector": [
                    {"ray.io/tpu-slice-name": "slice-0"}
                ]
            },
        )

        opts = DPServer.get_deployment_options(llm_config)
        assert opts["num_replicas"] == 4
        assert opts["gang_scheduling_config"].gang_size == 4
        assert "placement_group_strategy" not in opts
        assert opts["placement_group_bundles"] == [
            {"CPU": 1, "GPU": 0, "TPU": 4, "accelerator_type:TPU-V6E": 0.001},
        ]
        assert opts["placement_group_bundle_label_selector"] == [
            {"ray.io/tpu-slice-name": "slice-0"}
        ]

    @pytest.mark.parametrize(
        "topology,chips_per_vm,tp_size,expected_bundles",
        [
            ("4x4", None, 8, 2),
            ("2x4", 4, 8, 2),
        ],
    )
    def test_tpu_topology_dp_rejects_multihost_per_rank(
        self, monkeypatch, topology, chips_per_vm, tp_size, expected_bundles
    ):
        """DPServer with dp_size > 1 and TPU topology rejects multi-host per-rank configs
        (>1 bundle per rank) at deploy time before creating a gang PG.
        """
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V6E",
            accelerator_config=TPUConfig(
                kind="tpu", topology=topology, chips_per_vm=chips_per_vm
            ),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": tp_size},
        )

        with pytest.raises(
            ValueError,
            match=f"single-host per-rank.*got {expected_bundles} bundles per rank",
        ):
            DPServer.get_deployment_options(llm_config)

    def test_tpu_topology_dp_size_one_still_defers_pg(self, monkeypatch):
        """Counter-case: dp_size == 1 does not enable gang scheduling and keeps deferred TPU PG."""
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V6E",
            accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
            engine_kwargs={"data_parallel_size": 1, "tensor_parallel_size": 16},
            deployment_config={
                "placement_group_bundle_label_selector": [
                    {"ray.io/tpu-slice-name": "slice-0"}
                ]
            },
        )

        opts = DPServer.get_deployment_options(llm_config)
        assert "gang_scheduling_config" not in opts
        assert "placement_group_bundles" not in opts
        assert "placement_group_bundle_label_selector" not in opts

    def test_tpu_topology_dp_with_tpu_resource_per_chip(self, monkeypatch):
        """DPServer + TPUConfig(tpu_resource_per_chip=2) computes logical TPU bundles per host."""
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V7X",
            accelerator_config=TPUConfig(
                kind="tpu", topology="2x2x2", tpu_resource_per_chip=2
            ),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": 8},
        )

        opts = DPServer.get_deployment_options(llm_config)
        assert opts["gang_scheduling_config"].gang_size == 2
        assert opts["placement_group_bundles"] == [
            {"CPU": 1, "GPU": 0, "TPU": 8, "accelerator_type:TPU-V7X": 0.001},
        ]


class TestGangMasterInfoRegistry:
    _KV_MODULE = "ray.llm._internal.serve.serving_patterns.data_parallel.dp_server"

    def _make_kv_store(self):
        # Mocks GCS KV store
        store = {}
        return (
            store,
            lambda key, value, overwrite=False: store.__setitem__(key, value),
            lambda key: store.get(key),
            lambda key: store.pop(key, None) is not None,
            lambda key: key in store,
        )

    @patch(f"{_KV_MODULE}._internal_kv_get")
    @patch(f"{_KV_MODULE}._internal_kv_put")
    def test_get_timeout(self, mock_put, mock_get):
        mock_get.return_value = None
        with pytest.raises(TimeoutError, match="Timed out"):
            asyncio.get_event_loop().run_until_complete(
                GangMasterInfoRegistry.get(
                    "gang-missing", timeout=0.5, poll_interval=0.1
                )
            )

    @patch(f"{_KV_MODULE}._internal_kv_get")
    @patch(f"{_KV_MODULE}._internal_kv_put")
    def test_gang_isolation(self, mock_put, mock_get):
        _, fake_put, fake_get, _, _ = self._make_kv_store()
        mock_put.side_effect = fake_put
        mock_get.side_effect = fake_get

        GangMasterInfoRegistry.register("gang-1", "10.0.0.1", 1111, "node-1")
        GangMasterInfoRegistry.register("gang-2", "10.0.0.2", 2222, "node-2")

        loop = asyncio.get_event_loop()
        addr1, port1, node1 = loop.run_until_complete(
            GangMasterInfoRegistry.get("gang-1")
        )
        addr2, port2, node2 = loop.run_until_complete(
            GangMasterInfoRegistry.get("gang-2")
        )

        assert (addr1, port1, node1) == ("10.0.0.1", 1111, "node-1")
        assert (addr2, port2, node2) == ("10.0.0.2", 2222, "node-2")


class TestBundleIndices:
    @pytest.mark.parametrize(
        "engine_kwargs,placement_group_config,dp_rank,sorted_indices,expected",
        [
            # TP=1: 1 bundle per replica, identity ordering
            ({"tensor_parallel_size": 1}, None, 0, list(range(4)), "0"),
            ({"tensor_parallel_size": 1}, None, 3, list(range(4)), "3"),
            (
                {"tensor_parallel_size": 1},
                {"bundles": [{"GPU": 1, "CPU": 1}]},
                2,
                list(range(4)),
                "2",
            ),
            # TP=2: 2 bundles per replica, identity ordering
            ({"tensor_parallel_size": 2}, None, 0, list(range(8)), "0,1"),
            ({"tensor_parallel_size": 2}, None, 2, list(range(8)), "4,5"),
            (
                {"tensor_parallel_size": 2},
                {"bundles": [{"GPU": 1, "CPU": 1}, {"GPU": 1}]},
                1,
                list(range(4)),
                "2,3",
            ),
            # TP=2, PP=2: 4 bundles per replica, identity ordering
            (
                {"tensor_parallel_size": 2, "pipeline_parallel_size": 2},
                None,
                0,
                list(range(8)),
                "0,1,2,3",
            ),
            (
                {"tensor_parallel_size": 2, "pipeline_parallel_size": 2},
                None,
                1,
                list(range(8)),
                "4,5,6,7",
            ),
            # Out-of-order sorted_indices: bundles reordered by node
            ({"tensor_parallel_size": 2}, None, 1, [0, 2, 1, 3], "1,3"),
            ({"tensor_parallel_size": 1}, None, 0, [2, 0, 3, 1], "2"),
        ],
    )
    def test_bundle_indices(
        self, engine_kwargs, placement_group_config, dp_rank, sorted_indices, expected
    ):
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            engine_kwargs=engine_kwargs,
            placement_group_config=placement_group_config,
        )
        engine_config = llm_config.get_engine_config()
        bundles_per_replica = len(engine_config.placement_bundles)

        result = DPServer._compute_bundle_indices(
            dp_rank, bundles_per_replica, sorted_indices
        )
        assert result == expected

    @staticmethod
    def _run_dp_server_init(
        llm_config: LLMConfig,
        *,
        dp_rank: int,
        dp_size: int,
        sorted_indices: list,
    ) -> str:
        """Execute DPServer.__init__ with mocked Serve gang context and return
        the VLLM_RAY_BUNDLE_INDICES written to os.environ.
        """
        fake_ctx = types.SimpleNamespace(
            gang_context=types.SimpleNamespace(
                rank=dp_rank,
                world_size=dp_size,
                gang_id="gang-env-skew",
                pg_name="gang-pg-env-skew",
            )
        )
        fake_runtime_ctx = types.SimpleNamespace(get_node_id=lambda: "node-0")
        dp_mod = "ray.llm._internal.serve.serving_patterns.data_parallel.dp_server"

        with (
            patch(f"{dp_mod}.serve.get_replica_context", return_value=fake_ctx),
            patch(f"{dp_mod}.ray.get_runtime_context", return_value=fake_runtime_ctx),
            patch(f"{dp_mod}.get_address_and_port", return_value=("10.0.0.1", 29500)),
            patch(f"{dp_mod}.GangMasterInfoRegistry.register"),
            patch(
                f"{dp_mod}.GangMasterInfoRegistry.get",
                new=AsyncMock(return_value=("10.0.0.1", 29500, "node-0")),
            ),
            patch(f"{dp_mod}.get_placement_group", return_value=MagicMock()),
            patch(
                f"{dp_mod}.get_bundle_indices_sorted_by_node",
                return_value=sorted_indices,
            ),
            patch(
                f"{dp_mod}.LLMServer.__init__",
                new=AsyncMock(return_value=None),
            ),
        ):

            class _TestDPServer(DPServer):
                def __del__(self):
                    pass

            server = _TestDPServer.__new__(_TestDPServer)
            asyncio.run(server.__init__(llm_config))
        return os.environ["VLLM_RAY_BUNDLE_INDICES"]

    def test_dp_server_init_slices_deployed_gang_pg_when_deploy_unset_replica_two(
        self, monkeypatch
    ):
        """Directly unit-tests the DPServer.__init__ downward-skew bundle-slicing
        invariant on a pre-existing gang PG: given a deployed 4-bundle gang PG
        (2 bundles/rank for dp_size=2) while replica-time RAY_TPU_RESOURCE_PER_CHIP=2
        would recompute 1 bundle/rank, DPServer.__init__ derives bundles_per_replica
        from the deployed gang PG and slices 0,1 and 2,3 instead of shifting to 0 and 1.
        """
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        monkeypatch.delenv("VLLM_RAY_BUNDLE_INDICES", raising=False)

        # Deploy-time env (unset): 2 bundles per rank -> 4-bundle gang PG for dp_size=2.
        deploy_cfg = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V7X",
            accelerator_config=TPUConfig(kind="tpu", topology="2x2x2"),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": 8},
        )
        deploy_engine_cfg = deploy_cfg.get_engine_config()
        assert deploy_engine_cfg is not None
        deploy_bundles_per_rank = len(deploy_engine_cfg.placement_bundles)
        assert deploy_bundles_per_rank == 2
        gang_sorted_indices = list(range(deploy_bundles_per_rank * 2))

        # Replica-time env sets RAY_TPU_RESOURCE_PER_CHIP=2, where recomputing
        # engine_config.placement_bundles would return 1 bundle instead of 2.
        monkeypatch.setenv("RAY_TPU_RESOURCE_PER_CHIP", "2")
        replica_cfg_0 = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V7X",
            accelerator_config=TPUConfig(kind="tpu", topology="2x2x2"),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": 8},
        )
        replica_engine_cfg = replica_cfg_0.get_engine_config()
        assert replica_engine_cfg is not None
        assert len(replica_engine_cfg.placement_bundles) == 1
        replica_cfg_1 = deepcopy(replica_cfg_0)

        rank0_indices = self._run_dp_server_init(
            replica_cfg_0, dp_rank=0, dp_size=2, sorted_indices=gang_sorted_indices
        )
        rank1_indices = self._run_dp_server_init(
            replica_cfg_1, dp_rank=1, dp_size=2, sorted_indices=gang_sorted_indices
        )
        assert rank0_indices == "0,1"
        assert rank1_indices == "2,3"

    def test_dp_server_init_slices_deployed_gang_pg_when_deploy_two_replica_unset(
        self, monkeypatch
    ):
        """Deploy time (RAY_TPU_RESOURCE_PER_CHIP=2 -> 1 bundle/rank, 2 total)
        vs replica time (RAY_TPU_RESOURCE_PER_CHIP unset -> placement_bundles would
        recompute 2 bundles/rank and raise IndexError on rank 1): DPServer slices
        0 and 1 cleanly from the deployed gang PG.
        """
        monkeypatch.setenv("RAY_TPU_RESOURCE_PER_CHIP", "2")
        monkeypatch.delenv("VLLM_RAY_BUNDLE_INDICES", raising=False)

        deploy_cfg = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V7X",
            accelerator_config=TPUConfig(kind="tpu", topology="2x2x2"),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": 8},
        )
        with patch(
            "ray.llm._internal.serve.core.server.llm_server.ray.get_runtime_context",
            return_value=types.SimpleNamespace(runtime_env={}),
        ):
            opts = DPServer.get_deployment_options(deploy_cfg)
        assert len(opts["placement_group_bundles"]) == 1
        gang_sorted_indices = list(range(len(opts["placement_group_bundles"]) * 2))

        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        replica_cfg_0 = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            accelerator_type="TPU-V7X",
            accelerator_config=TPUConfig(kind="tpu", topology="2x2x2"),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": 8},
        )
        replica_engine_cfg = replica_cfg_0.get_engine_config()
        assert replica_engine_cfg is not None
        assert len(replica_engine_cfg.placement_bundles) == 2
        replica_cfg_1 = deepcopy(replica_cfg_0)

        rank0_indices = self._run_dp_server_init(
            replica_cfg_0, dp_rank=0, dp_size=2, sorted_indices=gang_sorted_indices
        )
        rank1_indices = self._run_dp_server_init(
            replica_cfg_1, dp_rank=1, dp_size=2, sorted_indices=gang_sorted_indices
        )
        assert rank0_indices == "0"
        assert rank1_indices == "1"

    @pytest.mark.parametrize("bad_indices", [[], [0, 1, 2]])
    def test_dp_server_init_rejects_non_divisible_gang_pg(
        self, monkeypatch, bad_indices
    ):
        """Negative counter-case: empty or non-divisible gang PG bundle counts raise ValueError."""
        monkeypatch.delenv("VLLM_RAY_BUNDLE_INDICES", raising=False)
        llm_config = LLMConfig(
            model_loading_config=dict(model_id="test_model"),
            engine_kwargs={"data_parallel_size": 2, "tensor_parallel_size": 1},
        )
        with pytest.raises(ValueError, match="not a positive multiple of dp_size=2"):
            self._run_dp_server_init(
                llm_config, dp_rank=0, dp_size=2, sorted_indices=bad_indices
            )


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
