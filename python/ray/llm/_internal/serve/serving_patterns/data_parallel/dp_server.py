import asyncio
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple, Type

import ray
from ray import serve
from ray.experimental.internal_kv import (
    _internal_kv_del,
    _internal_kv_get,
    _internal_kv_put,
)
from ray.llm._internal.serve.core.configs.llm_config import LLMConfig
from ray.llm._internal.serve.core.engine.protocol import LLMEngine
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm._internal.serve.utils.lora_serve_utils import LoraModelLoader
from ray.llm._internal.serve.utils.pg_utils import get_bundle_indices_sorted_by_node
from ray.serve.config import (
    AutoscalingConfig,
    GangPlacementStrategy,
    GangRuntimeFailurePolicy,
    GangSchedulingConfig,
)
from ray.util.collective.collective import get_address_and_port
from ray.util.placement_group import get_placement_group

logger = logging.getLogger(__name__)

TIMEOUT_SECONDS = 120
POLL_INTERVAL_SECONDS = 0.5


class GangMasterInfoRegistry:
    """Registry for gang DP master info using GCS KV store."""

    _KEY_PREFIX = "LLMServeRegistry:serve_global:gang_dp_master/"

    @classmethod
    def _make_key(cls, gang_id: str) -> bytes:
        return (cls._KEY_PREFIX + gang_id).encode("utf-8")

    @classmethod
    def register(cls, gang_id: str, address: str, port: int, node_id: str) -> None:
        """Store the DP master info in GCS KV store."""
        key = cls._make_key(gang_id)
        value = json.dumps(
            {"address": address, "port": port, "node_id": node_id}
        ).encode("utf-8")
        _internal_kv_put(key, value, overwrite=True)

    @classmethod
    def unregister(cls, gang_id: str) -> None:
        """Remove the DP master info from GCS KV store."""
        key = cls._make_key(gang_id)
        try:
            _internal_kv_del(key)
        except Exception:
            logger.warning(
                f"Failed to unregister gang master info for gang {gang_id}.",
                exc_info=True,
            )

    @classmethod
    async def get(
        cls,
        gang_id: str,
        timeout: float = TIMEOUT_SECONDS,
        poll_interval: float = POLL_INTERVAL_SECONDS,
    ) -> Tuple[str, int, str]:
        """Retrieve the DP master info for gang_id, polling until available.

        Args:
            gang_id: The ID of the gang.
            timeout: The timeout in seconds.
            poll_interval: The poll interval in seconds.

        Returns:
            A tuple of (address, port, node_id).

        Raises:
            TimeoutError: If the info is not available within timeout_seconds seconds.
        """
        key = cls._make_key(gang_id)
        deadline = time.monotonic() + timeout
        while True:
            data = _internal_kv_get(key)
            if data is not None:
                info = json.loads(data)
                return info["address"], info["port"], info["node_id"]
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out waiting for DP master info for gang {gang_id} "
                    f"after {timeout}s."
                )
            await asyncio.sleep(poll_interval)


class DPServer(LLMServer):
    """Gang-scheduled Data Parallel LLM Server.

    Uses Ray Serve's gang scheduling so that if any replica in a DP group deployment
    fails, the entire group is restarted atomically.
    """

    async def __init__(
        self,
        llm_config: LLMConfig,
        *,
        engine_cls: Optional[Type[LLMEngine]] = None,
        model_downloader: Optional[Type[LoraModelLoader]] = None,
    ):
        ctx = serve.get_replica_context()
        gang_context = ctx.gang_context

        if gang_context is None:
            raise RuntimeError(
                "DPServer requires gang scheduling to be enabled. "
                "Set gang_scheduling_config in the deployment options."
            )

        self.dp_rank = gang_context.rank
        self.gang_id = gang_context.gang_id
        self.dp_size = gang_context.world_size

        logger.info(
            f"DPServer replica initialized: dp_rank={self.dp_rank}, "
            f"dp_size={self.dp_size}, gang_id={self.gang_id}"
        )

        if self.dp_rank == 0:
            self.dp_address, self.dp_rpc_port = get_address_and_port()
            # Record rank 0's node so every replica places vLLM's global rank 0
            # worker (which hosts the distributed rendezvous store) on the same
            # node whose address we advertise below. See the bundle-ordering
            # comment in __init__ for why this matters.
            self.dp_node_id = ray.get_runtime_context().get_node_id()
            GangMasterInfoRegistry.register(
                self.gang_id, self.dp_address, self.dp_rpc_port, self.dp_node_id
            )
            logger.info(
                f"DP rank {self.dp_rank} has set DP master info: "
                f"data_parallel_address={self.dp_address}, "
                f"data_parallel_rpc_port={self.dp_rpc_port}, "
                f"data_parallel_node_id={self.dp_node_id}"
            )
        else:
            timestamp = time.time()
            (
                self.dp_address,
                self.dp_rpc_port,
                self.dp_node_id,
            ) = await GangMasterInfoRegistry.get(self.gang_id)
            logger.info(
                f"DP rank {self.dp_rank} got DP master info: "
                f"data_parallel_address={self.dp_address}, "
                f"data_parallel_rpc_port={self.dp_rpc_port}, "
                f"data_parallel_node_id={self.dp_node_id}, "
                f"waited {time.time() - timestamp:.3f} seconds"
            )

        # Update the engine_kwargs to assign the DP information
        llm_config.update_engine_kwargs(
            data_parallel_rank=self.dp_rank,
            data_parallel_address=self.dp_address,
            data_parallel_rpc_port=self.dp_rpc_port,
        )

        # Direct vLLM to use this replica's bundles within the gang placement group.
        # Gang placement group concatenates per-replica bundles for all ranks, so
        # rank i owns bundles [i*B, i*B+1, ..., i*B+B-1] where B is the number of
        # bundles per DP replica.
        #
        # However, adjacent bundle indices in a placement group don't necessarily
        # map to adjacent physical ranks. We use get_bundle_indices_sorted_by_node
        # to reorder bundle indices so that same-node bundles are adjacent and
        # rank 0's node bundles come first. This prevents us from scattering
        # adjacent TP ranks in the same DP rank across nodes.
        #
        # Ordering rank 0's node first is also required for correctness: vLLM
        # forms a single distributed group across all DP workers whose rendezvous
        # store is hosted by global rank 0 and reached at the advertised
        # data_parallel_address (set above from rank 0's node). vLLM pins global
        # rank 0 to sorted_indices[0], so that bundle must live on the same node
        # whose address we advertised. Sorting by the cluster head node instead
        # (the previous default) breaks this whenever the head node owns no
        # bundles in the gang (e.g. a CPU-only head in a GPU cluster): rank 0
        # then lands on an arbitrary node, the store binds there, and every
        # worker hangs connecting to the wrong (advertised) address until the
        # distributed-init timeout fires and the gang is restarted.
        #
        # Example: dp_size=2, tp_size=2, 2 GPUs per node for simplicity
        #   Gang placement group = [{GPU: 1}, {GPU: 1}, {GPU: 1}, {GPU: 1}]
        #   Physical rank location: ^^N0R0^^  ^^N1R1^^  ^^N0R1^^  ^^N1R0^^
        #   DP placement:           ^^DP0^^^  ^^DP1^^^  ^^DP0^^^  ^^DP1^^^
        #
        # Derive bundles_per_replica from the actual deployed gang placement group
        # rather than recomputing engine_config.placement_bundles in the replica,
        # so env differences between deploy time and replica time (such as
        # RAY_TPU_RESOURCE_PER_CHIP) cannot skew VLLM_RAY_BUNDLE_INDICES.
        pg = get_placement_group(gang_context.pg_name)
        sorted_indices = get_bundle_indices_sorted_by_node(
            pg, driver_node_id=self.dp_node_id
        )
        if not sorted_indices or len(sorted_indices) % self.dp_size != 0:
            raise ValueError(
                f"Gang placement group {gang_context.pg_name!r} has "
                f"{len(sorted_indices)} bundles, which is not a positive multiple "
                f"of dp_size={self.dp_size}."
            )
        bundles_per_replica = len(sorted_indices) // self.dp_size
        os.environ["VLLM_RAY_BUNDLE_INDICES"] = self._compute_bundle_indices(
            self.dp_rank, bundles_per_replica, sorted_indices
        )

        await super().__init__(
            llm_config,
            engine_cls=engine_cls,
            model_downloader=model_downloader,
        )

    @staticmethod
    def _compute_bundle_indices(
        dp_rank: int, bundles_per_replica: int, sorted_indices: List[int]
    ) -> str:
        """Return the VLLM_RAY_BUNDLE_INDICES value for a given DP rank.

        Slices into sorted_indices (bundle indices reordered so that
        same-node bundles are adjacent) to pick the bundles that belong to
        this DP rank.

        Args:
            dp_rank: This replica's data-parallel rank.
            bundles_per_replica: Number of placement-group bundles each DP
                replica owns.
            sorted_indices: Bundle indices sorted by node.

        Returns:
            Comma-separated bundle indices, e.g. "0,2".
        """
        start = dp_rank * bundles_per_replica
        return ",".join(
            str(sorted_indices[start + i]) for i in range(bundles_per_replica)
        )

    @classmethod
    def _should_defer_placement_group(
        cls, llm_config: "LLMConfig", engine_config
    ) -> bool:
        """Gang-scheduled DP deployments must supply placement_group_bundles to Serve
        so the gang placement group reserves accelerator bundles rather than CPU-only
        per-replica bundles.
        """
        dp_size = llm_config.engine_kwargs.get("data_parallel_size", 1)
        if isinstance(dp_size, int) and dp_size > 1:
            return False
        return super()._should_defer_placement_group(llm_config, engine_config)

    @classmethod
    def _get_dp_deferred_engine_config(cls, llm_config: "LLMConfig"):
        """Return engine_config when dp_size > 1 overrides deferred PG creation."""
        dp_size = llm_config.engine_kwargs.get("data_parallel_size", 1)
        if not (
            isinstance(dp_size, int) and not isinstance(dp_size, bool) and dp_size > 1
        ):
            return None
        engine_config = llm_config.get_engine_config()
        if engine_config is not None and super()._should_defer_placement_group(
            llm_config, engine_config
        ):
            return engine_config
        return None

    @classmethod
    def validate_deployment_options(
        cls, llm_config: "LLMConfig", deployment_options: Dict[str, Any]
    ) -> None:
        """Validate effective DP deployment options after merging or overrides."""
        engine_config = cls._get_dp_deferred_engine_config(llm_config)
        if engine_config is None:
            return
        engine_config.accelerator.validate_dp_rank_placement(
            tensor_parallel_size=engine_config.tensor_parallel_degree,
            pipeline_parallel_size=engine_config.pipeline_parallel_degree,
            bundles=deployment_options.get("placement_group_bundles"),
            accelerator_type_str=engine_config.accelerator_type,
            ray_actor_options=deployment_options.get("ray_actor_options"),
        )

    @classmethod
    def get_deployment_options(cls, llm_config: "LLMConfig"):
        dp_size = llm_config.engine_kwargs.get("data_parallel_size", 1)
        if not (isinstance(dp_size, int) and dp_size > 0):
            raise ValueError(
                f"Invalid data_parallel_size: {dp_size}, expecting positive integer."
            )
        engine_config = cls._get_dp_deferred_engine_config(llm_config)
        if engine_config is not None:
            # Validate parallelism degrees before evaluating placement_bundles so
            # bool, float, NaN, or negative values fail before multiplying or
            # generating default bundles.
            engine_config.accelerator.validate_dp_rank_placement(
                tensor_parallel_size=engine_config.tensor_parallel_degree,
                pipeline_parallel_size=engine_config.pipeline_parallel_degree,
                accelerator_type_str=engine_config.accelerator_type,
            )
            # Validate engine worker bundles before actor resources are merged.
            engine_config.accelerator.validate_dp_rank_placement(
                tensor_parallel_size=engine_config.tensor_parallel_degree,
                pipeline_parallel_size=engine_config.pipeline_parallel_degree,
                bundles=engine_config.placement_bundles,
                accelerator_type_str=engine_config.accelerator_type,
            )

        deployment_options = super().get_deployment_options(llm_config)
        if engine_config is not None:
            # Validate effective merged bundles against host capacity and remaining
            # worker accelerator resources after subtracting replica actor demand.
            cls.validate_deployment_options(llm_config, deployment_options)
        if dp_size != 1:
            num_replicas = deployment_options.get("num_replicas")
            has_autoscaling = num_replicas == "auto" or (
                num_replicas is None and "autoscaling_config" in deployment_options
            )
            if has_autoscaling:
                autoscaling_config = AutoscalingConfig.default().dict()
                user_config = deployment_options.get("autoscaling_config")
                if user_config is not None:
                    autoscaling_config.update(user_config)

                logger.warning(
                    "In DP deployment, a replica refers to a DP group. "
                    "Multiplying autoscaling_config's min_replicas, max_replicas, and "
                    f"initial_replicas by data_parallel_size ({dp_size})."
                )
                for key in ["min_replicas", "max_replicas", "initial_replicas"]:
                    if autoscaling_config.get(key) is not None:
                        autoscaling_config[key] *= dp_size

                deployment_options["autoscaling_config"] = autoscaling_config
            elif num_replicas is not None:
                logger.warning(
                    "In DP deployment, num_replicas refers to the number of DP groups. "
                    f"Multiplying num_replicas ({num_replicas}) by data_parallel_size ({dp_size}) "
                    f"to get the total number of serve replicas ({num_replicas * dp_size})."
                )
                deployment_options["num_replicas"] = num_replicas * dp_size
            else:
                deployment_options["num_replicas"] = dp_size

            deployment_options["gang_scheduling_config"] = GangSchedulingConfig(
                gang_size=dp_size,
                gang_placement_strategy=GangPlacementStrategy.PACK,
                runtime_failure_policy=GangRuntimeFailurePolicy.RESTART_GANG,
            )
            # Remove per-replica placement_group_strategy. Ray Serve raises an error
            # if both placement_group_strategy and gang_scheduling_config are provided.
            if "placement_group_strategy" in deployment_options:
                logger.warning(
                    "placement_group_strategy configured in the deployment config is ignored. "
                    "DP deployment uses PACK strategy for scheduling DP groups."
                )
                deployment_options.pop("placement_group_strategy", None)

        return deployment_options
