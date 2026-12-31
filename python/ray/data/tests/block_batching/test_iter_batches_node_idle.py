import gc
import threading
from typing import Any, cast

import pytest

import ray
from ray._common.test_utils import SignalActor
from ray._private.test_utils import wait_for_condition
from ray.autoscaler.v2.sdk import get_cluster_resource_state
from ray.data import ActorPoolStrategy, DataContext


@pytest.fixture
def actor_pool_cluster(ray_start_cluster):
    for _ in range(2):
        ray_start_cluster.add_node(
            num_cpus=1, resources={"encode": 1}, include_dashboard=False
        )
    return ray_start_cluster


@pytest.mark.parametrize(
    "ray_start_cluster",
    [{"num_nodes": 1, "num_cpus": 1, "include_dashboard": False}],
    indirect=True,
)
def test_scaled_down_actor_pool_worker_node_goes_idle_mid_execution(
    actor_pool_cluster, restore_data_context
):
    cluster = actor_pool_cluster

    ctx = DataContext.get_current()
    # Keep both actors until all inputs are dispatched; once inputs are
    # exhausted, the autoscaler force-drains the idle actor (bypassing the
    # regular scale-down debounce) while the straggler is still running.
    ctx.autoscaling_config.actor_pool_util_downscaling_threshold = 0
    ctx.autoscaling_config.actor_pool_util_upscaling_threshold = 0.8
    release = cast(Any, SignalActor).remote()

    class Encode:
        def __call__(self, batch):
            if 0 in batch["id"]:
                ray.get(release.wait.remote())
            return {"blob": [bytes(1 << 20) for _ in batch["id"]]}

    ds = ray.data.range(5, override_num_blocks=5).map_batches(
        Encode,
        batch_size=1,
        num_cpus=1,
        resources={"encode": 1},
        compute=ActorPoolStrategy(
            min_size=1, max_size=2, initial_size=2, max_tasks_in_flight_per_actor=1
        ),
    )
    consumed = []
    errors = []

    def consume():
        try:
            for batch in ds.iter_batches(batch_size=1, prefetch_batches=0):
                consumed.append(1)
                del batch
        except BaseException as exc:
            errors.append(exc)

    gcs_client = cluster.head_node.get_gcs_client()

    def idle_worker():
        gc.collect()
        state = get_cluster_resource_state(gcs_client)
        workers = [
            node for node in state.node_states if node.total_resources.get("encode")
        ]
        empty_workers = [
            node
            for node in workers
            if node.available_resources.get("CPU", 0) == node.total_resources["CPU"]
        ]
        assert len(empty_workers) == 1, "Only the straggler's node should remain busy"
        node = empty_workers[0]
        used = node.total_resources[
            "object_store_memory"
        ] - node.available_resources.get("object_store_memory", 0)
        assert used == 0, f"Scaled-down worker still has pinned primary bytes: {used}"
        assert node.idle_duration_ms > 0, f"Worker is not idle: {node.node_activity}"
        return True

    thread = threading.Thread(target=consume)
    thread.start()
    try:
        wait_for_condition(lambda: len(consumed) == 4 or bool(errors), timeout=30)
        if errors:
            raise errors[0]
        wait_for_condition(idle_worker, timeout=15)
    finally:
        ray.get(release.send.remote())
        thread.join(timeout=10)
    assert not thread.is_alive()
    if errors:
        raise errors[0]
    assert len(consumed) == 5


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
