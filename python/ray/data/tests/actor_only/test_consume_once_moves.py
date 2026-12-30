"""Moves (``_consume_once=True``) between the operators of an actor-only dataset.

Each test runs a real multi-node cluster, because Ray Core only moves a block that
crosses nodes. The driver runs on a head node without CPUs, so every block lives on
a worker node::

    node_a: read, producer  ──block──►  another node: consumer

The consumer waits on a signal, so a test can look at the cluster, or remove a node,
while blocks are on the consumer's node.
"""

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Tuple, cast

import numpy as np
import pytest

import ray
from ray._common.test_utils import SignalActor, wait_for_condition
from ray._private.internal_api import node_stats
from ray.cluster_utils import Cluster
from ray.job_config import JobConfig
from ray.tests.conftest import ray_start_cluster  # noqa: F401
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

MiB = 1024 * 1024
NUM_ROWS = 24
NODE_A_NUM_CPUS = 10
# Too many for node_a, so the consumer always runs on another node.
CONSUMER_NUM_CPUS = NODE_A_NUM_CPUS + 1
# Leaves plenty of CPUs for the other actors.
CONSUMER_NODE_NUM_CPUS = 2 * CONSUMER_NUM_CPUS
TIMEOUT_S = 60


def _num_primary_copies(node_id: str) -> int:
    for node in ray.nodes():
        if node["NodeID"] == node_id:
            return node_stats(
                node["NodeManagerAddress"], node["NodeManagerPort"], False
            ).store_stats.num_object_store_primary_copies
    raise AssertionError(f"node {node_id} not found")


def _start_cluster(
    cluster: Cluster, *, num_consumer_nodes: int, data_reconstruction: bool
) -> Tuple[Any, List[Any]]:
    """Start the head node, node_a and the nodes that fit the consumer.

    Args:
        cluster: The empty cluster.
        num_consumer_nodes: The number of nodes that fit the consumer.
        data_reconstruction: Whether Ray Data, not Ray Core, reconstructs lost blocks.

    Returns:
        node_a and the list of consumer nodes.
    """
    cluster.add_node(num_cpus=0)
    ray.init(
        address=cluster.address,
        # Ray Data reconstructs lost blocks only if Ray Core doesn't.
        job_config=JobConfig(
            _disable_job_level_lineage_reconstruction=data_reconstruction
        ),
    )
    node_a = cluster.add_node(num_cpus=NODE_A_NUM_CPUS)
    consumer_nodes = [
        cluster.add_node(num_cpus=CONSUMER_NODE_NUM_CPUS)
        for _ in range(num_consumer_nodes)
    ]
    cluster.wait_for_nodes()
    return node_a, consumer_nodes


@ray.remote(num_cpus=0)
class _Recorder:
    """Records which node runs the consumer, and how often each row is produced."""

    def __init__(self):
        self._consumer_node_id = None
        self._num_produced = {}

    def on_consume(self, node_id):
        self._consumer_node_id = node_id

    def on_produce(self, row_id):
        self._num_produced[row_id] = self._num_produced.get(row_id, 0) + 1

    def consumer_node_id(self):
        return self._consumer_node_id

    def num_produced(self):
        return self._num_produced


def _pipeline(*, node_a, signal, recorder, num_tasks: int = 4):
    def produce(batch):
        for row_id in batch["id"]:
            ray.get(recorder.on_produce.remote(int(row_id)))
            yield {"id": [row_id], "payload": np.zeros((1, MiB), dtype=np.uint8)}

    def consume(batch):
        ray.get(recorder.on_consume.remote(ray.get_runtime_context().get_node_id()))
        ray.get(signal.wait.remote())
        return {"id": batch["id"]}

    return (
        ray.data.range(NUM_ROWS, override_num_blocks=num_tasks)
        .map_batches(
            produce,
            batch_size=None,
            num_cpus=1,
            # A small limit, so an actor that loses output room soon gets stuck.
            compute=ray.data.ActorPoolStrategy(size=1, max_num_outputs_per_actor=2),
            scheduling_strategy=NodeAffinitySchedulingStrategy(
                node_a.node_id, soft=False
            ),
        )
        .map_batches(
            consume,
            batch_size=None,
            num_cpus=CONSUMER_NUM_CPUS,
            compute=ray.data.ActorPoolStrategy(size=1),
        )
    )


@pytest.mark.parametrize("move", [True, False])
def test_consumer_node_takes_over_moved_blocks(
    ray_start_cluster, restore_data_context, move  # noqa: F811
):
    restore_data_context._actor_backend_enable_move = move
    # One block per row.
    restore_data_context.target_max_block_size = MiB
    node_a, (node_b,) = _start_cluster(
        ray_start_cluster, num_consumer_nodes=1, data_reconstruction=False
    )
    signal, recorder = (
        cast(Any, SignalActor).options(num_cpus=0).remote(),
        cast(Any, _Recorder).remote(),
    )
    ds = _pipeline(node_a=node_a, signal=signal, recorder=recorder)
    primary_before = _num_primary_copies(node_b.node_id)

    with ThreadPoolExecutor(1) as executor:
        rows = executor.submit(ds.take_all)
        try:
            wait_for_condition(
                lambda: cast(int, ray.get(signal.cur_num_waiters.remote())) >= 1,
                timeout=TIMEOUT_S,
            )
            # Only a move makes the consumer's copy the primary copy.
            num_moved = _num_primary_copies(node_b.node_id) - primary_before
            assert (num_moved > 0) == move, num_moved
        finally:
            ray.get(signal.send.remote())
        assert sorted(row["id"] for row in rows.result(TIMEOUT_S)) == list(
            range(NUM_ROWS)
        )


@pytest.mark.parametrize("move", [True, False])
def test_dataset_survives_consumer_node_loss(
    ray_start_cluster, restore_data_context, move  # noqa: F811
):
    """Lineage reconstruction rebuilds the blocks that moved to a lost node."""
    restore_data_context._actor_backend_enable_move = move
    restore_data_context.target_max_block_size = MiB
    node_a, consumer_nodes = _start_cluster(
        ray_start_cluster, num_consumer_nodes=2, data_reconstruction=True
    )
    # On node_a, so the signal and the recorder survive.
    on_node_a = NodeAffinitySchedulingStrategy(node_a.node_id, soft=False)
    signal = (
        cast(Any, SignalActor)
        .options(num_cpus=0, scheduling_strategy=on_node_a)
        .remote()
    )
    recorder = cast(Any, _Recorder).options(scheduling_strategy=on_node_a).remote()
    ds = _pipeline(node_a=node_a, signal=signal, recorder=recorder)

    with ThreadPoolExecutor(1) as executor:
        rows = executor.submit(ds.take_all)
        try:
            wait_for_condition(
                lambda: cast(int, ray.get(signal.cur_num_waiters.remote())) >= 1,
                timeout=TIMEOUT_S,
            )
            lost_node_id = ray.get(recorder.consumer_node_id.remote())
            (lost_node,) = [n for n in consumer_nodes if n.node_id == lost_node_id]
            ray_start_cluster.remove_node(lost_node, allow_graceful=False)
        finally:
            ray.get(signal.send.remote())
        assert sorted(row["id"] for row in rows.result(TIMEOUT_S)) == list(
            range(NUM_ROWS)
        )


def test_rerun_of_completed_task_keeps_output_room(
    ray_start_cluster, restore_data_context  # noqa: F811
):
    """Ray Core re-runs a completed producer task to rebuild a block that moved to a
    lost node. The re-run must not use up the producer's output room again, or the
    producer can never yield again."""
    restore_data_context._actor_backend_enable_move = True
    restore_data_context.target_max_block_size = MiB
    # The dataset outlives the consumer's tasks on the lost node.
    restore_data_context.max_errored_blocks = -1
    node_a, consumer_nodes = _start_cluster(
        ray_start_cluster, num_consumer_nodes=2, data_reconstruction=False
    )
    on_node_a = NodeAffinitySchedulingStrategy(node_a.node_id, soft=False)
    signal = (
        cast(Any, SignalActor)
        .options(num_cpus=0, scheduling_strategy=on_node_a)
        .remote()
    )
    recorder = cast(Any, _Recorder).options(scheduling_strategy=on_node_a).remote()
    # One block per task, so the first tasks complete long before the node is lost.
    ds = _pipeline(node_a=node_a, signal=signal, recorder=recorder, num_tasks=NUM_ROWS)
    rows: List[Any] = []
    # A daemon thread, so a stuck dataset fails the test and doesn't hang.
    reader = threading.Thread(target=lambda: rows.extend(ds.take_all()), daemon=True)
    reader.start()
    wait_for_condition(
        lambda: cast(int, ray.get(signal.cur_num_waiters.remote())) >= 1,
        timeout=TIMEOUT_S,
    )
    # The sizer gives the consumer one task during warmup. Wait until the producer
    # has filled its room again after that task took the first block.
    wait_for_condition(
        lambda: len(ray.get(recorder.num_produced.remote())) >= 3, timeout=TIMEOUT_S
    )
    lost_node_id = ray.get(recorder.consumer_node_id.remote())
    (lost_node,) = [n for n in consumer_nodes if n.node_id == lost_node_id]
    ray_start_cluster.remove_node(lost_node, allow_graceful=False)
    ray.get(signal.send.remote())
    reader.join(TIMEOUT_S)

    num_produced = cast(Dict[int, int], ray.get(recorder.num_produced.remote()))
    assert not reader.is_alive(), f"Stuck after producing {num_produced}"
    # Guards the test itself: without a re-run, the test checks nothing.
    assert max(num_produced.values()) > 1
    # Only the consumer's tasks on the lost node may lose rows.
    row_ids = [row["id"] for row in rows]
    assert len(row_ids) == len(set(row_ids)) >= NUM_ROWS - 2


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
