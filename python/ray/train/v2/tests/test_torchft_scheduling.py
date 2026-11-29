import sys

import pytest

import ray
from ray.cluster_utils import Cluster
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer
from ray.train.v2.torch.torchft_config import TorchftConfig
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


@pytest.fixture
def zero_cpu_head_cluster():
    """Yields a cluster whose head node has no CPUs and one 4-CPU worker node."""
    cluster = Cluster(initialize_head=True, head_node_args={"num_cpus": 0})
    cluster.add_node(num_cpus=4)
    cluster.wait_for_nodes()
    cluster.connect()
    yield cluster
    ray.shutdown()
    cluster.shutdown()


def test_torchft_lighthouse_on_zero_cpu_head_node(zero_cpu_head_cluster):
    """Training starts when the controller runs on a node with no CPUs.

    The Train controller runs on the driver's node and the Lighthouse actor is
    pinned to the controller's node, so the Lighthouse must not reserve a CPU.
    """
    from ray.train.v2.examples.pytorch.torchft_linear_example import train_func

    head_node_id = zero_cpu_head_cluster.head_node.node_id

    # Run the driver on the head node so the controller and Lighthouse land there.
    @ray.remote(
        num_cpus=0,
        scheduling_strategy=NodeAffinitySchedulingStrategy(
            node_id=head_node_id, soft=False
        ),
    )
    def run_trainer():
        trainer = TorchTrainer(
            train_loop_per_worker=train_func,
            train_loop_config={"num_steps": 10},
            scaling_config=ScalingConfig(num_workers=2),
            torch_config=TorchftConfig(
                backend="gloo", lighthouse_kwargs={"min_replicas": 2}
            ),
        )
        return trainer.fit().error

    assert ray.get(run_trainer.remote()) is None


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-x", __file__]))
