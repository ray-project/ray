import socket
import time

import pytest
import torch
import torch.distributed as dist

import ray
import ray.experimental.internal_kv as internal_kv
import ray.util.collective as col
from ray.util.collective.collective_group.torch_gloo_collective_group import (
    TorchGLOOGroup as GLOOGroup,
    get_master_address_metadata_key,
)
from ray.util.collective.types import Backend, ReduceOp


@ray.remote
class Worker:
    def __init__(self):
        pass

    def init_gloo_group(
        self, world_size: int, rank: int, group_name: str, gloo_timeout: int = 30000
    ):
        col.init_collective_group(
            world_size, rank, Backend.GLOO, group_name, gloo_timeout
        )
        return True

    def get_gloo_timeout(self, group_name: str) -> int:
        g = col.get_group_handle(group_name)
        # Check if the group is initialized correctly
        assert isinstance(g, GLOOGroup)
        return g._gloo_context.getTimeout()

    def init_torch_distributed(self, world_size: int, rank: int, init_method: str):
        dist.init_process_group(
            "gloo", init_method=init_method, world_size=world_size, rank=rank
        )

    def broadcast_from_rank_0(self, group_name: str, value: int) -> int:
        tensor = torch.tensor([value])
        col.broadcast(tensor, 0, group_name)
        return tensor.item()

    def destroy(self, group_name: str):
        col.destroy_collective_group(group_name)

    def send(self, group_name: str, dst_rank: int, value: int):
        col.send(torch.tensor([value]), dst_rank, group_name)

    def recv(self, group_name: str, src_rank: int) -> int:
        tensor = torch.tensor([0])
        col.recv(tensor, src_rank, group_name)
        return tensor.item()

    def run_complex_ops(self, group_name: str) -> list:
        rank = col.get_rank(group_name)
        value = torch.tensor([complex(rank + 1, rank + 2)])

        broadcast = value.clone()
        col.broadcast(broadcast, 0, group_name)
        allreduce = value.clone()
        col.allreduce(allreduce, group_name)
        reduce = value.clone()
        col.reduce(reduce, 0, group_name)
        allgather = [torch.zeros_like(value) for _ in range(2)]
        col.allgather(allgather, value, group_name)
        received = value.clone()
        if rank == 0:
            col.send(value, 1, group_name)
        else:
            col.recv(received, 0, group_name)
        with pytest.raises(ValueError, match="complex"):
            col.allreduce(value.clone(), group_name, ReduceOp.MAX)

        results = [broadcast, allreduce, reduce, *allgather, received]
        return [t.item() for t in results]


def test_two_groups_in_one_cluster(ray_start_single_node):
    name1 = "name_1"
    name2 = "name_2"
    time1 = 40000
    time2 = 60000
    w1 = Worker.remote()
    ret1 = w1.init_gloo_group.remote(1, 0, name1, time1)
    w2 = Worker.remote()
    ret2 = w2.init_gloo_group.remote(1, 0, name2, time2)
    assert ray.get(ret1)
    assert ray.get(ret2)
    assert ray.get(w1.get_gloo_timeout.remote(name1)) == time1
    assert ray.get(w2.get_gloo_timeout.remote(name2)) == time2


def _init_group(workers, name):
    ray.get(
        [w.init_gloo_group.remote(len(workers), i, name) for i, w in enumerate(workers)]
    )


def _broadcast(workers, name):
    """Every worker sends its rank + 10, so rank 0's value is 10."""
    return ray.get(
        [w.broadcast_from_rank_0.remote(name, i + 10) for i, w in enumerate(workers)]
    )


@pytest.mark.parametrize("destroy_first", [False, True])
def test_groups_with_other_ranks_in_one_process(ray_start_single_node, destroy_first):
    workers = [Worker.remote() for _ in range(2)]
    _init_group(workers, "first")
    assert _broadcast(workers, "first") == [10, 10]
    if destroy_first:
        ray.get([w.destroy.remote("first") for w in workers])

    _init_group(workers[::-1], "second")
    assert _broadcast(workers[::-1], "second") == [10, 10]
    if not destroy_first:
        assert _broadcast(workers, "first") == [10, 10]


def test_groups_with_other_members_in_one_process(ray_start_single_node):
    a, b, c = [Worker.remote() for _ in range(3)]
    _init_group([a, b], "first")
    _init_group([b, c], "second")
    assert _broadcast([a, b], "first") == [10, 10]
    assert _broadcast([b, c], "second") == [10, 10]


def test_group_next_to_torch_distributed(ray_start_single_node, tmp_path):
    a, b, c = [Worker.remote() for _ in range(3)]
    init_method = f"file://{tmp_path}/init"
    ray.get(
        [
            w.init_torch_distributed.remote(2, i, init_method)
            for i, w in enumerate([a, b])
        ]
    )
    _init_group([c, a], "group")
    assert _broadcast([c, a], "group") == [10, 10]


def test_groups_with_different_rank_order(ray_start_single_node):
    a, b = Worker.remote(), Worker.remote()
    _init_group([a, b], "first")
    _init_group([b, a], "second")

    for name, root, other in [("first", a, b), ("second", b, a)]:
        assert _broadcast([root, other], name) == [10, 10], name

        refs = [root.send.remote(name, 1, 3), other.recv.remote(name, 0)]
        assert ray.get(refs, timeout=30) == [None, 3], name


def test_complex_tensors(ray_start_single_node):
    workers = [Worker.remote() for _ in range(2)]
    _init_group(workers, "group")

    results = ray.get([w.run_complex_ops.remote("group") for w in workers], timeout=30)

    first, second, total = 1 + 2j, 2 + 3j, 3 + 5j
    assert results == [
        [first, total, total, first, second, first],
        [first, total, second, first, second, first],
    ]


def test_stale_rendezvous_address(ray_start_single_node):
    with socket.socket() as sock:
        sock.bind(("", 0))
        closed_port = sock.getsockname()[1]
    internal_kv._internal_kv_put(
        get_master_address_metadata_key("group"),
        f"{ray.util.get_node_ip_address()}:{closed_port}",
    )
    a, b = Worker.remote(), Worker.remote()
    ray.get([a.__ray_ready__.remote(), b.__ray_ready__.remote()])

    late = b.init_gloo_group.remote(2, 1, "group")
    # Give rank 1 time to read the address before rank 0 replaces it.
    ray.wait([late], timeout=2)
    first = a.init_gloo_group.remote(2, 0, "group")
    assert ray.get([first, late], timeout=30) == [True, True]


def test_failure_when_initializing(shutdown_only):
    # job1
    ray.init()
    w1 = Worker.remote()
    ret1 = w1.init_gloo_group.remote(2, 0, "name_1")
    ray.wait([ret1], timeout=1)
    time.sleep(5)
    ray.shutdown()

    # job2
    ray.init()
    w2 = Worker.remote()
    ret2 = w2.init_gloo_group.remote(1, 0, "name_1")
    assert ray.get(ret2)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-x", __file__]))
