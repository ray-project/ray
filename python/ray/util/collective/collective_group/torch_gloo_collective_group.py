import logging
import socket
import time
from typing import TYPE_CHECKING, List, Optional, Tuple

import numpy as np
import torch

import ray
import ray.experimental.internal_kv as internal_kv
from ray._common.network_utils import find_free_port, is_ipv6
from ray.util.collective.collective_group.base_collective_group import BaseGroup
from ray.util.collective.types import (
    AllGatherOptions,
    AllReduceOptions,
    Backend,
    BarrierOptions,
    BroadcastOptions,
    RecvOptions,
    ReduceOp,
    ReduceOptions,
    ReduceScatterOptions,
    SendOptions,
)

if TYPE_CHECKING:
    import torch

logger = logging.getLogger(__name__)

try:
    import torch.distributed as dist
    from torch.distributed.constants import default_pg_timeout

    _TORCH_DISTRIBUTED_AVAILABLE = True
    TORCH_REDUCE_OP_MAP = {
        ReduceOp.SUM: dist.ReduceOp.SUM,
        ReduceOp.PRODUCT: dist.ReduceOp.PRODUCT,
        ReduceOp.MIN: dist.ReduceOp.MIN,
        ReduceOp.MAX: dist.ReduceOp.MAX,
    }
except ImportError:
    _TORCH_DISTRIBUTED_AVAILABLE = False
    TORCH_REDUCE_OP_MAP = None


def _view_as_real(tensor: "torch.Tensor") -> "torch.Tensor":
    """GLOO has no complex types, so send the real and imaginary parts."""
    return torch.view_as_real(tensor) if tensor.is_complex() else tensor


def _get_torch_reduce_op(reduce_op: ReduceOp, tensor: "torch.Tensor"):
    if tensor.is_complex() and reduce_op != ReduceOp.SUM:
        raise ValueError(f"GLOO does not support {reduce_op} on complex tensors.")
    return TORCH_REDUCE_OP_MAP[reduce_op]


def get_master_address_metadata_key(group_name: str):
    return f"collective_group_master_address_{group_name}"


def get_address_and_port() -> Tuple[str, int]:
    """Returns the IP address and a free port on this node."""
    addr = ray.util.get_node_ip_address()
    port = find_free_port(socket.AF_INET6 if is_ipv6(addr) else socket.AF_INET)
    return addr, port


def _is_listening(address: bytes) -> bool:
    host, port = address.decode().rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=1):
            return True
    except OSError:
        return False


class TorchGLOOGroup(BaseGroup):
    def __init__(
        self,
        world_size: int,
        rank: int,
        group_name: str,
        gloo_timeout: Optional[int] = None,
    ):
        super().__init__(world_size, rank, group_name)

        # Rendezvous: ensure an address and a port are published in internal_kv.
        self._rendezvous(group_name, rank, gloo_timeout)

        metadata_key = get_master_address_metadata_key(group_name)
        try:
            metadata = internal_kv._internal_kv_get(metadata_key)
        except ValueError:
            raise RuntimeError(
                f"TorchGLOOGroup expected metadata in internal_kv with name `{metadata_key}`. "
                "TorchGLOOGroup should not be instantiated directly. "
                "Use ray.experimental.collective.create_collective_group to create a group."
            )
        if metadata is None:
            raise RuntimeError(
                f"Missing rendezvous metadata for group `{group_name}` under key `{metadata_key}`."
            )
        master_addr, master_port = metadata.decode().rsplit(":", 1)

        # Each group gets a process group of its own. A process has only one default
        # process group, whose ranks are those of the first group, or of the user's
        # own `torch.distributed.init_process_group`.
        self._store = dist.TCPStore(
            master_addr,
            int(master_port),
            world_size,
            is_master=rank == 0,
            timeout=default_pg_timeout,
        )
        self._pg = dist.ProcessGroupGloo(
            self._store, rank, world_size, default_pg_timeout
        )

        # All ranks have joined the store by now, so all have read the metadata.
        if rank == 0:
            try:
                internal_kv._internal_kv_del(metadata_key)
            except Exception as e:
                # Ignore errors during cleanup (e.g., key already deleted)
                logger.warning(
                    f"Failed to delete rendezvous key '{metadata_key}' during init: {e}"
                )

        # Compatibility shim for legacy tests expecting a pygloo context with getTimeout().
        # Store the rendezvous timeout in milliseconds, defaulting to 30000 if unspecified.
        class _GlooCompatContext:
            def __init__(self, timeout_ms: int):
                self._timeout_ms = timeout_ms

            def getTimeout(self) -> int:
                return self._timeout_ms

        self._gloo_context = _GlooCompatContext(
            gloo_timeout if gloo_timeout is not None else 30000
        )

    def _rendezvous(
        self, group_name: str, rank: int, gloo_timeout: Optional[int]
    ) -> None:
        """Rendezvous: ensure a MASTER_ADDR:MASTER_PORT is published in internal_kv.

        Rank 0 publishes the address and port, other ranks wait until it is
        listening there, as an earlier setup that died can leave its address behind.
        """
        metadata_key = get_master_address_metadata_key(group_name)
        if rank == 0:
            addr, port = get_address_and_port()
            internal_kv._internal_kv_put(metadata_key, f"{addr}:{port}")
        else:
            # Wait until rank 0 publishes the metadata or timeout.
            deadline_s = time.time() + (gloo_timeout / 1000.0 if gloo_timeout else 30.0)
            while True:
                meta = internal_kv._internal_kv_get(metadata_key)
                if meta is not None and _is_listening(meta):
                    break
                if time.time() > deadline_s:
                    raise TimeoutError(
                        f"Timed out waiting for GLOO rendezvous metadata for group '{group_name}'."
                    )
                time.sleep(0.05)

    def destroy_group(self):
        """GC the communicators."""
        self._pg = None
        self._store = None

    @classmethod
    def backend(cls):
        """The backend of this collective group."""
        return Backend.GLOO

    @classmethod
    def check_backend_availability(cls) -> bool:
        return _TORCH_DISTRIBUTED_AVAILABLE

    def _check_tensor_input(self, tensor: List["torch.Tensor"]) -> "torch.Tensor":
        """ray.util.collective wraps tensor arguments in a list.
        Accept a single torch.Tensor or numpy.ndarray and unwrap/convert it.
        """
        assert isinstance(tensor, list) and len(tensor) == 1
        t = tensor[0]
        if isinstance(t, torch.Tensor):
            return t
        if isinstance(t, np.ndarray):
            return torch.from_numpy(t)
        raise ValueError(
            f"torch_gloo group only accepts torch.Tensor or numpy.ndarray, received {type(t)}"
        )

    def _check_tensor_list_input(
        self, tensor_list: List[List["torch.Tensor"]]
    ) -> List["torch.Tensor"]:
        """ray.util.collective wraps tensor arguments in a list.
        Accept a single list containing torch.Tensors or numpy.ndarrays and
        unwrap/convert items as needed.
        """
        assert isinstance(tensor_list, list) and len(tensor_list) == 1
        tensor_list = tensor_list[0]
        converted_tensor_list = []
        for tensor in tensor_list:
            if isinstance(tensor, np.ndarray):
                tensor = torch.from_numpy(tensor)
                converted_tensor_list.append(tensor)
            elif isinstance(tensor, torch.Tensor):
                converted_tensor_list.append(tensor)
            else:
                raise ValueError(
                    f"torch_gloo group only accepts torch.Tensor or numpy.ndarray types, received tensor list with value {tensor}"
                )
        return converted_tensor_list

    def allreduce(
        self,
        tensor: List["torch.Tensor"],
        allreduce_options: Optional[AllReduceOptions] = None,
    ) -> None:
        if allreduce_options is None:
            allreduce_options = AllReduceOptions()
        tensor = self._check_tensor_input(tensor)
        self._allreduce(tensor, allreduce_options.reduceOp)

    def _allreduce(self, tensor: "torch.Tensor", reduce_op: ReduceOp) -> None:
        options = dist.AllreduceOptions()
        options.reduceOp = _get_torch_reduce_op(reduce_op, tensor)
        self._pg.allreduce([_view_as_real(tensor)], options).wait()

    def barrier(self, barrier_options=BarrierOptions()) -> None:
        self._pg.barrier().wait()

    def reduce(
        self,
        tensor: List["torch.Tensor"],
        reduce_options: Optional[ReduceOptions] = None,
    ) -> None:
        if reduce_options is None:
            reduce_options = ReduceOptions()
        t = self._check_tensor_input(tensor)
        # Avoid mutating non-root ranks' user tensors to match util.collective semantics.
        if self._rank != reduce_options.root_rank:
            t = t.detach().clone()
        options = dist.ReduceOptions()
        options.reduceOp = _get_torch_reduce_op(reduce_options.reduceOp, t)
        options.rootRank = reduce_options.root_rank
        self._pg.reduce([_view_as_real(t)], options).wait()

    def allgather(
        self,
        tensor_list: List[List["torch.Tensor"]],
        tensor: List["torch.Tensor"],
        allgather_options: Optional[AllGatherOptions] = None,
    ) -> None:
        if allgather_options is None:
            allgather_options = AllGatherOptions()
        tensor_list = self._check_tensor_list_input(tensor_list)
        tensor = self._check_tensor_input(tensor)
        self._pg.allgather(
            [[_view_as_real(t) for t in tensor_list]], [_view_as_real(tensor)]
        ).wait()

    def broadcast(
        self, tensor: List["torch.Tensor"], broadcast_options=BroadcastOptions()
    ) -> None:
        tensor = self._check_tensor_input(tensor)
        options = dist.BroadcastOptions()
        options.rootRank = broadcast_options.root_rank
        options.rootTensor = 0
        self._pg.broadcast([_view_as_real(tensor)], options).wait()

    def reducescatter(
        self,
        output_tensor: List["torch.Tensor"],
        tensor_list: List[List["torch.Tensor"]],
        reducescatter_options: Optional[ReduceScatterOptions] = None,
    ) -> None:
        if reducescatter_options is None:
            reducescatter_options = ReduceScatterOptions()
        tensor_list = self._check_tensor_list_input(tensor_list)
        output_tensor = self._check_tensor_input(output_tensor)
        if output_tensor.shape != tensor_list[self._rank].shape:
            raise ValueError(
                f"Output tensor has wrong shape {output_tensor.shape}, expected {tensor_list[self._rank].shape}"
            )

        # torch.distributed gloo doesn't support reducescatter. Implement a
        # simple version using allreduce.
        for tensor in tensor_list:
            self._allreduce(tensor, reducescatter_options.reduceOp)

        if output_tensor.data_ptr() != tensor_list[self._rank].data_ptr():
            output_tensor.copy_(tensor_list[self._rank])

    def send(self, tensor: List["torch.Tensor"], send_options: SendOptions) -> None:
        tensor = self._check_tensor_input(tensor)
        self._pg.send([_view_as_real(tensor)], send_options.dst_rank, 0).wait()

    def recv(self, tensor: List["torch.Tensor"], recv_options: RecvOptions) -> None:
        tensor = self._check_tensor_input(tensor)
        self._pg.recv([_view_as_real(tensor)], recv_options.src_rank, 0).wait()
