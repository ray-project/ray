# flake8: noqa

# __cuda_ipc_full_example_start__
import torch
import ray
from ray.util.placement_group import placement_group
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy


@ray.remote(num_gpus=0.5)
class MyActor:
    @ray.method(tensor_transport="cuda_ipc")
    def random_tensor(self):
        return torch.randn(1000, 1000, device="cuda")

    def sum(self, tensor: torch.Tensor):
        return torch.sum(tensor).item()


# A bundle with one GPU holds both actors, so they share that GPU.
pg = placement_group([{"CPU": 2, "GPU": 1}])
same_gpu = PlacementGroupSchedulingStrategy(pg, placement_group_bundle_index=0)
sender = MyActor.options(scheduling_strategy=same_gpu).remote()
receiver = MyActor.options(scheduling_strategy=same_gpu).remote()

# The receiver reads the tensor in the sender's GPU memory.
tensor = sender.random_tensor.remote()
print(ray.get(receiver.sum.remote(tensor)))
# __cuda_ipc_full_example_end__

# __cuda_ipc_get_start__
# The driver has no GPU, so get a copy through the object store.
print(ray.get(tensor, _use_object_store=True))
# torch.Tensor(...)
# __cuda_ipc_get_end__
