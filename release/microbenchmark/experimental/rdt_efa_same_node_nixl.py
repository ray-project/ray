"""Check that RDT's NIXL transport delivers complete tensors between two GPUs
on one EFA node.

On a node with an EFA device, RDT's NIXL transport uses the LIBFABRIC backend.
libfabric before 2.6.0amzn1.0 (EFA installer before 1.50.0) reports a same-node
GPU-to-GPU read complete before the CUDA copy has finished, so the receiver
reads stale bytes and no error is raised
(https://github.com/ai-dynamo/nixl/issues/2838).

This test sends tensors between two actors on the same node, each with its own
GPU, and fails unless:

- both actors run on one node that exposes an EFA device,
- the NIXL transport used the LIBFABRIC backend, and
- every byte of every received tensor has the value the sender wrote.

Every transfer uses a different fill value, so bytes left over from an earlier
transfer never match.

It needs a multi-GPU node with EFA attached, see compute_efa_gpu_1x4_aws.yaml.
"""
import argparse
import json
import os
import subprocess

import torch

import ray
from ray.experimental.rdt.nixl_tensor_transport import _is_efa_available
from ray.experimental.rdt.util import get_tensor_transport_manager

SIZES = [
    ("1MB", 1 << 20),
    ("256MB", 256 << 20),
    ("1280MB", 1280 << 20),
]


@ray.remote(num_gpus=1, enable_tensor_transport=True)
class GPUActor:
    def send(self, size_in_bytes: int, value: int) -> torch.Tensor:
        return torch.full((size_in_bytes,), value, dtype=torch.uint8, device="cuda")

    def count_wrong_bytes(self, tensor: torch.Tensor, value: int) -> int:
        return int((tensor != value).sum().item())

    def report(self) -> dict:
        """Call after a transfer, so that the NIXL agent exists."""
        with open("/proc/self/maps") as f:
            libfabric = sorted(
                {line.split()[-1] for line in f if "libfabric" in line.split()[-1]}
            )
        try:
            fi_version = subprocess.run(
                ["/opt/amazon/efa/bin/fi_info", "--version"],
                capture_output=True,
                text=True,
                timeout=60,
            ).stdout.strip()
        except (OSError, subprocess.TimeoutExpired) as e:
            fi_version = str(e)
        return {
            "node_id": ray.get_runtime_context().get_node_id(),
            "efa_available": _is_efa_available(),
            "nixl_backend": get_tensor_transport_manager("NIXL")._backend,
            "libfabric_loaded": libfabric,
            "fi_version": fi_version,
        }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--transfers-per-size", type=int, default=40)
    args = parser.parse_args()

    ray.init()
    sender, receiver = GPUActor.remote(), GPUActor.remote()

    wrong = {}
    value = 0
    for size_str, size in SIZES:
        wrong_transfers = 0
        for _ in range(args.transfers_per_size):
            # 1..251, never 0, and different from the previous transfer.
            value = value % 251 + 1
            ref = sender.send.options(tensor_transport="nixl").remote(size, value)
            wrong_bytes = ray.get(receiver.count_wrong_bytes.remote(ref, value))
            wrong_transfers += wrong_bytes > 0
        wrong[size_str] = wrong_transfers
        print(
            f"{size_str}: {wrong_transfers}/{args.transfers_per_size} transfers "
            "arrived with wrong bytes"
        )

    reports = ray.get([sender.report.remote(), receiver.report.remote()])
    for name, report in zip(["sender", "receiver"], reports):
        print(f"{name}: {report}")

    errors = []
    if reports[0]["node_id"] != reports[1]["node_id"]:
        errors.append("the two actors ran on different nodes")
    for name, report in zip(["sender", "receiver"], reports):
        if not report["efa_available"]:
            errors.append(f"{name}: no EFA device on the node")
        if report["nixl_backend"] != "LIBFABRIC":
            errors.append(
                f"{name}: NIXL backend is {report['nixl_backend']}, expected LIBFABRIC"
            )
    for size_str, wrong_transfers in wrong.items():
        if wrong_transfers:
            errors.append(
                f"{size_str}: {wrong_transfers}/{args.transfers_per_size} transfers "
                "arrived with wrong bytes"
            )
    assert not errors, "Same-node NIXL over libfabric check failed:\n" + "\n".join(
        errors
    )

    if "TEST_OUTPUT_JSON" in os.environ:
        with open(os.environ["TEST_OUTPUT_JSON"], "w") as out_file:
            json.dump(
                {
                    "transfers_per_size": args.transfers_per_size,
                    "wrong_transfers": wrong,
                    "libfabric": reports[1]["fi_version"],
                    "libfabric_loaded": reports[1]["libfabric_loaded"],
                },
                out_file,
            )
    print("PASSED: same-node NIXL transfers over libfabric arrived complete")


if __name__ == "__main__":
    main()
