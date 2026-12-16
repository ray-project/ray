Official container images for [Ray](https://github.com/ray-project/ray).
These images contains working Python virtual environments and required
dependencies to run launche Ray nodes and form Ray clusters.
everything needed to get started with running Ray. One can use the images
for local development, or launch clusters with [Ray VM launcher][vm-launcher],
[KubeRay][kuberay], or running them on [Anyscale][anyscale].

Source that builds the images are [here][source].

[vm-launcher]: https://docs.ray.io/en/latest/cluster/vms/index.html
[kuberay]: https://ray-project.github.io/kuberay/
[anyscale]: https://www.anyscale.com/
[source]: https://github.com/ray-project/ray/blob/master/docker/ray/Dockerfile

## Tags

Images are `tagged` with the format
`{Ray version}[-{Python version}][-{Platform}][-{Architecture}]`.

`Ray version` tag can be one of the following:

| Ray version tag | Description |
| --------------- | ----------- |
| `latest`        | The most recent Ray release. |
| `x.y.z`         | A specific Ray release version, e.g. 2.53.0 |
| `nightly`       | The most recent Ray development build (a recent commit from GitHub `master`) |

The optional `Python version` tag specifies the Python version in the image.
All Python versions that Ray publishes images for are available, e.g. `py311`,
`py312`, and `py313`. If unspecified, non-TPU tags point to `Python 3.11` and
TPU tags point to `Python 3.12`.

The optional `Platform` tag specifies the platform where the image is intended
for:

| Platform tag    | Description |
| --------------- | ----------- |
| `-cpu`          | Based off of an Ubuntu image. |
| `-tpu-jax`      | Based on an Ubuntu image with Google Cloud TPU dependencies for JAX (`jax`, `libtpu`, Flax, Optax, and Orbax). Published for `nightly` builds (`x86_64` only). |
| `-tpu-torch`    | Based on an Ubuntu image with Google Cloud TPU dependencies for PyTorch (`torch`, `torchvision`, TorchTPU, and `libtpu`). Published for `nightly` builds (`x86_64` only). Set `LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libtcmalloc_minimal.so.4` on TPU worker nodes to avoid degraded host performance warnings. On CPU-only nodes without a TPU, `torch.compile()` requires `backend="aot_eager"` or `g++`, while TPU workers use `backend="tpu"` without a C++ compiler. |
| `-tpu`          | Aliases to `-tpu-jax` tagged images. |
| `-cuXX`         | Based off of an NVIDIA CUDA image with the specified CUDA version `xx`. They require the NVIDIA Docker Runtime. |
| `-gpu`          | Aliases to a specific `-cuXX` tagged image. |
| no tag          | Aliases to `-cpu` tagged images. |

The optional `Architecture` tag can be used to specify images for different CPU
architectures.  Currently, we support the `x86_64` (`amd64`) and `aarch64`
(`arm64`) architectures.

Please note that suffixes are only used to specify `aarch64` images.
No suffix means a multi-platform image index for platforms that publish both
`x86_64` and `aarch64` (TPU images are `x86_64` only).

| Platform tag | Description                 |
|--------------|-----------------------------|
| no tag       | Multi-platform image index. |
| `-aarch64`   | arm64-compatible images     |
