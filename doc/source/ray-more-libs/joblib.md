---
myst:
  html_meta:
    description: "Scale scikit-learn across a Ray cluster by registering Ray as a Joblib backend via ray.util.joblib.register_ray."
---

(ray-joblib)=

# Distributed Scikit-learn / Joblib


Ray supports running distributed [scikit-learn](https://scikit-learn.org) programs by implementing a Ray backend for [joblib](https://joblib.readthedocs.io) using {doc}`Ray Actors </core/actors/index>` instead of local processes. This makes it easy to scale existing applications that use scikit-learn from a single node to a cluster.

:::{note}
This API is new and may be revised in future Ray releases. If you encounter any bugs, please file an [issue on GitHub](https://github.com/ray-project/ray/issues).
:::


## Quickstart

To get started, first {doc}`install Ray </ray-overview/installation>`, then use `from ray.util.joblib import register_ray` and run `register_ray()`. This will register Ray as a joblib backend for scikit-learn to use. Then run your original scikit-learn code inside `with joblib.parallel_backend('ray')`. This will start a local Ray cluster. See the [Run on a Cluster](#run-on-a-cluster) section below for instructions to run on a multi-node Ray cluster instead.

```python
import numpy as np
from sklearn.datasets import load_digits
from sklearn.model_selection import RandomizedSearchCV
from sklearn.svm import SVC
digits = load_digits()
param_space = {
    'C': np.logspace(-6, 6, 30),
    'gamma': np.logspace(-8, 8, 30),
    'tol': np.logspace(-4, -1, 30),
    'class_weight': [None, 'balanced'],
}
model = SVC(kernel='rbf')
search = RandomizedSearchCV(model, param_space, cv=5, n_iter=300, verbose=10)

import joblib
from ray.util.joblib import register_ray
register_ray()
with joblib.parallel_backend('ray'):
    search.fit(digits.data, digits.target)
```

You can also set the `ray_remote_args` argument in `parallel_backend` to {func}`configure the Ray Actors <ray.remote>` making up the Pool. This can be used to e.g., {ref}`assign resources to Actors, such as GPUs <actor-resource-guide>`.

```python
# Allows to use GPU-enabled estimators, such as cuML
with joblib.parallel_backend('ray', ray_remote_args=dict(num_gpus=1)):
    search.fit(digits.data, digits.target)
```

## Scale the actor pool with demand

By default, the Ray backend starts a fixed pool and each actor requests zero CPUs. To grow the pool with demand and release idle actors, set `min_size` below `n_jobs`. Each actor in this example requests one CPU, so pending actors can trigger cluster autoscaling.

```python
import joblib
from ray.util.joblib import register_ray

register_ray()
with joblib.parallel_backend(
    "ray", n_jobs=8, min_size=1, idle_timeout_s=60,
    ray_remote_args={"num_cpus": 1},
):
    results = joblib.Parallel()(joblib.delayed(abs)(i) for i in range(-100, 0))
```

Joblib shares the {ref}`actor slot lifecycle <pool-actor-lifecycle>` with Ray's multiprocessing pool. A slot normally moves from `EMPTY` to `STARTING`, then to `ACTIVE`. Only `ACTIVE` actors accept batches. When an actor retires, its slot stays in `DRAINING` until Ray confirms exit and the slot returns to `EMPTY`.

The pool releases idle actors above `min_size` after `idle_timeout_s` seconds. Use `max_size` to lower the concurrency limit set by `n_jobs`. Joblib 1.5 and later also accept these options in `joblib.Parallel(backend="ray", ...)`, where they override the backend defaults for that pool.

If the cluster starts with zero CPUs, set `n_jobs` to a positive value greater than one, or use `n_jobs=-1` with `max_size` greater than one. Joblib runs on the driver with `n_jobs=1` or with `n_jobs=-1` and `max_size=1`.

Joblib uses the pool limit to size its default prefetch window. For example, with `n_jobs=8` and `max_size=2`, Joblib uses two workers to calculate that window. To run on one remote actor, set `n_jobs` greater than one and `max_size=1`. In that case the backend reports two workers to Joblib to keep parallel dispatch enabled, but creates only one actor.

## Run on a Cluster

This section assumes that you have a running Ray cluster. To start a Ray cluster, see the {ref}`cluster setup <cluster-index>` instructions.

To connect scikit-learn to a running Ray cluster, you have to specify the address of the head node by setting the `RAY_ADDRESS` environment variable.

You can also start Ray manually by calling `ray.init()` (with any of its supported configuration options) before calling `with joblib.parallel_backend('ray')`.

:::{warning}
If you do not set the `RAY_ADDRESS` environment variable and do not provide `address` in `ray.init(address=<address>)` then scikit-learn will run on a SINGLE node!
:::
