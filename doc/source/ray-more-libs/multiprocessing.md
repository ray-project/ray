---
myst:
  html_meta:
    description: "Scale multiprocessing.Pool programs to a Ray cluster with ray.util.multiprocessing.Pool as a drop-in replacement."
---

(ray-multiprocessing)=

# Distributed multiprocessing.Pool


Ray supports running distributed Python programs with the [multiprocessing.Pool API](https://docs.python.org/3/library/multiprocessing.html#module-multiprocessing.pool) using {doc}`Ray Actors </core/actors/index>` instead of local processes. This makes it easy to scale existing applications that use `multiprocessing.Pool` from a single node to a cluster.


## Quickstart

To get started, first {doc}`install Ray </ray-overview/installation>`, then use `ray.util.multiprocessing.Pool` in place of `multiprocessing.Pool`. This will start a local Ray cluster the first time you create a `Pool` and distribute your tasks across it. See the [Run on a Cluster](#run-on-a-cluster) section below for instructions to run on a multi-node Ray cluster instead.

```python
from ray.util.multiprocessing import Pool

def f(index):
    return index

pool = Pool()
for result in pool.map(f, range(100)):
    print(result)
```

The full `multiprocessing.Pool` API is currently supported. Please see the [multiprocessing documentation](https://docs.python.org/3/library/multiprocessing.html#module-multiprocessing.pool) for details.

:::{warning}
The `context` argument in the `Pool` constructor is ignored when using Ray.
:::


## Scale the actor pool with demand

By default, `Pool` waits for all `processes` actors to start. Set `min_size`, `max_size`, or `idle_timeout_s` to start processing batches as soon as an actor is ready. Each pool actor requests zero CPUs by default. Use `ray_remote_args` to request resources for each actor so pending actors can trigger cluster autoscaling.

```python
from ray.util.multiprocessing import Pool

with Pool(
    min_size=1, max_size=8, idle_timeout_s=60,
    ray_remote_args={"num_cpus": 1},
) as pool:
    results = pool.map(abs, range(-100, 0))
```

This pool requests up to eight actors. If only one can start, it can finish the entire queue. As the queue shrinks, the pool cancels excess pending requests even while the last batch runs. After 60 seconds of inactivity, the pool releases idle actors down to one.

Use a fixed pool if you need non-default values for `max_concurrency`, `max_restarts`, `max_task_retries`, or `get_if_exists`.

(pool-actor-lifecycle)=
### When can an actor accept work?

Fixed and adjustable pools use the same four slot states. Only `ACTIVE` actors can accept batches. Every occupied slot counts toward `max_size`, including actors that are starting or exiting.

| State | Next state and trigger |
|---|---|
| `EMPTY` | `STARTING` when the pool requests an actor to meet demand or maintain `min_size`. |
| `STARTING` | `ACTIVE` when the readiness check succeeds, or `DRAINING` if the pool cancels a surplus request. |
| `ACTIVE` | `DRAINING` when an idle actor above `min_size` reaches `idle_timeout_s`. Actors also retire once idle after reaching `maxtasksperchild` or during `close()`. |
| `DRAINING` | `EMPTY` when Ray confirms exit. |

If Ray confirms an actor's death, its slot returns to `EMPTY` from any occupied state. Temporary unavailability during a batch fails that batch and keeps the slot reserved.

An initializer exception fails the pool. If an actor dies while a fixed pool starts, construction fails. During adjustable startup or replacement, the pool retries a failed start twice. It checks the same actor again after temporary unavailability and requests a replacement only after confirmed death. Waiting for resources doesn't use the retry budget. If retries run out, healthy actors keep working, possibly below `min_size` until new work arrives after an idle period. If all startup attempts fail and no actor can work, the pool reports the error.

`close()` drains accepted batches, including those waiting for an actor. If resources never become available, `join()` can wait indefinitely. Use `terminate()` to abort outstanding work.

Consume `imap` and `imap_unordered` before closing the pool to process the full input. Closing early returns only prefetched results. If the input iterator raises an exception, the pool finishes the items it already read, including a partial batch, then the result iterator raises the original exception.

## Run on a Cluster

This section assumes that you have a running Ray cluster. To start a Ray cluster, see the {ref}`cluster setup <cluster-index>` instructions.

To connect a `Pool` to a running Ray cluster, you can specify the address of the head node in one of two ways:

- By setting the `RAY_ADDRESS` environment variable.
- By passing the `ray_address` keyword argument to the `Pool` constructor.

```python
from ray.util.multiprocessing import Pool

# Starts a new local Ray cluster.
pool = Pool()

# Connects to a running Ray cluster, with the current node as the head node.
# Alternatively, set the environment variable RAY_ADDRESS="auto".
pool = Pool(ray_address="auto")

# Connects to a running Ray cluster, with a remote node as the head node.
# Alternatively, set the environment variable RAY_ADDRESS="<ip_address>:<port>".
pool = Pool(ray_address="<ip_address>:<port>")
```

You can also start Ray manually by calling `ray.init()` (with any of its supported configuration options) before creating a `Pool`.
