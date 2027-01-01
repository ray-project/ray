---
myst:
  html_meta:
    description: "Measure the CPU cores, memory, and disk that Ray tasks and actors use, and use the results to set num_cpus and memory. Covers how to turn on the metrics, how to read them, and what they leave out."
---

(task-resource-usage)=

# Measure task resource usage

Ray schedules a task by the `num_cpus`, `num_gpus`, and `memory` that you request, not by what the task uses. Request too much and the cluster sits partly idle. Request too little and tasks slow each other down or run out of memory. To choose these values from data, have Ray measure each task.

Ray measures tasks and actor methods on Linux. It measures an actor's method only when the method runs alone in the actor's process, as {ref}`task-resource-usage-actors` describes.

## Turn on the measurement

Set the following environment variable on every node before you start Ray:

```bash
export RAY_enable_task_resource_usage=1
ray start --head
```

Workers inherit the variable from their node, and so do drivers that `ray job submit` starts. A driver that you start yourself, such as from a notebook or another shell, reads its own environment, so set the variable there too. Without it, the driver doesn't record the metrics of its tasks, although the state API still shows what each task used.

Ray exports the results as Prometheus histograms, so you also need to {ref}`collect Ray's metrics <collect-metrics>`. The **Task Resource Usage** row of the default Grafana dashboard, which starts collapsed, shows them by task name.

Measuring adds a little CPU time to each task. The worker that runs a task spends about 5 µs on it. That grows with the worker's threads, because Linux adds up the CPU time of every thread: about 13 µs with 100 threads, and about 90 µs with 1,000, which matters only for tasks that take a millisecond or less. An actor runs such short calls one after another, so the cost lowers how many it can take: in a benchmark of an empty method, a sync actor took 7% fewer calls a second when called one at a time, and 11% fewer when called 1,000 at a time, while an async actor's rate didn't change. In a pause between tasks, the worker reads its usage once or twice more, to check that nothing else in it uses the CPU. The task's owner, usually the driver, spends about 8 µs more per task to record the metrics. In a benchmark of 150 ms tasks, that added about 1.5% to the driver's CPU time. A task with GPUs spends about 2 ms more at its start and 2 ms at its end to read them. The first such task in a worker also spends about 30 ms starting NVML, which Ray doesn't count toward the task. If you set `num_gpus` in `@ray.remote`, every such task runs in a new worker by default, so every one of them spends it.

## Choose resource requests

Ray reports CPU and memory as a range, because a single number can mislead. The following metrics give the two ends of each range:

| Metric | What it tells you |
| --- | --- |
| `ray_task_cpu_cores_avg` | The average number of cores a task used over its whole run, including child processes. Time spent blocked, such as in `ray.get` or on a network read, lowers it. |
| `ray_task_cpu_cores_peak` | The average number of cores over the task's busiest second, estimated from samples every 100 ms. For a task shorter than a second, this is the average. A longer task that's busiest at its start and end can show less than its average. |
| `ray_task_memory_growth_bytes` | How far the worker's memory rose above its level at the start of the task. |
| `ray_task_memory_peak_bytes` | The worker's highest memory while the task ran. It includes the Python interpreter, imported modules, and anything that earlier tasks left behind in the same worker. |

Ray reads memory as the worker's resident pages minus shared ones, which Linux reports in `/proc/self/statm`. That's mostly memory that the process allocated, such as the Python heap and NumPy arrays. It leaves out the object store, other shared memory, and memory-mapped files. Memory that a task freed but the allocator kept still counts.

To choose `num_cpus`, start from the average cores. If the busiest second is much higher, either the task waits for part of its run, or Ray stored a large result, as described in the next section. Set `num_cpus` near the average to run more tasks at once, or near the busiest second to avoid contention.

To choose `memory`, start from a high percentile of the peak. If the growth is much lower than the peak, another task probably left memory behind in the worker, and the task needs less than the peak suggests. The measurements can't tell you the least memory that a task can run in, so lower `memory` in steps, and watch for tasks that Ray kills for running out of memory and for retries.

For example, the following query returns the 95th percentile of peak memory for each task name:

```text
histogram_quantile(0.95, sum by (Name, le) (ray_task_memory_peak_bytes_bucket))
```

## Measure GPUs

For a Python task that requests whole NVIDIA GPUs, such as with `num_gpus=1`, Ray also reads the task's GPUs about once a second while it runs. The following metrics show what it read:

| Metric | What it tells you |
| --- | --- |
| `ray_task_gpu_utilization_percent` | The share of time that a kernel ran on the task's GPUs, averaged over its GPUs and over every sample that the GPU driver took while the task ran, such as every 200 ms on an L4. |
| `ray_task_gpu_memory_peak_bytes` | The highest GPU memory in use while the task ran, added up over its GPUs. |

The **Task GPU Utilization** and **Task GPU Memory Used** panels show them. A task's details in the state API also include the GPU memory in use when it started.

Ray reads these values for the whole GPU, as `nvidia-smi` does, so they include every process on it. Ray gives a task that requests whole GPUs those GPUs to itself, but processes outside Ray still count. If you set `num_gpus` in `@ray.remote`, each task runs in a new worker by default, which exits when the task ends. Otherwise, such as with `.options(num_gpus=1)`, or if you raise `max_calls`, Ray reuses workers, and memory that an earlier task kept in the worker counts toward the next one, such as the freed GPU memory that PyTorch keeps in a cache.

Utilization tells you how often a kernel ran, not how much of the GPU it used: a small kernel that runs all the time shows 100%. A task with low utilization, whose GPU memory fits beside other tasks, could share a GPU with a `num_gpus` below 1.

Ray doesn't measure the GPUs of the following tasks:

- A task that runs for less than about a second, because Ray needs a reading from while it ran.
- A task that requests part of a GPU, because other tasks share the device.
- A task on a GPU in MIG mode or on a GPU that isn't NVIDIA's, and a Java or C++ task.
- An actor's creation task or methods.
- A task on a node with more than one model of GPU, unless `CUDA_DEVICE_ORDER=PCI_BUS_ID` is set there, because Ray can't tell which device CUDA gave the task.
- A task during which Ray couldn't read the GPUs for more than 5 seconds, for example because the task held Python's global interpreter lock, or during which the GPU driver dropped utilization samples, because it keeps them only for several seconds, or a GPU took none.
- A task in a worker started with `RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES=1`, because it can use other GPUs than the ones it got.
- A task on a device whose name Ray knows to crash on some NVML calls, such as the devices that `RAY_SKIP_PROCESS_UTIL_API_DEVICE_NAMES` lists, and any task if `RAY_SKIP_PROCESS_UTIL_API` is set.

Ray reads GPU memory about once a second, so a spike that's shorter can be missed. PyTorch usually keeps the memory of a spike in its cache, where Ray still sees it.

(task-resource-usage-actors)=

## Measure actors

Ray measures an actor's creation task, named `<Class>.__init__`, and each call of its methods, named `<Class>.<method>`. Ray can read only the usage of the whole worker process, so a call has values only if it ran alone in the actor's process:

- A call that runs at the same time as another call of the same actor has no values. That covers overlapping calls of an async actor, and of an actor with `max_concurrency` above 1 or with concurrency groups. A default actor runs one call at a time, and so does each actor in a Ray Data actor pool, unless you raise `max_concurrent_calls_per_actor`.
- A background thread that keeps using the CPU between calls would count toward them. So once nothing has run in the worker for 50 to 200 ms, depending on when Ray's next sample falls, Ray checks how much CPU the process used in that time. If it used more than 0.1 cores, a call that follows has values only if the threads other than the one that runs it stay under 0.1 cores, until a later pause shows the process idle. For example, a Ray Train worker trains on a thread while Ray calls its methods, so its calls have no values. Once such a thread stops, calls have values again even if they come back to back, unless they run threads of their own, as many libraries do. An async actor's calls always count as another thread's, because they run on the actor's event loop thread. Calls with shorter pauses between them give Ray nothing to check, so a thread that starts during them counts toward them.

Ray doesn't read an actor's GPUs.

An actor holds its `num_cpus` and `memory` for its whole life, so size it by its calls. Their peak memory includes what `__init__` loaded, such as a model, because each call starts with that memory. Their growth shows what each call adds.

### Measure the whole actor

For an actor whose calls overlap or that runs a background thread, use the usage of the whole actor instead. Ray measures it for every actor and records it by class name:

| Metric | What it tells you |
| --- | --- |
| `ray_actor_cpu_cores_avg` | The average number of cores the actor used, including child processes. |
| `ray_actor_cpu_cores_peak` | The average number of cores over the busiest second. |
| `ray_actor_memory_peak_bytes` | The highest memory of the actor's process, excluding the object store. |
| `ray_actor_memory_at_oom_kill_bytes` | The memory of an actor when Ray killed it because its node ran low on memory. |

Ray records the first three about once a minute while an actor runs, and once more for the rest when it exits. So each value covers a window of up to a minute. An actor that runs for an hour counts about 60 times, and a short window counts as much as a full one, so a mean is over windows, not over actors or over time. If the process dies without warning, such as in a crash or when Linux kills it, Ray loses only the window it was in.

For example, this query estimates the 95th percentile of peak memory for each actor class:

```
histogram_quantile(0.95, sum by (Name, le) (ray_actor_memory_peak_bytes_bucket))
```

The last metric covers actors that Ray itself kills, which can't report their last minute. Compare it with the actor's `memory` request. An actor can also be killed because of what else runs on its node, so a value doesn't always mean that the actor used too much.

A window that starts or ends while the actor has a child process running has no values, and one in which a child process started and exited has only the average cores. So an actor that keeps a child process running, such as a vLLM engine, has none of the first three metrics for as long as the child runs.

## Look at a single task

To see what one task used, get its details from the state API or open its page in the Ray dashboard:

```bash
ray list tasks --filter "name=<task-name>" --detail
```

The `resource_usage` field shows what that attempt used, including the bytes that it read from and wrote to disk. Those come from Linux's accounting of block I/O, not from the disk itself: a write counts when the task changes a file's pages in memory, even if they reach the disk later or not at all. Reads that the operating system served from memory, files on `tmpfs`, and network traffic don't count.

Each attempt of a task has its own entry. In the dashboard, open a job, expand its **Task Table**, and select a task ID. The task's page shows the attempt in the **Attempt** row, and what it used in the **Resources used** row, which you can expand with **Exact values**. The **Task Table** links to each attempt. Other links, such as the ones in a job's progress bar, show the latest attempt that Ray kept.

Unlike the metrics, the field also covers a canceled task and a last attempt that failed with an exception. It's empty for an attempt that Ray retried or killed. Ray keeps the details of a limited number of tasks, so use the metrics for jobs with many tasks.

## Read the values from Python

The state API returns the same values to Python scripts, in a `resource_usage` dictionary on each task:

| Key | Value |
| --- | --- |
| `avg_cpu_cores` | The average number of cores over the whole task, as a float |
| `peak_cpu_cores` | The average number of cores over the busiest second, as a float |
| `start_memory_bytes`, `peak_memory_bytes` | The worker's memory at the start of the task and at its peak, in bytes |
| `disk_read_bytes`, `disk_write_bytes` | The bytes read from and written to disk |
| `gpu_utilization_percent` | For a task with whole NVIDIA GPUs, the share of time that a kernel ran on them, as a float |
| `start_gpu_memory_bytes`, `peak_gpu_memory_bytes` | The GPU memory in use at the start of the task and at its peak, in bytes, for the whole devices |

A key is missing when Ray couldn't measure that value.

The following examples use this task:

```{literalinclude} ../doc_code/task_resource_usage.py
:language: python
:start-after: __usage_setup_start__
:end-before: __usage_setup_end__
```

To get what one task used, pass its object ref to `get_task`. Ray sends the values with the task's final state, about a second after the task ends, so wait for that state:

```{literalinclude} ../doc_code/task_resource_usage.py
:language: python
:start-after: __usage_one_task_start__
:end-before: __usage_one_task_end__
```

To compare many tasks, put their values in a pandas `DataFrame`:

```{literalinclude} ../doc_code/task_resource_usage.py
:language: python
:start-after: __usage_refs_start__
:end-before: __usage_refs_end__
```

Without the object refs, such as after a job ends or from another process, list the tasks with one call. Pass `detail=True`, because only the detailed output includes `resource_usage`. Each attempt of a task is a separate entry.

```{literalinclude} ../doc_code/task_resource_usage.py
:language: python
:start-after: __usage_list_start__
:end-before: __usage_list_end__
```

The histograms cover every measured task, including the ones that Ray no longer keeps. To read them from Python, query Prometheus's HTTP API. For example, the following script prints the 95th percentile of peak memory for each task name:

```python
import requests

# The address of your Prometheus server.
PROMETHEUS = "http://localhost:9090"

query = "histogram_quantile(0.95, sum by (Name, le) (ray_task_memory_peak_bytes_bucket))"
response = requests.get(f"{PROMETHEUS}/api/v1/query", params={"query": query}, timeout=30)
response.raise_for_status()
for series in response.json()["data"]["result"]:
    print(series["metric"]["Name"], float(series["value"][1]))
```

## Read the numbers correctly

Keep the following in mind:

- The CPU metrics show what a task got, not what it could use. Ray sets `OMP_NUM_THREADS` to `num_cpus`, so a NumPy task with `num_cpus=1` uses about one core even if it would run faster with eight. If usage is close to the request, try a larger request and compare. See {ref}`the note on OMP_NUM_THREADS <omp-num-thread-note>`.
- Tasks that run out of memory aren't included. Ray can't measure a task that it kills. Before you lower `memory`, check `ray_memory_manager_worker_eviction_total` for the same task name. It counts kills by the name of the task that a worker was started for, so when Ray reuses a worker for a task with another name, the kill can show up under the first name.
- Tasks are grouped by name. Two functions with the same name share their time series, and so does one function that runs with different `num_cpus`, or in different jobs on the same cluster. To size a task, give it a name of its own or measure it on a cluster of its own.
- Percentiles are estimates. Prometheus estimates them from the histogram's buckets, so they can be off by up to the width of a bucket. The lowest memory bucket ends at 64 MiB, and each one above it ends 1.4 times higher than the one below. Growth also has buckets that end at 0 and at 1, 2, 4, 8, 16, and 32 MiB. Each CPU bucket ends up to 2.5 times higher than the one below it. The dashboard doesn't show a 95th percentile above the highest bucket, which is 512 GiB or 70 cores. Means come from the sums of the values, so the buckets don't affect them.
- Memory is sampled every 100 ms. Shorter spikes can be missed.
- The CPU metrics include Ray's work for the task. Besides the function itself, they count reading its arguments and storing its results. Storing a large result uses several threads for a moment, and more on the first run in a worker. For example, a task that keeps one core busy for a second and returns 256 MiB can show about 1.2 cores on average, and 3 cores on average with 5 in its busiest second on its first run in a worker.
- Loading the function doesn't count. A worker loads a function once, which runs the imports at the top of its module, so Ray starts measuring after that. The memory that those imports use still counts toward the peak. Imports inside the function run while Ray measures, on the first run in each worker, so put large imports at the top of the module. Ray's own work for the first task in a worker still counts: in a test, a task that sleeps for a second used about 0.1 s of CPU and 6 MiB of memory more on its first run in a new worker than on its second.
- Background threads count while a task runs. Once a pause shows a thread keeping the worker busy, Ray reports a task only if the worker's other threads stay idle while it runs, as {ref}`task-resource-usage-actors` describes, but it can't see a thread that runs only while tasks run, or beside tasks that run back to back.
- Detached processes don't count. Ray can't see the usage of a process that a task detaches from the worker, such as a daemon.

Ray reports nothing when it can't measure a task correctly:

- A task that's shorter than 100 ms has no values, because Ray needs a sample from while the task ran. If most runs of a task are shorter, the metrics describe only its longest runs.
- The metrics leave out a task that fails or that you cancel, because it might have stopped early.
- The metrics leave out a run of a finished task that lineage reconstruction starts to recover its results, so that each task counts once.
- A task that starts child processes and waits for them has no memory or busiest-second values, because Ray doesn't sample child processes. Libraries can start them too: importing PyTorch 2.16 runs `ldconfig`. Ray starts measuring after it loads the task's function, so this only matters if the task imports such a library inside the function.
- A task longer than a second has no busiest-second value if Ray's samples were more than 250 ms apart, and no memory values if they were more than a second apart, because a peak could fall between them.
- A task that starts or ends while child processes are running has no CPU, memory, or disk values. Its GPU values, which cover whole devices anyway, remain.
- A task or actor method that ran at the same time as another in the same worker has no values. After a pause in which the worker used more than 0.1 cores, neither does one during which the worker's other threads used more than 0.1 cores. See {ref}`task-resource-usage-actors`.
- If you set the deprecated `RAY_kill_child_processes_on_worker_exit_with_raylet_subreaper` option, no task has CPU, memory, or disk values, because Ray can't tell whether child processes are running. GPU values remain.

To see how many tasks each value is based on, see the **Tasks Measured** panel, or query `ray_task_cpu_cores_avg_count`, and `ray_task_gpu_utilization_percent_count` for GPUs.

## Limit the number of time series

The task's owner, which is the process that called `.remote()`, records the metrics. The number of time series therefore depends on the number of task names, not on the number of tasks. Each name adds about 110 time series on each node that submits tasks, or about 150 if its tasks use GPUs.

If you give tasks individual names with `.options(name=...)`, each process keeps the first 100 names and records the rest under `(other)`. The metrics agent on each node keeps the first 499 names that it receives and adds the others to `(other)` too, so no measurement is lost. At that limit, the node exports about 53,000 of these time series, or up to about 77,000 if the tasks use GPUs. A task that you name `(other)` is counted with them. If many nodes submit tasks and there are too many time series, set `RAY_metric_cardinality_level=low` to combine all names.

The class names of actors, recorded by the node that runs them, count toward the same limit of 499 names. Each class adds about 70 time series on each such node, and about 30 more once Ray has killed one of its actors for memory. `RAY_metric_cardinality_level=low` combines the class names too.

The agent keeps its names until it restarts, for every job on the node. On a cluster that runs many jobs, the names of later jobs can end up under `(other)`, and the agent logs a warning when that starts.

The limit on each node applies to Ray's default OpenTelemetry metrics, at every cardinality level. With `RAY_enable_open_telemetry=0`, only the limit on each process applies: each process that submits tasks exports series of its own, and `RAY_metric_cardinality_level=low` doesn't combine the names.
