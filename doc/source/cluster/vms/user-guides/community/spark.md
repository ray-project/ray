---
myst:
  html_meta:
    description: "Run Ray on a Spark cluster managed by Spark standalone, YARN, or Kubernetes, including long-running clusters, worker node sizing, and the Ray on Spark APIs."
---

(ray-Spark-deploy)=

# Deploying on Spark

This document describes a couple high-level steps to run Ray clusters on a Spark cluster. Ray on Spark supports these Spark cluster managers:

- [Spark standalone](https://spark.apache.org/docs/latest/spark-standalone.html), with a `spark://` master. Databricks clusters use Spark standalone.
- [YARN](https://spark.apache.org/docs/latest/running-on-yarn.html), with the `yarn` master.
- [Kubernetes](https://spark.apache.org/docs/latest/running-on-kubernetes.html), with a `k8s://` master.

Spark local mode and `local-cluster` mode also work, for trying Ray on Spark on one machine. Ray's CI tests Ray on Spark in `local-cluster` and local mode only.

:::{note}
Ray enables token authentication by default, but Ray on Spark doesn't create a token for you. Before you call `setup_ray_cluster`, generate a token on the Spark driver machine and copy it to every Spark worker machine. See {ref}`Token authentication for Ray on Spark <ray-on-spark-token-auth>`.
:::

## Running a basic example

This is a spark application example code that starts Ray cluster on spark, and then execute ray application code, then shut down initiated ray cluster.

1\) Create a python file that contains a spark application code, Assuming the python file name is 'ray-on-spark-example1.py'.

```python
from pyspark.sql import SparkSession
from ray.util.spark import setup_ray_cluster, shutdown_ray_cluster, MAX_NUM_WORKER_NODES
if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("Ray on spark example 1") \
        .config("spark.task.cpus", "4") \
        .getOrCreate()

    # Set up a ray cluster on this spark application, it creates a background
    # spark job that each spark task launches one ray worker node.
    # ray head node is launched in spark application driver side.
    # Resources (CPU / GPU / memory) allocated to each ray worker node are
    # those of one spark executor, or of one spark task if spark can't use
    # stage scheduling. See "How Ray on Spark sizes Ray worker nodes" below.
    setup_ray_cluster(max_worker_nodes=MAX_NUM_WORKER_NODES)

    # You can any ray application code here, the ray application will be executed
    # on the ray cluster setup above.
    # You don't need to set address for `ray.init`,
    # it will connect to the cluster created above automatically.
    ray.init()
    ...

    # Terminate ray cluster explicitly.
    # If you don't call it, when spark application is terminated, the ray cluster
    # will also be terminated.
    shutdown_ray_cluster()
```

2) Submit the spark application above to spark standalone cluster.

```bash
#!/bin/bash
spark-submit \
  --master spark://{spark_master_IP}:{spark_master_port} \
  path/to/ray-on-spark-example1.py
```

## Creating a long running ray cluster on spark cluster

This is a spark application example code that starts a long running Ray cluster on spark. The created ray cluster can be accessed by remote python processes.

1\) Create a python file that contains a spark application code, Assuming the python file name is 'long-running-ray-cluster-on-spark.py'.

```python
from pyspark.sql import SparkSession
import time
from ray.util.spark import setup_ray_cluster, MAX_NUM_WORKER_NODES

if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("long running ray cluster on spark") \
        .config("spark.task.cpus", "4") \
        .getOrCreate()

    cluster_address = setup_ray_cluster(
        max_worker_nodes=MAX_NUM_WORKER_NODES
    )
    print("Ray cluster is set up, you can connect to this ray cluster "
          f"via address ray://{cluster_address}")

    # Sleep forever until the spark application being terminated,
    # at that time, the ray cluster will also be terminated.
    while True:
        time.sleep(10)
```

2) Submit the spark application above to spark standalone cluster.

```bash
#!/bin/bash
spark-submit \
  --master spark://{spark_master_IP}:{spark_master_port} \
  path/to/long-running-ray-cluster-on-spark.py
```

## How Ray on Spark sizes Ray worker nodes

Each Ray worker node runs in a Spark task on a Spark executor. If Spark supports stage scheduling, a Ray worker node gets all the CPUs and GPUs of one Spark executor by default:

- On Spark standalone, an executor gets every CPU core and GPU of its Spark worker machine, unless you set fewer with `spark.executor.cores` or `spark.executor.resource.gpu.amount`.
- On YARN and Kubernetes, `spark.executor.cores` and `spark.executor.resource.gpu.amount` always set the size of an executor. They default to 1 CPU core and no GPUs.

Stage scheduling needs one of these:

| Cluster manager | Requirement |
| --- | --- |
| Spark standalone | Spark 3.4 or later |
| YARN or Kubernetes | Spark 4.0 or later, or Spark 3.4 or later with `spark.dynamicAllocation.enabled=true` |
| Databricks | Databricks Runtime 12 or later |

Without stage scheduling, each Ray worker node gets `spark.task.cpus` CPUs and `spark.task.resource.gpu.amount` GPUs, rounded down, and you can't set the `num_cpus_worker_node` and `num_gpus_worker_node` arguments of `setup_ray_cluster`.

Ray on Spark divides the memory of each Spark worker machine among the Ray worker nodes that fit on it. If the Spark worker or executor runs in a container with CPU or memory limits, such as a Docker container or a Kubernetes pod, Ray on Spark uses those limits instead of the machine's totals. If it detects the wrong values, set these environment variables on the executors with `spark.executorEnv.<NAME>`:

- `RAY_ON_SPARK_WORKER_CPU_CORES`
- `RAY_ON_SPARK_WORKER_GPU_NUM`
- `RAY_ON_SPARK_WORKER_PHYSICAL_MEMORY_BYTES`
- `RAY_ON_SPARK_WORKER_SHARED_MEMORY_BYTES`

## Running on YARN or Kubernetes

On YARN and Kubernetes, the Ray worker nodes run inside the container of a Spark executor, so their memory counts against the container's limit. The container holds `spark.executor.memory` for the executor's JVM and `spark.executor.memoryOverhead` for everything else, including Ray. Give Ray enough room:

- Set `spark.executor.memoryOverhead` to hold the Ray worker node's heap memory and object store memory.
- Pass `memory_worker_node` and `object_store_memory_worker_node` to `setup_ray_cluster` so that they fit in `spark.executor.memoryOverhead`. On YARN, Ray on Spark detects the memory of the whole machine, not of the container.
- Install Ray, at the same version as on the driver, in the Python environment of the executors. See [Python package management](https://spark.apache.org/docs/latest/api/python/user_guide/python_packaging.html) in the PySpark documentation.

Spark 3.4 and 3.5 don't support stage scheduling on YARN or Kubernetes without dynamic allocation, so the following examples set `spark.task.cpus` to the executor's core count. Each Spark task, and so each Ray worker node, then takes a whole executor. On Spark 4.0 and later, you can leave `spark.task.cpus` unset.

This application starts four Ray worker nodes with 8 CPUs, 14 GiB of heap memory, and 6 GiB of object store memory each:

```python
import ray
from pyspark.sql import SparkSession
from ray.util.spark import setup_ray_cluster, shutdown_ray_cluster

spark = SparkSession.builder.appName("Ray on Spark").getOrCreate()
setup_ray_cluster(
    max_worker_nodes=4,
    memory_worker_node=14 * 1024**3,
    object_store_memory_worker_node=6 * 1024**3,
)
ray.init()
...
shutdown_ray_cluster()
```

### YARN

Submit the application to YARN:

```bash
spark-submit \
  --master yarn \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=8 \
  --conf spark.task.cpus=8 \
  --conf spark.executor.memory=4g \
  --conf spark.executor.memoryOverhead=28g \
  path/to/ray-on-spark-app.py
```

### Kubernetes

Ray on Spark needs these settings on Kubernetes:

- `spark.kubernetes.container.image` names an image with PySpark and Ray.
- `spark.kubernetes.executor.limit.cores` equals `spark.executor.cores`. Without a CPU limit, Ray on Spark sees every CPU of the Kubernetes node and gives each Ray worker node a smaller share of the pod's memory.
- A memory-backed `emptyDir` volume at `/dev/shm`, where Ray keeps its object store. Container runtimes give a container a 64 MiB `/dev/shm` by default. The volume's contents count against the pod's memory limit.
- A Kubernetes secret with the Ray authentication token, mounted in the driver and executor pods, with `RAY_AUTH_TOKEN_PATH` pointing at it. Create the token as described in {ref}`Token authentication for Ray on Spark <ray-on-spark-token-auth>`, then create the secret from the token file:

  ```bash
  kubectl create secret generic ray-auth-token --from-file=auth_token=$HOME/.ray/auth_token
  ```

Submit the application in cluster mode:

```bash
spark-submit \
  --master k8s://https://{kubernetes_api_server_host}:{port} \
  --deploy-mode cluster \
  --conf spark.kubernetes.container.image={image_with_pyspark_and_ray} \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=8 \
  --conf spark.kubernetes.executor.limit.cores=8 \
  --conf spark.task.cpus=8 \
  --conf spark.executor.memory=4g \
  --conf spark.executor.memoryOverhead=28g \
  --conf spark.kubernetes.executor.volumes.emptyDir.dshm.mount.path=/dev/shm \
  --conf spark.kubernetes.executor.volumes.emptyDir.dshm.options.medium=Memory \
  --conf spark.kubernetes.executor.volumes.emptyDir.dshm.options.sizeLimit=8Gi \
  --conf spark.kubernetes.driver.secrets.ray-auth-token=/etc/ray-auth \
  --conf spark.kubernetes.executor.secrets.ray-auth-token=/etc/ray-auth \
  --conf spark.kubernetes.driverEnv.RAY_AUTH_TOKEN_PATH=/etc/ray-auth/auth_token \
  --conf spark.executorEnv.RAY_AUTH_TOKEN_PATH=/etc/ray-auth/auth_token \
  local:///path/in/image/ray-on-spark-app.py
```

## Ray on Spark APIs

See the {ref}`Ray on Spark API reference <ray-on-spark-api-ref>` for the following functions:

- {py:func}`ray.util.spark.setup_ray_cluster`
- {py:func}`ray.util.spark.shutdown_ray_cluster`
- {py:func}`ray.util.spark.setup_global_ray_cluster`
