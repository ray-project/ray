---
myst:
  html_meta:
    description: "Overview of the Ray Jobs API for running applications on an already-deployed cluster, plus interactive execution."
---

(jobs-overview)=

# Ray Jobs Overview

Once you have deployed a Ray cluster (on [VMs](vm-cluster-quick-start) or [Kubernetes](kuberay-quickstart)), you are ready to run a Ray application! ![A diagram that shows the two primary ways to run a job on a Ray cluster.](../../images/ray-job-diagram.png "Two ways to run a job on a Ray cluster.")

## Ray Jobs API

The recommended way to run a job on a Ray cluster is to use the *Ray Jobs API*, which consists of a CLI tool, Python SDK, and a REST API.

The Ray Jobs API allows you to submit locally developed applications to a remote Ray Cluster for execution. It simplifies the experience of packaging, deploying, and managing a Ray application.

A submission to the Ray Jobs API consists of:

1. An entrypoint command, like `python my_script.py`, and
2. A [runtime environment](runtime-environments), which specifies the application's file and package dependencies.

A job can be submitted by a remote client that lives outside of the Ray Cluster. We will show this workflow in the following user guides.

After a job is submitted, it runs once to completion or failure, regardless of the original submitter's connectivity. Retries or different runs with different parameters should be handled by the submitter. Jobs are bound to the lifetime of a Ray cluster, so if the cluster goes down, all running jobs on that cluster will be terminated.

To get started with the Ray Jobs API, check out the [quickstart](jobs-quickstart) guide, which walks you through the CLI tools for submitting and interacting with a Ray Job. This is suitable for any client that can communicate over HTTP to the Ray Cluster. If needed, the Ray Jobs API also provides APIs for [programmatic job submission](ray-job-sdk) and [job submission using REST](ray-job-rest-api).

(ray-jobs-entrypoint-resources)=

## How does Ray allocate resources to a job entrypoint?

By default, Ray runs the entrypoint on the head node and reserves zero CPUs and zero GPUs for it. Run heavy computation in Ray tasks, actors, or Ray libraries, and configure their resources separately.

If the entrypoint itself needs resources, specify them when you submit the job. Ray can then schedule the entrypoint on any node that meets those requirements, including the head node. The reservation applies only to the entrypoint. For example, if the entrypoint reserves one GPU and then launches a task that needs one GPU, the task needs a separate GPU.

| Resource | Jobs CLI flag | Python SDK argument or REST request field |
|---|---|---|
| CPU | `--entrypoint-num-cpus` | `entrypoint_num_cpus` |
| GPU | `--entrypoint-num-gpus` | `entrypoint_num_gpus` |
| Memory in bytes | `--entrypoint-memory` | `entrypoint_memory` |
| Custom resources | `--entrypoint-resources` | `entrypoint_resources` |

The CPU, GPU, memory, and custom resource values are {ref}`logical scheduling resources <resource-requirements>`, not limits on actual utilization. When you leave the entrypoint resource arguments at their defaults and do not specify an entrypoint label selector (`--entrypoint-label-selector` or `entrypoint_label_selector`), Ray does not override `CUDA_VISIBLE_DEVICES` for GPU resource isolation.

See the {ref}`Jobs CLI quickstart <jobs-quickstart>` for a complete example of submitting a job.

## Running Jobs Interactively

If you would like to run an application *interactively* and see the output in real time (for example, during development or debugging), you can:

- (Recommended) Run your script directly on a cluster node (e.g. after SSHing into the node using [`ray attach`](ray-attach-doc)), or
- (For Experts only) Use [Ray Client](ray-client-ref) to run a script from your local machine while maintaining a connection to the cluster.

Note that jobs started in these ways are not managed by the Ray Jobs API, so the Ray Jobs API will not be able to see them or interact with them (with the exception of `ray job list` and `JobSubmissionClient.list_jobs()`).

## Contents

```{toctree}
:maxdepth: '1'

quickstart
sdk
../../../core/api/job-submission
cli
rest
api
ray-client
```
