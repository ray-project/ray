---
myst:
  html_meta:
    description: "Control where Ray Serve places replicas using max_replicas_per_node, placement groups, and node labels, plus downscaling behavior."
---

(serve-replica-scheduling)=

# Replica scheduling

This guide explains how Ray Serve schedules deployment replicas across your cluster and the APIs and environment variables you can use to control placement behavior.

## Quick reference: Choosing the right approach

| Goal | Solution | Example |
|------|----------|---------|
| Multi-GPU inference with tensor parallelism | `placement_group_bundles` + `STRICT_PACK` | vLLM with `tensor_parallel_size=4` |
| Target specific GPU types or zones | `label_selector` in `ray_actor_options` | Schedule on A100 nodes only |
| Limit replicas per node for high availability | `max_replicas_per_node` | Max 2 replicas of each deployment per node |
| Spread replicas over nodes, zones or slices | `topology_spread` | Cover two zones, then pack the rest |
| Reduce cloud costs by packing nodes | `RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY=1` | Many small models sharing nodes |
| Release nodes left underused after downscaling | `RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY=1` | Service whose deployments scale up and down over time |
| Reserve resources for worker actors | `placement_group_bundles` | Replica spawns Ray Data workers |
| Shard large embeddings across nodes | `placement_group_bundles` + `STRICT_SPREAD` | Recommendation model with distributed embedding table |
| Simple deployment, no special needs | Default (just `ray_actor_options`) | Single-GPU model |

## How replica scheduling works

When you deploy an application, Ray Serve's deployment scheduler determines where to place each replica actor across the available nodes in your Ray cluster. The scheduler runs on the Serve Controller and makes batch scheduling decisions during each update cycle. For information on configuring CPU, GPU, and other resource requirements for your replicas, see [Resource allocation](serve-resource-allocation).

```text
                              ┌──────────────────────────────────┐
                              │        serve.run(app)            │
                              └────────────────┬─────────────────┘
                                               │
                                               ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              Serve Controller                                   │
│  ┌───────────────────────────────────────────────────────────────────────────┐  │
│  │                        Deployment Scheduler                               │  │
│  │                                                                           │  │
│  │   1. Check placement_group_bundles  ──▶  PlacementGroupSchedulingStrategy │  │
│  │   2. Check target node affinity     ──▶  NodeAffinitySchedulingStrategy   │  │
│  │   3. Use default strategy           ──▶  SPREAD (default) or PACK         │  │
│  └───────────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────┘
                                               │
             ┌─────────────────────────────────┴─────────────────────────────────┐
             │                                                                   │
             ▼                                                                   ▼
┌─────────────────────────────────────┐               ┌─────────────────────────────────────┐
│    SPREAD Strategy (default)        │               │           PACK Strategy             │
│                                     │               │                                     │
│  Distributes replicas across nodes  │               │   Packs replicas onto fewer nodes   │
│  for fault tolerance                │               │   to minimize resource waste        │
│                                     │               │                                     │
│  ┌─────────┐ ┌─────────┐ ┌───────┐  │               │  ┌─────────┐ ┌─────────┐ ┌───────┐  │
│  │ Node 1  │ │ Node 2  │ │Node 3 │  │               │  │ Node 1  │ │ Node 2  │ │Node 3 │  │
│  │ ┌─────┐ │ │ ┌─────┐ │ │┌─────┐│  │               │  │ ┌─────┐ │ │         │ │       │  │
│  │ │ R1  │ │ │ │ R2  │ │ ││ R3  ││  │               │  │ │ R1  │ │ │  idle   │ │ idle  │  │
│  │ └─────┘ │ │ └─────┘ │ │└─────┘│  │               │  │ │ R2  │ │ │         │ │       │  │
│  │         │ │         │ │       │  │               │  │ │ R3  │ │ │         │ │       │  │
│  └─────────┘ └─────────┘ └───────┘  │               │  └─────────┘ └─────────┘ └───────┘  │
│                                     │               │               ▲           ▲        │
│  ✓ High availability                │               │               └───────────┘        │
│  ✓ Load balanced                    │               │           Can be released          │
│  ✓ Reduced contention               │               │  ✓ Fewer nodes = lower cloud costs │
└─────────────────────────────────────┘               └────────────────────────────────────┘
```

By default, Ray Serve uses a **spread scheduling strategy** that distributes replicas across nodes with best effort. This approach:
- Maximizes fault tolerance by avoiding concentration of replicas on a single node
- Balances load across the cluster
- Helps prevent resource contention between replicas

### Scheduling priority

When scheduling a replica, the scheduler evaluates strategies in the following priority order:

1. **Placement groups**: If you specify `placement_group_bundles`, the scheduler uses a `PlacementGroupSchedulingStrategy` to co-locate the replica with its required resources. If you specify `placement_group_bundle_label_selector`, the scheduler will only select nodes with the required labels for each bundle.
2. **Pack scheduling with node affinity**: If pack scheduling is enabled, the scheduler identifies the best available node by preferring non-idle nodes (nodes already running replicas) and using a best-fit algorithm to minimize resource fragmentation. It then uses a `NodeAffinitySchedulingStrategy` with soft constraints to schedule the replica on that node.
  - **With labels**: If a `label_selector` is provided, the scheduler strictly filters candidate nodes to match the labels before selecting the best fit.
  - **With fallback**: If a `fallback_strategy` is provided, the scheduler first attempts to pack on nodes matching the labels. If no matching nodes are available, it retries using the next fallback option.
3. **Default strategy**: Falls back to `SPREAD` when pack scheduling isn't enabled.

### Downscaling behavior

When Ray Serve scales down a deployment, it intelligently selects which replicas to stop:

1. **Non-running replicas first**: Pending, launching, or recovering replicas are stopped before running replicas.
2. **Minimize node count**: Running replicas are stopped from nodes with the fewest total replicas across all deployments, helping to free up nodes faster. Among replicas on the same node, newer replicas are stopped before older ones.
3. **Head node protection**: Replicas on the head node have the lowest priority for removal since the head node can't be released. Among replicas on the head node, newer replicas are stopped before older ones.

:::{note}
Running replicas on the head node isn't recommended for production deployments. The head node runs critical cluster processes such as the GCS and Serve controller, and replica workloads can compete for resources.
:::

## APIs for controlling replica placement

Ray Serve provides several options to control where replicas are scheduled. These parameters are configured through the [`@serve.deployment`](serve-configure-deployment) decorator. For the full API reference, see the [deployment decorator documentation](../api/doc/ray.serve.deployment_decorator.rst).

### Limit replicas per node with `max_replicas_per_node`

Use [`max_replicas_per_node`](../api/doc/ray.serve.deployment_decorator.rst) to cap the number of replicas of a deployment that can run on a single node. This is useful when:
- You want to ensure high availability by spreading replicas across nodes
- You want to avoid resource contention between replicas of the same deployment

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __max_replicas_per_node_start__
:end-before: __max_replicas_per_node_end__
:language: python
```

In this example, if you have 6 replicas and `max_replicas_per_node=2`, Ray Serve requires at least 3 nodes to schedule all replicas.

:::{note}
Valid values for `max_replicas_per_node` are `None` (default, no limit) or an integer. You can't set `max_replicas_per_node` together with `placement_group_bundles`.
:::

You can also specify this in a config file:

```yaml
applications:
  - name: my_app
    import_path: my_module:app
    deployments:
      - name: MyDeployment
        num_replicas: 6
        max_replicas_per_node: 2
```

(serve-topology-spread)=
### Spread replicas over nodes or zones with `topology_spread`

Use `topology_spread` to give a deployment a floor on how many distinct nodes, zones, or other domains its replicas cover. A domain is the set of nodes that share one value of a node label. Ray sets `ray.io/node-id` on every node, `ray.io/availability-zone` when the environment names a zone, and `ray.io/tpu-slice-name` on TPU nodes. You can also spread over any label you set yourself.

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __topology_spread_start__
:end-before: __topology_spread_end__
:language: python
```

While the replicas cover fewer domains than a rule's `min_domains`, the next replica goes to a domain they don't cover yet. Once every rule holds, pack or spread scheduling places the rest, so `topology_spread` guarantees coverage, not even counts. Downscaling and node compaction keep each floor too. A stop that would leave fewer domains than a floor at the new replica count is skipped. A rolling update can lose coverage until the new replicas cover the domains, because replicas of the old version don't count toward a floor and their stops are never refused. Under a required rule, the update first stops old replicas in domains the new ones don't cover yet, within its usual batch and surge limits.

Rules apply in list order. When no node with room holds every rule, the last listed rule that isn't required gives way first. By default a rule is best effort. It is capped at the replica count and at the domains the replica could use, and it never holds a replica back. With `required=True`, a rule is only capped at the replica count. Until a node with room joins a missing domain, as many replicas wait as there are domains missing, and the rest place under the remaining rules. While the floor is unmet, Ray Serve keeps a request pending so the cluster autoscaler can add a node in a missing domain. With `wait_timeout_s`, a waiting replica is placed without the rule once that time passes. A required rule's `min_domains` can't exceed `num_replicas`, or `min_replicas` with autoscaling.

Once a deployment has stayed `HEALTHY` for `RAY_SERVE_NODE_COMPACTION_DELAY_S`, Ray Serve moves a running replica to a node with room where it holds more of its rules, counted from the top. A move starts the replacement first and stops the old replica once the replacement runs. Moves run with pack and spread scheduling alike. A deployment with a placement group strategy other than `STRICT_PACK` is never moved. When a rule isn't met, the deployment's status message names it, and the `serve_topology_spread_covered_domains` and `serve_topology_spread_floor_domains` metrics report each rule's coverage next to its floor.

With placement groups, the rules apply to bundle 0, which holds the replica actor. Ray Serve aims the group at the node it picks and passes the rules to Ray Core as the group's fallback strategy, so Ray Core relaxes them in the same order. You can't set `topology_spread` together with `gang_scheduling_config`.

You can also specify this in a config file:

```yaml
applications:
  - name: my_app
    import_path: my_module:app
    deployments:
      - name: Ranker
        num_replicas: 6
        topology_spread:
          - label_key: ray.io/availability-zone
            min_domains: 2
            required: true
            wait_timeout_s: 600
          - label_key: ray.io/node-id
            min_domains: 3
```

### Reserve resources with placement groups

For more details on placement group strategies, see the [Ray Core placement groups documentation](ray-placement-group-doc-ref).

A **placement group** is a Ray primitive that reserves a group of resources (called **bundles**) across one or more nodes in your cluster. When you configure [`placement_group_bundles`](../api/doc/ray.serve.deployment_decorator.rst) for a Ray Serve deployment, Ray creates a dedicated placement group for *each replica*, ensuring those resources are reserved and available for that replica's use.

A **bundle** is a dictionary specifying resource requirements, such as `{"CPU": 2, "GPU": 1}`. When you define multiple bundles, you're telling Ray to reserve multiple sets of resources that can be placed according to your chosen strategy.

#### Controlling placement group location with label selectors
You can further refine where placement groups are scheduled using a `placement_group_bundle_label_selector`. This field defines a list of label selectors to apply per-bundle when scheduling the Serve deployment. This allows you to restrict the nodes where your bundles (and therefore your replicas) are placed based on Ray node labels. For more information on Ray label selectors, see [Use labels to control scheduling](../../core/scheduling/labels.md).

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __placement_group_labels_start__
:end-before: __placement_group_labels_end__
:language: python
```

The `placement_group_bundle_label_selector` accepts a list of dictionaries.
- Single selector: If you provide a list containing a single dictionary, that selector is applied to all bundles in `placement_group_bundles`.
- Per-bundle selector: If you provide a list of multiple dictionaries, the length must match `placement_group_bundles`. The *i*-th selector applies to the *i*-th bundle.

#### What placement groups and bundles mean

The following diagram illustrates how a deployment with `placement_group_bundles=[{"GPU": 1}, {"GPU": 1}, {"CPU": 4}]` and [`placement_group_strategy`](../api/doc/ray.serve.deployment_decorator.rst)` set to  "STRICT_PACK"` is scheduled:

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│                              Node (8 CPUs, 4 GPUs)                          │
│  ┌───────────────────────────────────────────────────────────────────────┐  │
│  │                     Placement Group (per replica)                     │  │
│  │                                                                       │  │
│  │   ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────────┐   │  │
│  │   │   Bundle 0      │  │   Bundle 1      │  │     Bundle 2        │   │  │
│  │   │   {"GPU": 1}    │  │   {"GPU": 1}    │  │    {"CPU": 4}       │   │  │
│  │   │                 │  │                 │  │                     │   │  │
│  │   │ ┌─────────────┐ │  │ ┌─────────────┐ │  │ ┌─────────────────┐ │   │  │
│  │   │ │   Replica   │ │  │ │   Worker    │ │  │ │  Worker Tasks   │ │   │  │
│  │   │ │   Actor     │ │  │ │   Actor     │ │  │ │  (preprocessing)│ │   │  │
│  │   │ │  (main GPU) │ │  │ │ (2nd GPU)   │ │  │ │                 │ │   │  │
│  │   │ └─────────────┘ │  │ └─────────────┘ │  │ └─────────────────┘ │   │  │
│  │   └─────────────────┘  └─────────────────┘  └─────────────────────┘   │  │
│  │           ▲                                                           │  │
│  │           │                                                           │  │
│  │    Replica runs in                                                    │  │
│  │    first bundle                                                       │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────┘

With STRICT_PACK: All bundles guaranteed on same node
```

Consider a deployment with `placement_group_bundles=[{"GPU": 1}, {"GPU": 1}, {"CPU": 4}]`:

- Ray reserves 3 bundles of resources for each replica
- The replica actor runs in the **first bundle** (so `ray_actor_options` must fit within it)
- The remaining bundles are available for worker actors/tasks spawned by the replica
- All child actors and tasks are automatically scheduled within the placement group

This is different from simply requesting resources in `ray_actor_options`. With `ray_actor_options={"num_gpus": 2}`, your replica actor gets 2 GPUs but you have no control over where additional worker processes run. With placement groups, you explicitly reserve resources for both the replica and its workers.

#### When to use placement groups

| Scenario | Why placement groups help |
|----------|---------------------------|
| **Model parallelism** | Tensor parallelism or pipeline parallelism requires multiple GPUs that must communicate efficiently. Use `STRICT_PACK` to guarantee all GPUs are on the same node. For example, vLLM with `tensor_parallel_size=4` and the Ray distributed executor backend spawns 4 Ray worker actors (one per GPU shard), all of which must be on the same node for efficient inter-GPU communication via NVLink/NVSwitch. |
| **Replica spawns workers** | Your deployment creates Ray actors or tasks for parallel processing. Placement groups reserve resources for these workers. For example, a video processing service that spawns Ray tasks to decode frames in parallel, or a batch inference service using Ray Data to preprocess inputs before model inference. |
| **Cross-node distribution** | You need bundles spread across different nodes. Use `SPREAD` or `STRICT_SPREAD`. For example, serving a model with a massive embedding table (such as a recommendation model with billions of item embeddings) that must be sharded across multiple nodes because it exceeds single-node memory. Each bundle holds one shard, and `STRICT_SPREAD` ensures each shard is on a separate node. |

Don't use placement groups when:
- Your replica is self-contained and doesn't spawn additional actors/tasks
- You only need simple resource requirements (use `ray_actor_options` instead)
- You want to use `max_replicas_per_node`. The combination of these two options is not supported today.

:::{note}
**How `max_replicas_per_node` works:** Ray Serve creates a synthetic custom resource for each deployment. Every node implicitly has 1.0 of this resource, and each replica requests `1.0 / max_replicas_per_node` of it. For example, with `max_replicas_per_node=3`, each replica requests ~0.33 of the resource, so only 3 replicas can fit on a node before the resource is exhausted. This mechanism relies on Ray's standard resource scheduling, which conflicts with placement group scheduling.
:::

#### Configuring placement groups

The following example reserves 2 GPUs for each replica using a strict pack strategy:

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __placement_group_start__
:end-before: __placement_group_end__
:language: python
```

The replica actor is scheduled in the first bundle, so the resources specified in `ray_actor_options` must be a subset of the first bundle's resources. All actors and tasks created by the replica are scheduled in the placement group by default (`placement_group_capture_child_tasks=True`).

### Target nodes with labels

You can use label selectors in [`ray_actor_options`](../api/doc/ray.serve.deployment_decorator.rst) to target replicas to specific nodes. This is the recommended approach for controlling which nodes run your replicas.

Then configure your deployment to require the specific labels:

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __label_selectors_start__
:end-before: __label_selectors_end__
:language: python
```

First, start your Ray nodes with labels that identify their capabilities:

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __label_selector_main_start__
:end-before: __label_selector_main_end__
:language: python
```

#### Soft constraints with `fallback_strategy`

By default, a `label_selector` acts as a hard constraint. If no node matches the selector, the replica remains pending indefinitely. You can relax this requirement by providing a `fallback_strategy` in `ray_actor_options`.

```{literalinclude} ../doc_code/replica_scheduling.py
:start-after: __fallback_strategy_start__
:end-before: __fallback_strategy_end__
:language: python
```

This allows you to express preferences. For example, when using PACK scheduling, the scheduler will attempt to find a node that matches the `label_selector` first. If no available node is found, the scheduler will retry scheduling using the rules defined in your fallback strategy.

Label selectors and fallback strategies offer several advantages for Ray Serve deployments:

- **Expressive placement constraints**: Ray automatically detects and populates labels for node attributes like `ray.io/accelerator-type`, or you can add custom labels at startup using the `--labels` flag. You can target these labels utilizing familiar Kubernetes-like syntax with complex operators (equality, negation (`!`), inclusion (`in`), and exclusion (`!in`)) to precisely filter which nodes run your replicas.
- **Autoscaler-aware**: The Ray autoscaler understands label selectors and can provision nodes with the required labels automatically.
- **Soft constraints**: Unlike custom resources which are strict requirements, label selectors can also be specified in the `fallback_strategy` field. This allows you to define preferred scheduling options while permitting the scheduler to utilize alternative nodes if the primary targets are unavailable, preventing deployments from stalling.

## Environment variables

These environment variables modify Ray Serve's scheduling behavior. Set them before starting Ray.

### `RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY`

**Default**: `0` (disabled)

When enabled, switches from spread scheduling to **pack scheduling**. Pack scheduling:
- Packs replicas onto fewer nodes to minimize resource fragmentation
- Sorts pending replicas by resource requirements (largest first)
- Prefers scheduling on nodes that already have replicas (non-idle nodes)
- Uses best-fit bin packing to find the optimal node for each replica

```bash
export RAY_SERVE_USE_PACK_SCHEDULING_STRATEGY=1
ray start --head
```
**When to use pack scheduling:** When you run many small deployments (such as 10 models each needing 0.5 CPUs), spread scheduling scatters them across nodes, wasting capacity. Pack scheduling fills nodes efficiently before using new ones. Cloud providers bill per node-hour. Packing replicas onto fewer nodes allows idle nodes to be released by the autoscaler, directly reducing your bill.

**When to avoid pack scheduling:** High availability is critical and you want replicas spread across nodes

:::{note}
Pack scheduling picks a node only for replicas without a placement group and for `STRICT_PACK` placement groups, whose bundles all land on one node. Ray Core places a placement group with the `PACK`, `SPREAD`, or `STRICT_SPREAD` strategy itself, because its bundles may span nodes. Pack scheduling stays on for every other deployment.
:::

#### Node compaction

Pack scheduling only decides where new replicas go. As deployments scale down or get deleted, nodes end up partially used, so the scheduler also actively compacts the cluster.

Once every deployment has stayed `HEALTHY` for `RAY_SERVE_NODE_COMPACTION_DELAY_S` seconds and no node is draining, the scheduler looks for a worker node whose replicas all fit onto the other nodes that already run replicas. Replicas held for a required `topology_spread` rule don't count against this, so a deployment whose other replicas all run counts as settled. If several nodes qualify, it picks the largest. It compares resources in the same priority order that pack scheduling uses. The custom resources named in `RAY_SERVE_HIGH_PRIORITY_CUSTOM_RESOURCES` come first, then GPU, then CPU, then memory, then any remaining custom resources. A node with more of a higher priority resource always wins, whatever its other resources. Among nodes that compare equal, the scheduler picks the one with the fewest replicas to move. For each replica on the chosen node, the scheduler starts a replacement on another node and stops the old replica only after the replacement is running, so serving capacity never dips. Once the node is empty, the scheduler keeps new replicas off it until the autoscaler drains it, and counts the compaction as complete only then.

The scheduler cancels a compaction when new replicas land on the target node, when a replica it places has no room on any other node, or when the compaction doesn't finish within `RAY_SERVE_COMPACTION_TIMEOUT_S`. That time limit includes the wait for the drain. After each cancellation it doubles the wait before the next attempt, up to `RAY_SERVE_COMPACTION_MAX_BACKOFF_TIME_S`. The scheduler never compacts the head node or a node that runs a replica of a deployment with `gang_scheduling_config`. An ingress request router replica doesn't block compaction of a node that also runs ordinary replicas. Ray Serve pins one router replica to each proxy node, and the proxy leaves the node with its router replica once the other replicas have left. A node that runs nothing but router replicas is never a compaction target, because it has nothing to migrate and it empties itself once the proxy leaves. When a scan of a stable cluster finds nothing to compact, the scheduler waits 10 seconds before scanning again. The scheduler doesn't compact at all while any deployment uses a placement group other than `STRICT_PACK`. Ray Core places such groups itself, and their other bundles can keep a node from emptying. The `serve_num_compacted_nodes` metric counts completed compactions.

### `RAY_SERVE_NODE_COMPACTION_DELAY_S`

**Default**: `300`

How long every deployment must stay `HEALTHY` before the scheduler starts a new node compaction, which only runs with pack scheduling. It's also how long a deployment must stay `HEALTHY` before Ray Serve moves its replicas toward their `topology_spread` rules, with pack or spread scheduling.

### `RAY_SERVE_COMPACTION_TIMEOUT_S`

**Default**: `1800`

How long a node compaction can run before the scheduler cancels it. This time includes the wait for the autoscaler to drain the emptied node. The controller logs a warning after one minute and again after 10 minutes.

### `RAY_SERVE_COMPACTION_MAX_BACKOFF_TIME_S`

**Default**: `3600`

Upper bound on the wait between compaction attempts after a cancellation or timeout.

### `RAY_SERVE_MIN_REPLICA_NODES`

**Default**: `1`

A best effort floor on the nodes that every deployment without `topology_spread` covers, the same as `topology_spread=[TopologySpread(label_key="ray.io/node-id", min_domains=N)]`. The default adds no rule. Setting `topology_spread`, even to an empty list, replaces it. Deployments with `gang_scheduling_config` are exempt.

### `RAY_SERVE_REBALANCE_RULES`

**Default**: `1`

Whether Ray Serve moves running replicas toward their `topology_spread` rules once their deployment settles. Set it to `0` to turn moves off.

### `RAY_SERVE_HIGH_PRIORITY_CUSTOM_RESOURCES`

**Default**: empty

A comma-separated list of custom resource names that should be prioritized when sorting replicas for pack scheduling. Resources listed earlier have higher priority.

```bash
export RAY_SERVE_HIGH_PRIORITY_CUSTOM_RESOURCES="TPU,custom_accelerator"
ray start --head
```

When pack scheduling is enabled, the scheduler first filters the cluster to find nodes that match the `label_selector` (if specified). It then sorts the pending replicas by resource requirements to pack them efficiently. The priority order for sorting replicas is:
1. Custom resources in `RAY_SERVE_HIGH_PRIORITY_CUSTOM_RESOURCES` (in order)
2. GPU
3. CPU
4. Memory
5. Other custom resources

This ensures that replicas requiring high-priority resources are scheduled first, reducing the chance of resource fragmentation.

## See also

- [Resource allocation](serve-resource-allocation) for configuring CPU, GPU, and other resources
- [Autoscaling](serve-autoscaling) for automatically adjusting replica count
- [Ray placement groups](ray-placement-group-doc-ref) for advanced resource co-location
