# ruff: noqa: E501

from typing import Optional

from ray.dashboard.modules.metrics.dashboards.common import (
    K8S_DISK_USAGE_NOTE,
    DashboardConfig,
    Panel,
    Row,
    Target,
)

"""
Queries for autoscaler resources.
"""
# Note: MAX & USED resources are reported from raylet to provide the most up to date information.
# But MAX + PENDING data is coming from the autoscaler. That said, MAX + PENDING can be
# more outdated. it is harmless because the actual MAX will catch up with MAX + PENDING
# eventually.
MAX_CPUS = 'sum(autoscaler_cluster_resources{{resource="CPU",{global_filters}}})'
PENDING_CPUS = 'sum(autoscaler_pending_resources{{resource="CPU",{global_filters}}})'
MAX_GPUS = 'sum(autoscaler_cluster_resources{{resource="GPU",{global_filters}}})'
PENDING_GPUS = 'sum(autoscaler_pending_resources{{resource="GPU",{global_filters}}})'
MAX_NPUS = 'sum(autoscaler_cluster_resources{{resource="NPU",{global_filters}}})'
PENDING_NPUS = 'sum(autoscaler_pending_resources{{resource="NPU",{global_filters}}})'
MAX_MEMORY = 'sum(autoscaler_cluster_resources{{resource="memory",{global_filters}}})'
PENDING_MEMORY = (
    'sum(autoscaler_pending_resources{{resource="memory",{global_filters}}})'
)


def max_plus_pending(max_resource, pending_resource):
    return f"({max_resource} or vector(0)) + ({pending_resource} or vector(0))"


MAX_PLUS_PENDING_CPUS = max_plus_pending(MAX_CPUS, PENDING_CPUS)
MAX_PLUS_PENDING_GPUS = max_plus_pending(MAX_GPUS, PENDING_GPUS)
MAX_PLUS_PENDING_NPUS = max_plus_pending(MAX_NPUS, PENDING_NPUS)
MAX_PLUS_PENDING_MEMORY = max_plus_pending(MAX_MEMORY, PENDING_MEMORY)

MAX_PERCENTAGE_EXPRESSION = (
    "100"  # To help draw the max limit line on percentage panels
)

# !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
# IMPORTANT: Please keep this in sync with Metrics.tsx and ray-metrics.rst
# !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
OVERVIEW_AND_HEALTH_PANELS = [
    Panel(
        id=24,
        title="Node Count",
        description='Note: not impacted by "Instance" variable.\n\nA total number of active failed, and pending nodes from the cluster. \n\nACTIVE: A node is alive and available.\n\nFAILED: A node is dead and not available. The node is considered dead when the raylet process on the node is terminated. The node will get into the failed state if it cannot be provided (e.g., there\'s no available node from the cloud provider) or failed to setup (e.g., setup_commands have errors). \n\nPending: A node is being started by the Ray cluster launcher. The node is unavailable now because it is being provisioned and initialized.',
        unit="nodes",
        targets=[
            Target(
                expr="sum(autoscaler_active_nodes{{{global_filters}}}) by (NodeType)",
                legend="Active Nodes: {{NodeType}}",
            ),
            Target(
                expr="sum(autoscaler_recently_failed_nodes{{{global_filters}}}) by (NodeType)",
                legend="Failed Nodes: {{NodeType}}",
            ),
            Target(
                expr="sum(autoscaler_pending_nodes{{{global_filters}}}) by (NodeType)",
                legend="Pending Nodes: {{NodeType}}",
            ),
        ],
    ),
    Panel(
        id=41,
        title="Cluster Utilization",
        description="Aggregated utilization of all physical resources (CPU, GPU, memory, disk, or etc.) across the cluster.",
        unit="%",
        targets=[
            # CPU
            Target(
                expr='avg(ray_node_cpu_utilization{{instance=~"$Instance",{global_filters}}})',
                legend="CPU (physical)",
            ),
            # GPU
            Target(
                expr='sum(ray_node_gpus_utilization{{instance=~"$Instance",{global_filters}}}) / on() (sum(ray_node_gpus_available{{instance=~"$Instance",{global_filters}}}) or vector(0))',
                legend="GPU (physical)",
            ),
            # Ascend NPU AI Core
            Target(
                expr='avg(ray_node_npus_utilization{{instance=~"$Instance",{global_filters}}})',
                legend="NPU AI Core (physical)",
            ),
            # Memory
            Target(
                expr='sum(ray_node_mem_used_host{{instance=~"$Instance",{global_filters}}}) / on() (sum(ray_node_mem_total_host{{instance=~"$Instance",{global_filters}}})) * 100',
                legend="Memory (RAM)",
            ),
            # GRAM
            Target(
                expr='sum(ray_node_gram_used{{instance=~"$Instance",{global_filters}}}) / on() (sum(ray_node_gram_available{{instance=~"$Instance",{global_filters}}}) + sum(ray_node_gram_used{{instance=~"$Instance",{global_filters}}})) * 100',
                legend="GRAM",
            ),
            # Ascend NPU HBM
            Target(
                expr='sum(ray_node_npu_hbm_used{{instance=~"$Instance",{global_filters}}}) / on() (sum(ray_node_npu_hbm_available{{instance=~"$Instance",{global_filters}}}) + sum(ray_node_npu_hbm_used{{instance=~"$Instance",{global_filters}}})) * 100',
                legend="NPU HBM",
            ),
            # Object Store
            Target(
                expr='sum(ray_object_store_memory{{instance=~"$Instance",{global_filters}}}) / on() sum(ray_resources{{Name="object_store_memory",instance=~"$Instance",{global_filters}}}) * 100',
                legend="Object Store Memory",
            ),
            # Disk
            Target(
                expr='sum(ray_node_disk_usage{{instance=~"$Instance",{global_filters}}}) / on() (sum(ray_node_disk_free{{instance=~"$Instance",{global_filters}}}) + sum(ray_node_disk_usage{{instance=~"$Instance",{global_filters}}})) * 100',
                legend="Disk",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=44,
        title="Ray OOM Kills (Tasks and Actors)",
        description="The number of tasks and actors killed by the Ray Out of Memory killer due to high memory pressure. Metrics are broken down by IP and the name. https://docs.ray.io/en/master/ray-core/scheduling/ray-oom-prevention.html. Note: The RayNodeType filter does not work on this graph.",
        unit="failures",
        targets=[
            Target(
                expr='sum(ray_memory_manager_worker_eviction_total{{instance=~"$Instance", {global_filters}}}) by (Name, instance)',
                legend="OOM Killed: {{Name}}, {{instance}}",
            ),
        ],
    ),
    Panel(
        id=65,
        title="Unexpected System Level Worker Failures",
        description="The number of workers (potentially tasks or actors) that disconnected from the raylet unexpectedly. "
        "This typically indicates the worker process unexpectedly failed due to "
        "a Ray system error or a kernel kill (e.g. OOM, SIGKILL, Bad exit code). "
        "Note that this metric only includes OOM kills from the kernel and does not "
        "include OOM kills from Ray's memory monitor. "
        "If errors of this type is encountered when the node is under memory pressure, "
        "The failures are likely OOM kills.",
        unit="failures",
        targets=[
            Target(
                expr='sum(ray_node_manager_unexpected_worker_failure_total{{instance=~"$Instance", {global_filters}}}) by (Type, Name, instance)',
                legend="Unexpected worker failure: {{Name}}, {{Type}}, {{instance}}",
            ),
        ],
    ),
]

RAY_TASKS_ACTORS_PLACEMENT_GROUPS_PANELS = [
    Panel(
        id=26,
        title="All Tasks by State",
        description="Current count of tasks, grouped by scheduler state (e.g., pending, running, finished).\n\nState: the task state, as described by rpc::TaskStatus proto in common.proto. Task resubmissions due to failures or object reconstruction are shown with (retry) in the label.",
        unit="tasks",
        targets=[
            Target(
                expr='sum(max_over_time(ray_tasks{{IsRetry="0",State=~"FINISHED|FAILED",instance=~"$Instance",{global_filters}}}[14d])) by (State) or clamp_min(sum(ray_tasks{{IsRetry="0",State!~"FINISHED|FAILED",instance=~"$Instance",{global_filters}}}) by (State), 0)',
                legend="{{State}}",
            ),
            Target(
                expr='sum(max_over_time(ray_tasks{{IsRetry!="0",State=~"FINISHED|FAILED",instance=~"$Instance",{global_filters}}}[14d])) by (State) or clamp_min(sum(ray_tasks{{IsRetry!="0",State!~"FINISHED|FAILED",instance=~"$Instance",{global_filters}}}) by (State), 0)',
                legend="{{State}} (retry)",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=35,
        title="Active Tasks by Name",
        description="Current count of active tasks (i.e. pending or running; not finished), grouped by task name. Task resubmissions due to failures or object reconstruction are shown with (retry) in the label.",
        unit="tasks",
        targets=[
            Target(
                expr='clamp_min(sum(ray_tasks{{IsRetry="0",State!~"FINISHED|FAILED",instance=~"$Instance",{global_filters}}}) by (Name), 0)',
                legend="{{Name}}",
            ),
            Target(
                expr='clamp_min(sum(ray_tasks{{IsRetry!="0",State!~"FINISHED|FAILED",instance=~"$Instance",{global_filters}}}) by (Name), 0)',
                legend="{{Name}} (retry)",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=38,
        title="Running Tasks by Name",
        description="Current count of tasks that are currently executing, grouped by task name. Task resubmissions due to failures or object reconstruction are shown with (retry) in the label.",
        unit="tasks",
        targets=[
            Target(
                expr='clamp_min(sum(ray_tasks{{IsRetry="0",State=~"RUNNING*",instance=~"$Instance",{global_filters}}}) by (Name), 0)',
                legend="{{Name}}",
            ),
            Target(
                expr='clamp_min(sum(ray_tasks{{IsRetry!="0",State=~"RUNNING*",instance=~"$Instance",{global_filters}}}) by (Name), 0)',
                legend="{{Name}} (retry)",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=64,
        title="Running Tasks by Node",
        description="Current count of tasks that are currently executing, grouped by node.",
        unit="tasks",
        targets=[
            Target(
                expr='clamp_min(sum(ray_tasks{{State=~"RUNNING*",Source="executor",instance=~"$Instance",{global_filters}}}) by (instance), 0)',
                legend="{{instance}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=33,
        title="All Actors by State",
        description='Note: not impacted by "Instance" variable.\n\nCurrent count of actors, grouped by lifecycle state (e.g., alive, restarting, dead/terminated).\n\nState: the actor state, as described by rpc::ActorTableData proto in gcs.proto.',
        unit="actors",
        targets=[
            Target(
                expr='sum(ray_actors{{Source="gcs",{global_filters}}}) by (State)',
                legend="{{State}}",
            )
        ],
    ),
    Panel(
        id=42,
        title="Alive Actors by State",
        description="Current count of alive actors (i.e. not dead/terminated), grouped by state.\n\nState: the actor state, as described by rpc::ActorTableData proto in gcs.proto.",
        unit="actors",
        targets=[
            Target(
                expr='sum(ray_actors{{Source="executor",NodeAddress=~"$Instance",{global_filters}}}) by (State)',
                legend="{{State}}",
            )
        ],
    ),
    Panel(
        id=36,
        title="Alive Actors by Name",
        description="Current count of alive actors, grouped by actor name.",
        unit="actors",
        targets=[
            Target(
                expr='sum(ray_actors{{State!="DEAD",Source="executor",NodeAddress=~"$Instance",{global_filters}}}) by (Name)',
                legend="{{Name}}",
            )
        ],
    ),
    Panel(
        id=40,
        title="All Placement Groups by State",
        description='Note: not impacted by "Instance" variable.\n\nCurrent count of placement groups, grouped by state.\n\nState: the placement group state, as described by the rpc::PlacementGroupTableData proto in gcs.proto.',
        unit="placement groups",
        targets=[
            Target(
                expr="sum(ray_placement_groups{{{global_filters}}}) by (State)",
                legend="{{State}}",
            )
        ],
    ),
    Panel(
        id=29,
        title="Object Store Memory by Location",
        description="Object store memory usage by location. The dotted line indicates the object store memory capacity. This metric can go over the max capacity in case of spillage to disk.\n\nLocation: where the memory was allocated, which is MMAP_SHM or MMAP_DISK to indicate memory-mapped page, SPILLED to indicate spillage to disk, and WORKER_HEAP for objects small enough to be inlined in worker memory.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_object_store_memory{{instance=~"$Instance",{global_filters}}}) by (Location)',
                legend="{{Location}}",
            ),
            Target(
                expr='sum(ray_resources{{Name="object_store_memory",instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
]

RAY_RESOURCES_PANELS = [
    Panel(
        id=27,
        title="Logical CPUs Usage",
        description="Logical CPU usage of Ray. The dotted line indicates the total number of CPUs. The logical CPU is allocated by `num_cpus` arguments from tasks and actors. PENDING means the number of CPUs that will be available when new nodes are up after the autoscaler scales up.\n\nNOTE: Ray's logical CPU is different from physical CPU usage. Ray's logical CPU is allocated by `num_cpus` arguments.",
        unit="cores",
        targets=[
            Target(
                expr='sum(ray_resources{{Name="CPU",State="USED",instance=~"$Instance",{global_filters}}}) by (instance)',
                legend="CPU Usage: {{instance}}",
            ),
            Target(
                expr='sum(ray_resources{{Name="CPU",instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
            # If max + pending > max, we display this value.
            # (A and predicate) means to return A when the predicate satisfies in PromSql.
            Target(
                expr=f"({MAX_PLUS_PENDING_CPUS} and {MAX_PLUS_PENDING_CPUS} > ({MAX_CPUS} or vector(0)))",
                legend="MAX + PENDING",
            ),
        ],
    ),
    Panel(
        id=28,
        title="Logical GPUs Usage",
        description="Logical GPU usage of Ray. The dotted line indicates the total number of GPUs. The logical GPU is allocated by `num_gpus` arguments from tasks and actors. PENDING means the number of GPUs that will be available when new nodes are up after the autoscaler scales up.",
        unit="GPUs",
        targets=[
            Target(
                expr='sum(ray_resources{{Name="GPU",State="USED",instance=~"$Instance",{global_filters}}}) by (instance)',
                legend="GPU Usage: {{instance}}",
            ),
            Target(
                expr='sum(ray_resources{{Name="GPU",instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
            # If max + pending > max, we display this value.
            # (A and predicate) means to return A when the predicate satisfies in PromSql.
            Target(
                expr=f"({MAX_PLUS_PENDING_GPUS} and {MAX_PLUS_PENDING_GPUS} > ({MAX_GPUS} or vector(0)))",
                legend="MAX + PENDING",
            ),
        ],
    ),
    Panel(
        id=72,
        title="Logical NPU Usage",
        description='Logical NPU usage of Ray. The dotted line indicates the total number of NPUs. The logical NPU is allocated by `resources={"NPU": ...}` arguments from tasks and actors. PENDING means the number of NPUs that will be available when new nodes are up after the autoscaler scales up.',
        unit="NPUs",
        targets=[
            Target(
                expr='sum(ray_resources{{Name="NPU",State="USED",instance=~"$Instance",{global_filters}}}) by (instance)',
                legend="NPU Usage: {{instance}}",
            ),
            Target(
                expr='sum(ray_resources{{Name="NPU",instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
            # If max + pending > max, we display this value.
            # (A and predicate) means to return A when the predicate satisfies in PromSql.
            Target(
                expr=f"({MAX_PLUS_PENDING_NPUS} and {MAX_PLUS_PENDING_NPUS} > ({MAX_NPUS} or vector(0)))",
                legend="MAX + PENDING",
            ),
        ],
    ),
    Panel(
        id=61,
        title="Logical Memory Usage",
        description="Logical memory usage of Ray by node. The dotted line indicates the total amount of memory available. Logical memory refers to Ray's view of memory resources allocated to tasks and actors. PENDING means the amount of memory that will be available when new nodes are up after the autoscaler scales up.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_resources{{Name="memory",State="USED",instance=~"$Instance",{global_filters}}}) by (instance)',
                legend="Memory Usage: {{instance}}",
            ),
            Target(
                expr='sum(ray_resources{{Name="memory",instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
            Target(
                expr=f"({MAX_PLUS_PENDING_MEMORY} and {MAX_PLUS_PENDING_MEMORY} > ({MAX_MEMORY} or vector(0)))",
                legend="MAX + PENDING",
            ),
        ],
    ),
    Panel(
        id=58,
        title="Object Store Memory Usage",
        description="Object store memory usage by instance, including memory that has been spilled to disk. The dotted line indicates the object store memory capacity. This metric can go over the max capacity in case of spillage to disk.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_object_store_memory{{instance=~"$Instance",{global_filters}}}) by (instance)',
                legend="{{instance}}",
            ),
            Target(
                expr='sum(ray_resources{{Name="object_store_memory",instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=59,
        title="Object Store Memory Usage %",
        description="Object store memory usage % by instance, including memory that has been spilled to disk. This metric can go over 100% in case of spillage to disk.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_object_store_memory{{instance=~"$Instance",{global_filters}}}) by (instance) * 100 / sum(ray_resources{{Name="object_store_memory",instance=~"$Instance",{global_filters}}}) by (instance)',
                legend="{{instance}}",
            ),
            Target(
                expr=MAX_PERCENTAGE_EXPRESSION,  # To show the memory limit visually
                legend="MAX",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=60,
        title="Object Store Memory Spilled to Disk",
        description="Object store memory that has been spilled to disk, by instance.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_object_store_memory{{instance=~"$Instance",Location="SPILLED",{global_filters}}}) by (instance)',
                legend="{{instance}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
]

NODE_HARDWARE_UTILIZATION_BY_RAY_COMPONENT_PANELS = [
    Panel(
        id=37,
        title="Node CPU Usage by Component",
        description="The physical (hardware) CPU usage across the cluster, broken down by component. This reports the summed CPU usage per Ray component. Ray components consist of system components (e.g., raylet, gcs, dashboard, or agent) and the process (that contains method names) names of running tasks/actors.",
        unit="cores",
        targets=[
            Target(
                # ray_component_cpu_percentage returns a percentage that can be > 100. It means that it uses more than 1 CPU.
                expr='sum(ray_component_cpu_percentage{{instance=~"$Instance",{global_filters}}}) by (Component) / 100',
                legend="{{Component}}",
            ),
            Target(
                expr='sum(ray_node_cpu_count{{instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=34,
        title="Node Memory Usage by Component",
        description="The physical (hardware) memory usage across the cluster, broken down by component. This reports the summed RSS-SHM per Ray component, which corresponds to an approximate memory usage per proc. Ray components consist of system components (e.g., raylet, gcs, dashboard, or agent) and the process (that contains method names) names of running tasks/actors.",
        unit="bytes",
        targets=[
            Target(
                expr='(sum(ray_component_rss_bytes{{instance=~"$Instance",{global_filters}}}) by (Component)) - (sum(ray_component_shared_bytes{{instance=~"$Instance",{global_filters}}}) by (Component))',
                legend="{{Component}}",
            ),
            Target(
                expr='sum(ray_node_mem_shared_bytes{{instance=~"$Instance",{global_filters}}})',
                legend="shared_memory",
            ),
            Target(
                expr='min(label_replace(sum(ray_node_mem_total_host{{instance=~"$Instance",{global_filters}}}), "mem_cap_source", "host", "", "") or label_replace(sum(ray_node_cgroup_mem_total{{instance=~"$Instance",{global_filters}}}), "mem_cap_source", "cgroup", "", ""))',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=45,
        title="Node GPU Usage by Component",
        description="The physical (hardware) GPU usage across the cluster, broken down by component. This reports the summed GPU usage per Ray component.",
        unit="GPUs",
        targets=[
            Target(
                expr='sum(ray_component_gpu_percentage{{instance=~"$Instance",{global_filters}}} / 100) by (Component)',
                legend="{{Component}}",
            ),
        ],
    ),
    Panel(
        id=46,
        title="Node GPU Memory Usage by Component",
        description="The physical (hardware) GPU memory usage across the cluster, broken down by component. This reports the summed GPU memory usage per Ray component.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_component_gpu_memory_mb{{instance=~"$Instance",{global_filters}}} * 1024 * 1024) by (Component)',
                legend="{{Component}}",
            ),
            Target(
                expr='(sum(ray_node_gram_available{{instance=~"$Instance",{global_filters}}}) + sum(ray_node_gram_used{{instance=~"$Instance",{global_filters}}})) * 1024 * 1024',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=66,
        title="Node NPU Memory Usage by Component",
        description="The physical (hardware) Ascend NPU memory usage across the cluster, broken down by Ray component. This reports the summed NPU memory usage per component.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_component_npu_memory_mb{{instance=~"$Instance",{global_filters}}} * 1024 * 1024) by (Component)',
                legend="{{Component}}",
            ),
            Target(
                expr='sum(ray_node_npu_hbm_available{{instance=~"$Instance",{global_filters}}}) + sum(ray_node_npu_hbm_used{{instance=~"$Instance",{global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
]

NODE_HARDWARE_UTILIZATION_PANELS = [
    Panel(
        id=2,
        title="Node CPU Usage",
        description="The physical (hardware) CPU usage for each node.",
        unit="cores",
        targets=[
            Target(
                expr='sum(ray_node_cpu_utilization{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}} * ray_node_cpu_count{{instance=~"$Instance", RayNodeType=~"$RayNodeType",{global_filters}}} / 100) by (instance, RayNodeType)',
                legend="CPU Usage: {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_cpu_count{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=54,
        title="Node CPU Usage %",
        description="The percentage of physical (hardware) CPU usage for each node.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_node_cpu_utilization{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="CPU Usage: {{instance}} ({{RayNodeType}})",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=4,
        title="Node Memory Usage (heap + object store)",
        description="The physical (hardware) memory usage for each node. The dotted line means the total amount of memory from the cluster. "
        "Node memory is a sum of object store memory (shared memory) and heap memory.\n\n"
        "Host targets reflect memory as reported by the host machine. "
        "Container targets reflect cgroup-limited memory and are only emitted when the ray node reside within a cgroup.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_node_mem_used_host{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Memory Used (Host): {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_mem_total_host{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}})',
                legend="MAX",
            ),
            Target(
                expr='sum(ray_node_cgroup_mem_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Memory Used (Container): {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_cgroup_mem_total{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}})',
                legend="Container MAX",
            ),
        ],
    ),
    Panel(
        id=48,
        title="Node Memory Usage % (heap + object store)",
        description="The percentage of physical (hardware) memory usage for each node.\n\n"
        "Host targets reflect memory as reported by the host machine. "
        "Container targets reflect cgroup-limited memory and are only emitted when the ray node reside within a cgroup.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_node_mem_used_host{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType) * 100 / sum(ray_node_mem_total_host{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Memory Used (Host): {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_cgroup_mem_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType) * 100 / sum(ray_node_cgroup_mem_total{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Memory Used (Container): {{instance}} ({{RayNodeType}})",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=6,
        title="Node Disk Usage",
        description="Node's physical (hardware) disk usage. The dotted line means the total amount of disk space from the cluster.\n\n"
        "NOTE: When Ray is deployed within a container, this shows the disk usage from the host machine.\n\n"
        + K8S_DISK_USAGE_NOTE,
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_node_disk_usage{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Disk Used: {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_disk_free{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) + sum(ray_node_disk_usage{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=57,
        title="Node Disk Usage %",
        description="Node's physical (hardware) disk usage.\n\n"
        "NOTE: When Ray is deployed within a container, this shows the disk usage from the host machine.\n\n"
        + K8S_DISK_USAGE_NOTE,
        unit="%",
        targets=[
            Target(
                expr='sum(ray_node_disk_usage{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType) * 100 / (sum(ray_node_disk_free{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType) + sum(ray_node_disk_usage{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType))',
                legend="Disk Used: {{instance}} ({{RayNodeType}})",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=8,
        title="Node GPU Usage",
        description="Node's physical (hardware) GPU usage. The dotted line means the total number of hardware GPUs from the cluster. ",
        unit="GPUs",
        targets=[
            Target(
                expr='sum(ray_node_gpus_utilization{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}} / 100) by (instance, RayNodeType, GpuIndex, GpuDeviceName)',
                legend="GPU Usage: {{instance}} ({{RayNodeType}}), gpu.{{GpuIndex}}, {{GpuDeviceName}}",
            ),
            Target(
                expr='sum(ray_node_gpus_available{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}})',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=55,
        title="Node GPU Usage %",
        description="Node's physical (hardware) GPU usage.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_node_gpus_utilization{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, GpuIndex, GpuDeviceName)',
                legend="GPU Usage: {{instance}} ({{RayNodeType}}), gpu.{{GpuIndex}}, {{GpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=18,
        title="Node GPU Memory Usage (GRAM)",
        description="The physical (hardware) GPU memory usage for each node. The dotted line means the total amount of GPU memory from the cluster.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_node_gram_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}} * 1024 * 1024) by (instance, RayNodeType, GpuIndex, GpuDeviceName)',
                legend="Used GRAM: {{instance}} ({{RayNodeType}}), gpu.{{GpuIndex}}, {{GpuDeviceName}}",
            ),
            Target(
                expr='(sum(ray_node_gram_available{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) + sum(ray_node_gram_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}})) * 1024 * 1024',
                legend="MAX",
            ),
        ],
    ),
    Panel(
        id=56,
        title="Node GPU Memory Usage (GRAM) %",
        description="The percentage of physical (hardware) GPU memory usage for each node.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_node_gram_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, GpuIndex, GpuDeviceName) * 100 / (sum(ray_node_gram_available{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, GpuIndex, GpuDeviceName) + sum(ray_node_gram_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, GpuIndex, GpuDeviceName))',
                legend="Used GRAM: {{instance}} ({{RayNodeType}}), gpu.{{GpuIndex}}, {{GpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=62,
        title="Node GPU Power",
        description="Current GPU power draw per node. Reported in milliwatts; displayed in watts. Supported on NVIDIA and AMD GPUs.",
        unit="mwatt",
        targets=[
            Target(
                expr='sum(ray_node_gpu_power_milliwatts{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, GpuIndex, GpuDeviceName)',
                legend="Power: {{instance}} ({{RayNodeType}}), gpu.{{GpuIndex}}, {{GpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=63,
        title="Node GPU Temperature",
        description="Current GPU temperature per node in Celsius. Supported on NVIDIA GPUs.",
        unit="celsius",
        targets=[
            Target(
                expr='sum(ray_node_gpu_temperature_celsius{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, GpuIndex, GpuDeviceName)',
                legend="Temperature: {{instance}} ({{RayNodeType}}), gpu.{{GpuIndex}}, {{GpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=67,
        title="Node NPU AI Core Utilization",
        description="Ascend NPU AI Core utilization for each device on a node.",
        unit="%",
        targets=[
            Target(
                expr='avg(ray_node_npus_utilization{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, NpuIndex, NpuDeviceName)',
                legend="AI Core: {{instance}} ({{RayNodeType}}), npu.{{NpuIndex}}, {{NpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=68,
        title="Node NPU Memory Usage (HBM)",
        description="Ascend NPU high-bandwidth memory (HBM) used and available for each device on a node.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_node_npu_hbm_used{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, NpuIndex, NpuDeviceName)',
                legend="Used HBM: {{instance}} ({{RayNodeType}}), npu.{{NpuIndex}}, {{NpuDeviceName}}",
            ),
            Target(
                expr='sum(ray_node_npu_hbm_available{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, NpuIndex, NpuDeviceName)',
                legend="Available HBM: {{instance}} ({{RayNodeType}}), npu.{{NpuIndex}}, {{NpuDeviceName}}",
            ),
        ],
    ),
    Panel(
        id=69,
        title="Node NPU Power",
        description="Current Ascend NPU power draw per device. Reported in milliwatts and displayed in watts.",
        unit="mwatt",
        targets=[
            Target(
                expr='sum(ray_node_npu_power_milliwatts{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, NpuIndex, NpuDeviceName)',
                legend="Power: {{instance}} ({{RayNodeType}}), npu.{{NpuIndex}}, {{NpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=70,
        title="Node NPU Temperature",
        description="Current Ascend NPU temperature per device in Celsius.",
        unit="celsius",
        targets=[
            Target(
                expr='max(ray_node_npu_temperature_celsius{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, NpuIndex, NpuDeviceName)',
                legend="Temperature: {{instance}} ({{RayNodeType}}), npu.{{NpuIndex}}, {{NpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=71,
        title="Node NPU Health",
        description="Ascend NPU health level for each device: 0 is OK, 1 is minor, 2 is major, 3 is critical, and 4 means that health information is missing.",
        unit="short",
        targets=[
            Target(
                expr='max(ray_node_npu_health{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType, NpuIndex, NpuDeviceName)',
                legend="Health: {{instance}} ({{RayNodeType}}), npu.{{NpuIndex}}, {{NpuDeviceName}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=32,
        title="Node Disk IO Speed",
        description="Disk IO per node.",
        unit="Bps",
        targets=[
            Target(
                expr='sum(ray_node_disk_io_write_speed{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Write: {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_disk_io_read_speed{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Read: {{instance}} ({{RayNodeType}})",
            ),
        ],
    ),
    Panel(
        id=20,
        title="Node Network",
        description="Network speed per node",
        unit="Bps",
        targets=[
            Target(
                expr='sum(ray_node_network_receive_speed{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Recv: {{instance}} ({{RayNodeType}})",
            ),
            Target(
                expr='sum(ray_node_network_send_speed{{instance=~"$Instance", RayNodeType=~"$RayNodeType", {global_filters}}}) by (instance, RayNodeType)',
                legend="Send: {{instance}} ({{RayNodeType}})",
            ),
        ],
    ),
    Panel(
        id=73,
        title="Node RPC Network Latency",
        description="P50 and P99 network latency of Ray's gRPC calls from each node to servers on other nodes, over a 5 minute window. "
        "Network latency is the client's round trip time minus the time the server reports spending on the request, "
        "so it covers the network and gRPC transport but not Ray's request handling.",
        unit="ms",
        targets=[
            Target(
                expr='histogram_quantile(0.5, sum(rate(ray_grpc_client_network_latency_ms_bucket{{instance=~"$Instance", {global_filters}}}[5m])) by (instance, le))',
                legend="P50: {{instance}}",
            ),
            Target(
                expr='histogram_quantile(0.99, sum(rate(ray_grpc_client_network_latency_ms_bucket{{instance=~"$Instance", {global_filters}}}[5m])) by (instance, le))',
                legend="P99: {{instance}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
]

NODE_TPU_UTILIZATION_PANELS = [
    Panel(
        id=50,
        title="Node TPU Tensorcore Utilization %",
        description="Percentage of tensorcore utilization for the TPUs on this node. Computed by dividing the number of tensorcore operations by the maximum supported number of operations during the sample period.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_tpu_tensorcore_utilization{{instance=~"$Instance",{global_filters}}}) by (instance, TpuIndex, TpuDeviceName, TpuType, TpuTopology)',
                legend="{{instance}}, tpu.{{TpuIndex}}, {{TpuType}}, {{TpuTopology}}",
            ),
        ],
    ),
    Panel(
        id=51,
        title="Node TPU High Bandwidth Memory Utilization %",
        description="Percentage of bandwidth memory utilization for the TPUs on this node. Computed by dividing the memory bandwidth used by the maximum supported memory bandwidth limit during the sample period.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_tpu_memory_bandwidth_utilization{{instance=~"$Instance",{global_filters}}}) by (instance, TpuIndex, TpuDeviceName, TpuType, TpuTopology)',
                legend="{{instance}}, tpu.{{TpuIndex}}, {{TpuType}}, {{TpuTopology}}",
            ),
        ],
    ),
    Panel(
        id=52,
        title="Node TPU Duty Cycle %",
        description="Percentage of time over the sample period during which the TPU is actively processing.",
        unit="%",
        targets=[
            Target(
                expr='sum(ray_tpu_duty_cycle{{instance=~"$Instance",{global_filters}}}) by (instance, TpuIndex, TpuDeviceName, TpuType, TpuTopology) or vector(0)',
                legend="{{instance}}, tpu.{{TpuIndex}}, {{TpuType}}, {{TpuTopology}}",
            ),
        ],
    ),
    Panel(
        id=53,
        title="Node TPU Memory Used",
        description="Total memory used/allocated for the TPUs on this node.",
        unit="bytes",
        targets=[
            Target(
                expr='sum(ray_tpu_memory_used{{instance=~"$Instance",{global_filters}}}) by (instance, TpuIndex, TpuDeviceName, TpuType, TpuTopology) or vector(0)',
                legend="Memory Used: {{instance}}, tpu.{{TpuIndex}}, {{TpuType}}, {{TpuTopology}}",
            ),
            Target(
                expr='sum(ray_tpu_memory_total{{instance=~"$Instance",{global_filters}}}) by (instance, TpuIndex, TpuDeviceName, TpuType, TpuTopology) or vector(0)',
                legend="Memory Total: {{instance}}, tpu.{{TpuIndex}}, {{TpuType}}, {{TpuTopology}}",
            ),
        ],
    ),
]

_TASK_RESOURCE_USAGE_NOTE = (
    "Covers the successful tasks and actor methods that the cluster's nodes submitted "
    "so far, except actor methods that ran at the same time as another. Only available if RAY_enable_task_resource_usage=1 is set on every "
    "node, and for drivers that you start yourself. "
    "https://docs.ray.io/en/master/ray-observability/user-guides/task-resource-usage.html"
)


def _task_usage_mean(metric: str) -> str:
    return (
        f"sum(ray_{metric}_sum{{{{{{global_filters}}}}}}) by (Name) / "
        f"sum(ray_{metric}_count{{{{{{global_filters}}}}}}) by (Name)"
    )


def _task_usage_p95(metric: str, highest_bound: Optional[float]) -> str:
    # The buckets aren't wrapped in rate() because that would miss tasks that finished
    # before the first scrape, which can be all the tasks of a short job. A percentile
    # in the bucket above the highest bound comes out as that bound, which would
    # understate it, so those are left out. A metric with no values above its highest
    # bound has no such bucket.
    quantile = (
        "histogram_quantile(0.95, "
        f"sum(ray_{metric}_bucket{{{{{{global_filters}}}}}}) by (Name, le))"
    )
    return quantile if highest_bound is None else f"{quantile} < {highest_bound:.0f}"


# The highest bucket bounds, see src/ray/core_worker/metrics.h.
_HIGHEST_CPU_BOUND = 70
_HIGHEST_MEMORY_BOUND = 512 * 1024**3

_TASK_GPU_NOTE = (
    "Only for tasks that requested whole NVIDIA GPUs and ran for at least a second. The "
    "values are for the whole GPUs, read about once a second, so they include any other "
    "process on them. "
)


TASK_RESOURCE_USAGE_PANELS = [
    Panel(
        id=74,
        title="Task CPU Cores Used",
        description="The CPU cores that each task used, by task name. A task might need anything between its average and its busiest second. This is what the task got, so a value close to num_cpus can mean that num_cpus limited it. Percentiles are estimated from histogram buckets, and a 95th percentile above 70 cores isn't shown. "
        + _TASK_RESOURCE_USAGE_NOTE,
        unit="cores",
        targets=[
            Target(
                expr=_task_usage_mean("task_cpu_cores_avg"),
                legend="Mean: {{Name}}",
            ),
            Target(
                expr=_task_usage_p95("task_cpu_cores_avg", _HIGHEST_CPU_BOUND),
                legend="p95 (estimate): {{Name}}",
            ),
            Target(
                expr=_task_usage_p95("task_cpu_cores_peak", _HIGHEST_CPU_BOUND),
                legend="p95 of the busiest second (estimate): {{Name}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=75,
        title="Task Memory Used",
        description="The memory of the worker process while it ran each task, excluding the object store, by task name. The peak includes memory that earlier tasks left behind in the same worker. The growth doesn't, so a task needs an amount between the two. Tasks killed for using too much memory aren't included, see Ray OOM Kills (Tasks). Percentiles are estimated from histogram buckets, and a 95th percentile above 512 GiB isn't shown. "
        + _TASK_RESOURCE_USAGE_NOTE,
        unit="bytes",
        targets=[
            Target(
                expr=_task_usage_mean("task_memory_peak_bytes"),
                legend="Mean peak: {{Name}}",
            ),
            Target(
                expr=_task_usage_p95("task_memory_peak_bytes", _HIGHEST_MEMORY_BOUND),
                legend="p95 peak (estimate): {{Name}}",
            ),
            Target(
                expr=_task_usage_p95("task_memory_growth_bytes", _HIGHEST_MEMORY_BOUND),
                legend="p95 growth (estimate): {{Name}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=78,
        title="Task GPU Utilization",
        description="The average utilization of each task's GPUs while it ran, by task name: the share of time that a kernel ran. A task that keeps its GPU busy only part of the time could share it with others, with num_gpus below 1. Percentiles are estimated from histogram buckets. "
        + _TASK_GPU_NOTE
        + _TASK_RESOURCE_USAGE_NOTE,
        unit="%",
        targets=[
            Target(
                expr=_task_usage_mean("task_gpu_utilization_percent"),
                legend="Mean: {{Name}}",
            ),
            Target(
                expr=_task_usage_p95("task_gpu_utilization_percent", None),
                legend="p95 (estimate): {{Name}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=79,
        title="Task GPU Memory Used",
        description="The peak GPU memory in use while each task ran, by task name, summed over the task's GPUs. When Ray reuses workers for these tasks, as it does unless num_gpus is set in @ray.remote, it includes memory that earlier tasks in the same worker kept, such as PyTorch's cache. Percentiles are estimated from histogram buckets, and a 95th percentile above 512 GiB isn't shown. "
        + _TASK_GPU_NOTE
        + _TASK_RESOURCE_USAGE_NOTE,
        unit="bytes",
        targets=[
            Target(
                expr=_task_usage_mean("task_gpu_memory_peak_bytes"),
                legend="Mean peak: {{Name}}",
            ),
            Target(
                expr=_task_usage_p95(
                    "task_gpu_memory_peak_bytes", _HIGHEST_MEMORY_BOUND
                ),
                legend="p95 peak (estimate): {{Name}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=76,
        title="Ray OOM Kills (Tasks)",
        description="The number of tasks that the Ray Out of Memory killer killed, by the task name that the worker was started for. Their memory isn't part of Task Memory Used. When Ray reuses a worker for tasks with other names, a kill can show up under one of those, so treat this as a hint.",
        unit="tasks",
        targets=[
            Target(
                expr='sum(ray_memory_manager_worker_eviction_total{{Type="MemoryManager.TaskEviction.Total",{global_filters}}}) by (Name)',
                legend="{{Name}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
    Panel(
        id=77,
        title="Tasks Measured",
        description="The number of tasks that the panels above are based on, by task name. Some tasks have an average but no busiest second or memory, for example tasks that run child processes. Names beyond the limit on time series are counted under (other). "
        + _TASK_RESOURCE_USAGE_NOTE,
        unit="tasks",
        targets=[
            Target(
                expr="sum(ray_task_cpu_cores_avg_count{{{global_filters}}}) by (Name)",
                legend="With average cores: {{Name}}",
            ),
            Target(
                expr="sum(ray_task_cpu_cores_peak_count{{{global_filters}}}) by (Name)",
                legend="With busiest second: {{Name}}",
            ),
            Target(
                expr="sum(ray_task_memory_peak_bytes_count{{{global_filters}}}) by (Name)",
                legend="With memory: {{Name}}",
            ),
            Target(
                expr="sum(ray_task_gpu_utilization_percent_count{{{global_filters}}}) by (Name)",
                legend="With GPUs: {{Name}}",
            ),
        ],
        fill=0,
        stack=False,
    ),
]

DEFAULT_GRAFANA_ROWS = [
    Row(
        title="Overview and Health",
        id=1001,
        panels=OVERVIEW_AND_HEALTH_PANELS,
        collapsed=False,
    ),
    Row(
        title="Hardware Utilization by Node",
        id=1005,
        panels=NODE_HARDWARE_UTILIZATION_PANELS,
        collapsed=False,
    ),
    Row(
        title="Hardware Utilization by Ray Component",
        id=1004,
        panels=NODE_HARDWARE_UTILIZATION_BY_RAY_COMPONENT_PANELS,
        collapsed=False,
    ),
    Row(
        title="Ray Resources by Node",
        id=1003,
        panels=RAY_RESOURCES_PANELS,
        collapsed=False,
    ),
    Row(
        title="Ray Tasks, Actors and Placement Groups",
        id=1002,
        panels=RAY_TASKS_ACTORS_PLACEMENT_GROUPS_PANELS,
        collapsed=False,
    ),
    Row(
        title="TPU Utilization by Node",
        id=1006,
        panels=NODE_TPU_UTILIZATION_PANELS,
        collapsed=True,
    ),
    Row(
        title="Task Resource Usage",
        id=1007,
        panels=TASK_RESOURCE_USAGE_PANELS,
        collapsed=True,
    ),
]

ids = []
for row in DEFAULT_GRAFANA_ROWS:
    ids.append(row.id)
    ids.extend(panel.id for panel in row.panels)

ids.sort()

assert len(ids) == len(
    set(ids)
), f"Duplicated id found. Use unique id for each panel. {ids}"

default_dashboard_config = DashboardConfig(
    name="DEFAULT",
    default_uid="rayDefaultDashboard",
    rows=DEFAULT_GRAFANA_ROWS,
    standard_global_filters=[
        'SessionName=~"$SessionName"',
        'ray_io_cluster=~"$Cluster"',
    ],
    base_json_file_name="default_grafana_dashboard_base.json",
)
