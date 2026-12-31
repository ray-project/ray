---
myst:
  html_meta:
    description: "Decouple replica selection from request dispatch in Ray Serve using choose_replica() and dispatch() for advanced orchestration patterns such as parallel prefill-decode proxies."
---

(serve-decoupled-routing)=
# Decoupled Routing Primitives

:::{warning}
This API is in alpha and may change before becoming stable.
:::

Ray Serve's `DeploymentHandle.remote()` couples two operations: replica selection and request dispatch. For most workloads this is exactly what you want, but advanced orchestration patterns such as **parallel prefill-decode (PD) proxies** for LLM disaggregated serving need to select replicas from multiple deployments *before* sending any request, so that cross-deployment addressing information can be injected into the requests.

The decoupled routing primitives split these two operations:

- `choose_replica()` runs the full routing logic (load balancing, locality awareness, queue length probing, etc.) and reserves a request slot on the selected replica, returning an async context manager that yields a `ReplicaSelection`.
- `dispatch()` sends the actual request to the previously selected replica.

## ReplicaSelection

`choose_replica()` yields a `ReplicaSelection` holding metadata about the selected replica:

- `replica_id`: unique identifier for the selected replica.
- `node_ip`: IP address of the node running the replica.
- `port`: port number for direct communication (if configured).
- `node_id`: Ray node ID where the replica runs.
- `availability_zone`: cloud availability zone of the replica's node.
- `replica_metadata`: static per-replica metadata published by the deployment's `record_replica_metadata` hook.
- `address`: convenience property returning `host:port` (or just the host when no port is set).

## Slot reservation and cleanup

A request slot is reserved on the selected replica when the `choose_replica()` context is entered. The context manager guarantees proper cleanup:

- If `dispatch()` is called, the slot is consumed normally.
- If the context exits without `dispatch()` (for example on an exception or early return), the reserved slot is released.

This eliminates the need for TTL-based cleanup and prevents resource leaks. Note that:

- You must use `choose_replica()` as an async context manager (`async with`).
- Call `dispatch()` exactly once per selection, within the context.
- The returned response must be awaited before the `choose_replica()` context exits. Exiting with an unawaited response fires `on_request_completed` twice (once during cleanup and once when the deferred task completes), leaving the queue-length cache under-counted.
- The method name is determined at `choose_replica()` time; any method name on the handle passed to `dispatch()` is ignored.

## Single selection

The simplest pattern selects one replica and dispatches to it:

```{literalinclude} ../doc_code/decoupled_routing_single.py
:start-after: __begin_single_selection_example__
:end-before: __end_single_selection_example__
:language: python
```

To run the example:

```{literalinclude} ../doc_code/decoupled_routing_single.py
:start-after: __begin_run_single_selection_example__
:end-before: __end_run_single_selection_example__
:language: python
```

## Parallel selection with AsyncExitStack

For the parallel prefill-decode pattern, replicas must be selected from multiple deployments before any request is sent. Use `contextlib.AsyncExitStack` to manage several `choose_replica()` context managers concurrently:

```{literalinclude} ../doc_code/decoupled_routing_parallel.py
:start-after: __begin_parallel_pd_proxy_example__
:end-before: __end_parallel_pd_proxy_example__
:language: python
```

To run the example:

```{literalinclude} ../doc_code/decoupled_routing_parallel.py
:start-after: __begin_run_parallel_pd_proxy_example__
:end-before: __end_run_parallel_pd_proxy_example__
:language: python
```

Both slots are reserved in parallel via `asyncio.gather`, and both are released automatically if dispatch is skipped (for example when an exception is raised before dispatch). After selection you can inject cross-deployment addressing information into the requests before dispatching.

## Streaming

`choose_replica()` and `dispatch()` work with streaming handles too. Use `handle.options(stream=True)` when constructing the handle, then iterate over the `DeploymentResponseGenerator` returned by `dispatch()` inside the context:

```python
async with self.backend_stream.choose_replica(request) as selection:
    gen = self.backend_stream.dispatch(selection, request)
    chunks = [item async for item in gen]
```

## See also

- [Use Custom Algorithm for Request Routing](custom-request-router)
- [Model composition](serve-model-composition)
