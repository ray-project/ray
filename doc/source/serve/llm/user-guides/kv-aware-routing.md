---
myst:
  html_meta:
    description: "Route LLM requests on measured KV cache overlap and token load with KVAwareRouter: installation, configuration, router comparison, and architecture."
---

(kv-aware-routing-guide)=
# KV-aware routing

Route each request to the replica that gives the best balance of KV cache reuse and current token load.

:::{warning}
`KVAwareRouter` is in alpha and may change before becoming stable.
:::

Each replica reports KV block creation and eviction through vLLM-native KV events. The router uses these events to maintain a global view of KV cache state across replicas, allowing it to identify which replicas already hold KV blocks that overlap with a request’s prefix.

`KVAwareRouter` uses this overlap to estimate the request’s remaining prefill work for each replica. It then combines this remaining prefill work with the replica’s active prefill and decode work. We call this combined estimate the replica’s token load. The request is routed to the replica with the lowest estimated token load.

## When to use KV-aware routing

The best policy depends on your workload. You can configure different routers through the same `request_router_config`.

| Router | Routes on | Use it when | Cost |
| --- | --- | --- | --- |
| `RoundRobinRouter` | Request order | Prompts share little beyond the system prompt, and you want the simplest even spread. | No KV cache awareness. |
| `ConsistentHashRouter` | Hash of the `x-session-id` header | Clients can provide a session ID and each session’s history forms the reusable prefix. | A session with more turns or longer input or output sequences can saturate its replica. |
| `PrefixCacheAffinityRouter` | Prompt text matched against a router-maintained prefix tree | Requests frequently share a long textual prefixes. | Approximates engine KV cache state from prompt text and falls back to power of two choices when queue lengths become imbalanced. |
| `KVAwareRouter` | Token load: the request's remaining prefill work after accounting for KV cache overlap, plus the replica's active prefill and decode work, with session pinning through `x-session-id` | Replicas carry uneven token load, GPU memory is under pressure, or requests share prefixes beyond the system prompt. | Requires direct streaming, and its extra overhead may not pay off on simple, uniform workloads. |

## Installation

The router scores replicas with the selection service from [NVIDIA Dynamo](https://github.com/ai-dynamo/dynamo), which Ray Serve LLM runs in-process inside the ingress replica. The selection service is responsible for request scoring, while Ray Serve manages replica discovery, request orchestration, request lifecycle, and KV event transport and synchronization. Install it in your cluster environment, for example in the image:

```bash
pip install "ai-dynamo>=1.8.0"
```

## Configuration

`KVAwareRouter` runs inside the `LLMRouter` ingress request router, so it needs the {ref}`direct streaming <direct-streaming-guide>` path. It scores on prompt tokens, so the ingress also needs the request body. Export all three environment variables before you start Serve:

```bash
export RAY_SERVE_ENABLE_HA_PROXY=1
export RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING=1
export RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY=1
```

:::{note}
With body forwarding enabled, `RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE` sets HAProxy's request-buffer cap (16 MiB by default, enough for a 1M-token prompt). HAProxy sends only a prefix of larger bodies to the router. Raise it when `serve_haproxy_ingress_router_truncations_total` shows that this truncation is affecting body-aware routing; a larger buffer increases HAProxy memory use and can delay routing and TTFT.
:::

Then select the router through `request_router_config`:

::::{tab-set}
:::{tab-item} Python
```python
from ray import serve
from ray.serve.config import RequestRouterConfig
from ray.serve.llm import LLMConfig, build_openai_app
from ray.serve.llm.request_router import KVAwareRouter

llm_config = LLMConfig(
    model_loading_config={
        "model_id": "qwen3-0.6b",
        "model_source": "Qwen/Qwen3-0.6B",
    },
    deployment_config={
        "autoscaling_config": {"min_replicas": 2, "max_replicas": 2},
        "request_router_config": RequestRouterConfig(
            request_router_class=KVAwareRouter,
        ),
    },
)

app = build_openai_app({"llm_configs": [llm_config]})
serve.run(app)
```
:::

:::{tab-item} YAML
```yaml
applications:
  - name: llm-kv-router
    route_prefix: /
    import_path: ray.serve.llm:build_openai_app
    args:
      llm_configs:
        - model_loading_config:
            model_id: qwen3-0.6b
            model_source: Qwen/Qwen3-0.6B
          deployment_config:
            autoscaling_config:
              min_replicas: 2
              max_replicas: 2
            request_router_config:
              request_router_class: ray.serve.llm.request_router.KVAwareRouter
```

Run `serve run config.yaml`.
:::
::::

### Use session pinning

Send the same `x-session-id` header on each turn of a conversation to improve KV cache reuse:

```bash
curl http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "x-session-id: chat-123" \
  -d '{"model": "qwen3-0.6b", "messages": [{"role": "user", "content": "Hello!"}]}'
```

Session affinity works at two levels. At the ingress, HAProxy uses consistent hashing to send requests with the same session ID to the same ingress request router (`LLMRouter`). That router tokenizes requests and can reuse tokenized conversation prefixes across turns. The router might run on another node, which adds a network round trip. For long multi-turn conversations, prefix token reuse saves more than this hop costs. For short prompts, the hop can cost more than it saves.

Then, the router (`LLMRouter`) selects a model replica (`LLMServer`) for the first request by estimated token load and KV cache overlap. Later turns stay on that model replica even when another has lower load or more cached tokens. After the session's idle timeout, or if the model replica becomes unavailable or ineligible, the router selects again.

Session pinning to the model replica is enabled by default with a 30-minute idle timeout. Set `session_affinity_ttl_s` in seconds to change it:

```python
request_router_config = RequestRouterConfig(
    request_router_class=KVAwareRouter,
    request_router_kwargs={"session_affinity_ttl_s": 600},
)
```

Set it to `0` to disable model replica pinning. Requests without `x-session-id` use token-load scoring and KV cache overlap.

### Tuning

Set these in the cluster environment:

| Environment variable | Default | Effect |
| --- | --- | --- |
| `RAY_SERVE_INGRESS_ROUTER_REPLICAS_PER_NODE` | 1 | Ingress replicas per proxy node. Raise it when ingress tokenization and request scoring bound throughput. |
| `RAY_SERVE_HAPROXY_RETRIES` | HAProxy default (3) | Retries for failed backend connections, including ingress replicas. |
| `RAY_SERVE_LLM_KV_TOKEN_STAGING_TTL_S` | 60 | How long a replica holds a staged prompt-token payload before eviction. |
| `RAY_SERVE_LLM_KV_TOKEN_STAGING_MAX_ENTRIES` | 8192 | Staged payloads retained per engine replica. |
| `RAY_SERVE_LLM_KV_TOKEN_STAGING_MAX_BYTES` | 1 GiB | Memory allocated for staged payloads per engine replica. |

Set these as `experimental_configs` keys on the `LLMConfig`:

| `experimental_configs` key | Default | Effect |
| --- | --- | --- |
| `KV_INDEXER_THREADS` | 4 | Rust threads the router uses to ingest KV-cache events. |
| `KV_EVENTS_PORT_BASE` | 5557 | Base port for the engine's KV-cache event socket. Each replica takes the base plus its node-local rank. |
| `KV_TOKEN_PORT_BASE` | 7557 | Base port for the channel that carries prompt tokens to replicas. |

The router's scoring weights are also configurable. See [Tune the scoring weights](#tune-the-scoring-weights).

## How it works

Replica selection determines which `LLMServer` engine replica processes each request. This selection logic runs inside the `LLMRouter` ingress replica, with Dynamo’s selection service handling the scoring. The selection service maintains a global KV cache index and a view of the load on each replica, then uses this information to select the best candidate for each request. Ray Serve manages everything around this process:

- **Replica discovery.** Ray Serve tracks which `LLMServer` replicas are running and which are eligible to receive traffic. The router only scores the available replicas.
- **Request orchestration.** The ingress receives and tokenizes each request, selects a replica, and dispatches the request to it.
- **Request lifecycle.** Engine replicas publish prefill completion and request completion to every ingress replica, which uses these updates to maintain its view of replica token load.
- **Event transport and synchronization.** KV cache events are broadcast to all ingress replicas, while the ingress replicas synchronize token load updates and session bindings with one another. This gives each ingress replica a consistent view of KV cache state and token load, enabling them to make consistent routing decisions.

```{figure} ../images/kv_aware_routing_flow.png
---
width: 800px
name: kv-aware-routing-flow
---
How a request flows through a KV-aware deployment.
```

1. The client sends a request to HAProxy.
1. HAProxy forwards the prompt to an `LLMRouter` ingress replica. The router tokenizes it and asks the selection service to score the running `LLMServer` replicas on KV cache overlap and token load.
1. The router returns the replica it selected.
1. HAProxy sends the request to that replica.
1. The replica streams the response back to the client with direct streaming.

### How a replica is chosen

Token load estimates how much work remains on each engine replica. It captures the two main phases of LLM inference: compute-bound prefill and memory-bound decode. For each candidate replica, the selection service estimates token load in KV blocks, and the router sends the request to the replica with the lowest estimated load.

- **Prefill load**, the compute-bound term. KV cache overlap tells the router how much of the incoming request’s prefill can be skipped. The remaining uncached tokens are combined with the replica’s active prefill work to estimate its total prefill load. GPU-resident KV blocks receive full cache credit, while CPU-offloaded blocks receive less because they must first be loaded back to the GPU.
- **Decode load**, the memory-bound term. During decoding, each step accesses the KV cache of the replica's active requests. This term counts the KV blocks of those requests' prompts.

### Tune the scoring weights

The selection service exposes several scoring weights that you can tune to match the characteristics of your workload. These weights are configured through DYN_* environment variables in the `LLMConfig` `runtime_env`. Ray Serve LLM passes them to the ingress replicas where scoring runs:

```python
llm_config = LLMConfig(
    # ...
    runtime_env={"env_vars": {"DYN_ROUTER_PREFILL_LOAD_SCALE": "2.0"}},
)
```

| Variable | Default | Effect |
| --- | --- | --- |
| `DYN_ROUTER_PREFILL_LOAD_SCALE` | 1.0 | Weight of the whole prefill term against decode load. Raise it for prefill-heavy traffic, and lower it for decode-heavy traffic. |
| `DYN_ROUTER_KV_OVERLAP_SCORE_CREDIT` | 1.0 | Controls how much GPU-resident KV cache overlap reduces the prefill cost. Increase it when KV cache reuse is more important, or set it to 0.0 to ignore KV cache overlap and route based on load alone. |
| `DYN_ROUTER_KV_OVERLAP_SCORE_CREDIT_DECAY` | 0.0, off | Reduces the benefit of KV cache overlap as a replica’s prefill backlog grows relative to the least-loaded candidate. Increase it when cache affinity repeatedly favors a busy replica while others remain underutilized. |
| `DYN_ROUTER_DECODE_ACTIVE_REQUEST_WEIGHT` | 0.0, off | Adds a cost for each request a replica is already serving. Increase it when many small requests tend to concentrate on the same replica. |

To set the overlap credit or the active request weight for one deployment, set `kv_overlap_score_credit` or `active_request_weight` in its `request_router_kwargs`. They take precedence over the environment variables.

For the full set of selection-service settings, see NVIDIA's [standalone selection service](https://docs.nvidia.com/dynamo/knowledge-base/modular-components/router/standalone-selection) documentation.

### Tokenization at the ingress

The router scores requests using token IDs, so each request is tokenized at the ingress using the same renderer and chat template as the engine. This has two implications:

- **Tokenization adds CPU overhead at the ingress.** This is the primary reason to scale the number of ingress replicas.

- **Tokenization is not repeated at the engine.** The ingress sends the tokenized prompt to the selected engine replica, avoiding duplicate tokenization. The tokens are sent over a separate channel and may arrive before the corresponding HTTP request, so the engine replica temporarily **stages** them until the request arrives. Delivery is best effort: if the token payload is missing or has expired, the engine simply tokenizes the prompt again. The `RAY_SERVE_LLM_KV_TOKEN_STAGING_*` variables control how long and how much token data each engine replica can stage.

When vLLM uses fastokens, its native segment cache reuses tokenized conversation segments across turns and branches. Ray Serve LLM defaults `FASTOKENS_SEGMENT_CACHE` to `1024` MiB for `KVAwareRouter` Override the budget in the `LLMConfig.runtime_env`:

```yaml
runtime_env:
  env_vars:
    VLLM_USE_FASTOKENS: "1"
    FASTOKENS_SEGMENT_CACHE: "1024"
```

You can use `KVAwareRouter` with Anthropic Messages (`/v1/messages`) clients such as Claude Code. Use the same routing configuration as for OpenAI requests.


### Scaling the ingress tier

Serve runs one ingress replica per proxy node by default. Raise `RAY_SERVE_INGRESS_ROUTER_REPLICAS_PER_NODE` when tokenizing and scoring at the ingress bound throughput. Two per node is usually enough, though the right number depends on your traffic.

Ray Serve LLM keeps the KV cache and token load views synchronized across ingress replicas. These views are **eventually consistent**: token load and engine updates are propagated in the background, so an ingress replica may briefly make routing decisions based on a slightly stale KV cache or token load view.

### Log routing decisions

To compare what the router expected with what the engine did, set `RAY_SERVE_LLM_LOG_KV_ROUTING=1` in the cluster environment. The model replica then logs one `KV routing:` line when each request ends, with a JSON object such as this one:

```json
{
  "request_id": "0f9d6c1e-5b0a-4f7e-9a52-3c7f7a3b1e11",
  "session_hash": "9f2c1a7be04d5c38",
  "router": "k3v8x1pd",
  "replica": "t6m2q9wz",
  "predicted": {
    "prompt_tokens": 4096,
    "cached_tokens": 3968,
    "effective_prefill_tokens": 128,
    "queued_prefill_tokens": 512,
    "decode_blocks": 640,
    "active_requests": 7,
    "idle_replicas": 3
  },
  "actual": {
    "active_requests": 9,
    "cached_tokens": 3968,
    "gpu_cached_tokens": 1024,
    "external_cached_tokens": 2944,
    "output_tokens": 256,
    "queue_ms": 412.5,
    "prefill_ms": 38.1,
    "ttft_ms": 455.0
  }
}
```

The `predicted` fields describe the router's view when it picked the replica:

| Field | Description |
| --- | --- |
| `prompt_tokens` | Length of the prompt. |
| `cached_tokens` | Prompt tokens the router expects the replica to hold in its KV cache. |
| `effective_prefill_tokens` | Prompt tokens left to prefill after the KV cache overlap credit. |
| `queued_prefill_tokens`, `decode_blocks`, `active_requests` | Load booked on the replica before this request. |
| `idle_replicas` | Candidate replicas with no active requests. |

The `actual` fields describe what the engine observed:

| Field | Description |
| --- | --- |
| `active_requests` | Requests already running or waiting in the engine when this one arrived. |
| `cached_tokens` | Prompt tokens the engine reused, from any cache. |
| `gpu_cached_tokens`, `external_cached_tokens` | How many of those came from the replica's own prefix cache, and how many a KV connector loaded, for example from CPU memory or a shared KV store. Present only if your vLLM version reports them. |
| `output_tokens` | Tokens the engine generated. |
| `queue_ms`, `prefill_ms` | Time the request waited in the engine's queue, and time from its first scheduling to its first token. |
| `ttft_ms` | Time from the request's arrival at the engine to its first token. |

Use the line to find the cause of a slow request:

- **Stale cache view**: `cached_tokens` is much lower in `actual` than in `predicted`. With a shared KV store that the router doesn't track, compare `gpu_cached_tokens` with the prediction instead. The store fills in what the replica lost, so the total still looks right.
- **Stale load view**: `active_requests` is much higher in `actual` than in `predicted`.
- **Request sent to a busy replica**: `queue_ms` is high while `idle_replicas` is above 0. A pinned session can cause this.

A request that ends before its first token has only `active_requests` in `actual`. Requests that the router doesn't score, such as a batch of prompts, have no line. The prefill/decode router application doesn't log these lines.

## Prefill/decode disaggregation

`KVAwareRouter` also routes {ref}`prefill/decode disaggregated <prefill-decode-guide>` deployments. Set it as the request router of both the prefill and the decode config, and deploy two applications from the same arguments: the prefill and decode deployments, and a router application in front of them.

```yaml
applications:
  # The router application routes to the application named by its
  # backend_app_name argument, pd-backend by default.
  - name: pd-backend
    route_prefix: /pd-backend
    import_path: ray.serve.llm:build_pd_openai_app
    args: &pd_args
      prefill_config: &llm_config
        model_loading_config:
          model_id: qwen3-0.6b
          model_source: Qwen/Qwen3-0.6B
        deployment_config:
          num_replicas: 2
          request_router_config:
            request_router_class: ray.serve.llm.request_router.KVAwareRouter
        engine_kwargs:
          kv_transfer_config:
            kv_connector: NixlConnector
            kv_role: kv_both
      decode_config: *llm_config
  - name: pd-router
    route_prefix: /
    import_path: ray.llm._internal.serve.serving_patterns.prefill_decode.builder:build_pd_router_app
    args:
      <<: *pd_args
      ingress_deployment_config:
        num_replicas: 2
```

For each chat, completions or messages request, a router replica:

1. Tokenizes the prompt once, for both stages.
1. Selects a prefill replica by its queued prefill tokens plus the request's uncached tokens, then runs prefill on it. Decode load doesn't affect this choice.
1. Selects a decode replica by decode load. By default, KV cache overlap doesn't affect this choice, because the decode replica receives the prompt's KV cache from the prefill replica.
1. Returns the decode replica to HAProxy, which forwards the request to it. The decode replica streams the response directly to the client.

### Behavior and limits

1. **Sessions**: Requests with the same `x-session-id` stay on one prefill replica, which holds the session's KV cache, regardless of KV cache overlap or prefill load. They also stay on one decode replica, regardless of decode load. To turn this off for a stage, set `session_affinity_ttl_s: 0` in its config's `request_router_kwargs`. As with other `KVAwareRouter` deployments, HAProxy uses consistent hashing to send a session's requests to the same router replica, which can reuse the tokenized conversation prefix across turns.
1. **Decode selection**: A decode replica pulls only the prompt blocks it doesn't already hold. To prefer decode replicas that hold more of the prompt, and so transfer less KV cache, set `kv_overlap_score_credit` in the decode config's `request_router_kwargs`. Each block a replica holds then offsets that many blocks of its decode load. To keep requests from piling onto one replica, set `active_request_weight`, the cost in KV blocks of each request a replica serves. Both default to 0:

   ```yaml
   decode_config:
     deployment_config:
       request_router_config:
         request_router_class: ray.serve.llm.request_router.KVAwareRouter
         request_router_kwargs:
           kv_overlap_score_credit: 1.0
           active_request_weight: 2.0
   ```

   The router application reads these, so changing them only in its arguments restarts only the router replicas.
1. **Requests the router doesn't split**: The router splits chat, completions and Anthropic messages (`/v1/messages`) requests that carry a single prompt. A decode replica serves any other request by itself, such as a batch of prompts or a `/v1/responses` request. The router picks that replica at random and doesn't count the request's load on it.
1. **Connectors**: The router supports connectors that hand off the KV cache after prefill completes, such as `NixlConnector`. It doesn't support `MoRIIOConnector` yet.
1. **Long prefills**: Prefill runs before the router returns its decision, so HAProxy waits for it, up to 10 minutes by default. Router replicas that shut down also wait that long for their in-flight requests. To change both, set `route_timeout_s` in the router application's arguments:

   ```yaml
   args:
     <<: *pd_args
     route_timeout_s: 900
   ```

   HAProxy reloads when replicas start or stop, and its old process ends requests still running 120 seconds after a reload. If prefill plus the response can take longer, raise that limit, and close the old process's idle connections sooner so it can exit:

   ```bash
   export RAY_SERVE_HAPROXY_HARD_STOP_AFTER_S=900
   export RAY_SERVE_HAPROXY_CLOSE_SPREAD_TIME_S=10
   ```

1. **Failed routing**: A request that the router can't route, for example because its prefill replica died, fails with a 503 instead of falling back to an unrouted replica. Retry these requests.
1. **Runtime environment**: The router's runtime environment merges the `env_vars` of both configs. Where both set a variable, such as `FASTOKENS_SEGMENT_CACHE`, the prefill config's value wins.

## Router availability

If the ingress router fails to route a request, Ray Serve LLM can send it to an available model replica. These requests may not follow KV-aware routing, reducing cache reuse until the router recovers. Fallback is automatic. Set `RAY_SERVE_INGRESS_REQUEST_ROUTER_METRICS_ENABLED=1` to monitor router failures and fallback requests.

## Limitations

- **Direct streaming only.** `KVAwareRouter` inherits direct streaming's constraints, including one model per application and no LoRA- or multiplex-aware routing. See {ref}`direct-streaming-limitations`.
- **No data-parallel deployments.** The router doesn't yet score individual data-parallel ranks. Support is planned.

## See also

- {doc}`Direct streaming <direct-streaming>` - The ingress path KV-aware routing runs on
- {doc}`KV cache offloading <kv-cache-offloading>` - Extend the cache to host memory and let the router route to it
- {doc}`Prefix-aware routing <prefix-aware-routing>` - Text-based cache affinity without the extra dependency
- {ref}`routing-policies-guide` - Request routing concepts and available policies
- [Dynamo standalone selection service](https://docs.nvidia.com/dynamo/knowledge-base/modular-components/router/standalone-selection) - The selection service that scores replicas, and its full settings
