---
myst:
  html_meta:
    description: "Route LLM requests by prompt prefix to exploit KV cache locality, with load balance checks and imbalanced-load fallback."
---

(prefix-aware-routing-guide)=
# Prefix-aware routing

Optimize LLM inference with cache locality using prefix-aware request routing.

:::{warning}
This API is in alpha and may change before becoming stable.
:::

LLM inference can benefit significantly from cache locality optimization. When one replica processes multiple prompts that share a prefix, the engine can reuse previously computed KV-cache entries, reducing computation overhead and improving response times. This technique is known as [Automatic Prefix Caching (APC)](https://docs.vllm.ai/en/stable/features/automatic_prefix_caching/) in vLLM.

The `PrefixCacheAffinityRouter` favors replicas that have processed a matching prompt prefix. The request's cache salt and multiplexed model ID determine which prefixes can match.

## When to use prefix-aware routing

Use prefix-aware routing when:

- Your workload has many requests with shared prefixes (for example, same system prompts or few-shot examples)
- You're using vLLM with Automatic Prefix Caching enabled
- Cache hit rate is more important than perfect load balance in balanced scenarios

## How it works

The `PrefixCacheAffinityRouter` implements a multi-tier routing strategy that balances cache locality with load distribution:

### 1. Load balance check

First, it evaluates whether the current load is balanced across replicas by comparing queue lengths. If the difference between the highest and lowest queue lengths is below the `imbalanced_threshold`, it proceeds with prefix cache-aware routing.

### 2. Prefix matching strategy

When load is balanced, the router uses a prefix tree to find replicas that have previously processed similar input text:

- **High match rate (≥10%)**: Routes to replicas with the highest prefix match rate for better cache hit rates
- **Low match rate (<10%)**: Falls back to replicas with the lowest prefix cache utilization to increase utilization
- **No prefix data**: Uses the default Power of Two Choices selection

### 3. Imbalanced load fallback

When load is imbalanced (queue length difference exceeds threshold), the router prioritizes load balancing over cache locality and falls back to the standard Power of Two Choices algorithm.

### Cache salts

If you set `cache_salt` on a request, the router considers only prefixes from requests with the same salt. Unsalted requests can reuse prefixes only from other unsalted requests.

For example, two requests with identical prompts have no prefix affinity if they use different salts or if only one sets a salt. Load balancing can still send both requests to the same replica.

### Multiplexed models (LoRA adapters)

For requests with a multiplexed model ID, such as requests for a LoRA adapter, the router matches prefixes only against text cached for the same model, because vLLM doesn't share KV cache across adapters. If the replicas chosen for a request are much busier than the least busy replica that has the model or has the fewest models loaded, the router sends the request to that replica instead, which loads the model there. `multiplex_spill_threshold` sets how much busier.

### Prefix tree management

The router maintains a distributed prefix tree actor that:
- Tracks input text prefixes processed by each replica
- Supports automatic eviction of old entries to manage memory usage
- Persists across router instances using Ray's detached actor pattern

## Deploy with prefix-aware routing

The following example shows how to deploy an LLM with prefix-aware routing:

```{literalinclude} ../../../llm/doc_code/serve/prefix_aware_router/prefix_aware_example.py
:start-after: __prefix_aware_example_start__
:end-before: __prefix_aware_example_end__
:language: python
```

## Configuration parameters

The `PrefixCacheAffinityRouter` provides several configuration parameters to tune its behavior:

### Core routing parameters

- **`imbalanced_threshold`** (default: infinity): Queue length difference threshold for considering load balanced. Lower values prioritize load balancing over cache locality.

- **`match_rate_threshold`** (default: 0.1): Minimum prefix match rate (0.0-1.0) required to use prefix cache-aware routing. Higher values require stronger prefix matches before routing for cache locality.

- **`multiplex_spill_threshold`** (default: 64): For multiplexed requests, how many more ongoing requests the chosen replicas can have than the least busy alternative before the request goes to that alternative. Lower values spread popular adapters to more replicas sooner. Set it to `float("inf")` to never spill.

### Memory management parameters

- **`do_eviction`** (default: False): Enable automatic eviction of old prefix tree entries to approximate the LLM engine's eviction policy.

- **`eviction_threshold_chars`** (default: 400,000): Maximum number of characters in the prefix tree before the LLM engine triggers an eviction.

- **`eviction_target_chars`** (default: 360,000): Target number of characters to reduce the prefix tree to during eviction.

- **`eviction_interval_secs`** (default: 10): Interval in seconds between eviction checks when eviction is enabled.

## Best practices

- **Enable vLLM APC**: Make sure to set `enable_prefix_caching=True` in your `engine_kwargs` for the router to have any effect
- **Tune thresholds**: Adjust `imbalanced_threshold` and `match_rate_threshold` based on your workload characteristics
- **Monitor cache hit rates**: Track vLLM's cache hit metrics to verify the router is improving performance
- **Start conservative**: Begin with default settings and tune incrementally based on observed behavior

## See also

- {doc}`Architecture: Request routing <../architecture/routing-policies>`
- [vLLM Automatic Prefix Caching](https://docs.vllm.ai/en/stable/features/automatic_prefix_caching/)

