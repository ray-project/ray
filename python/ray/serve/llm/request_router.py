from ray.llm._internal.serve.routing_policies.kv_aware.kv_aware_router import (
    KVAwareRouter as _KVAwareRouter,
)
from ray.llm._internal.serve.routing_policies.prefix_aware.prefix_aware_router import (
    PrefixCacheAffinityRouter as _PrefixCacheAffinityRouter,
)
from ray.util.annotations import PublicAPI


@PublicAPI(stability="stable")
class PrefixCacheAffinityRouter(_PrefixCacheAffinityRouter):
    """A request router that is aware of the KV cache.

    This router favors replicas that have processed a similar prompt prefix
    to improve KV cache hit rates. Requests can share prefix affinity only
    if they have the same ``cache_salt`` or both are unsalted. A salted request
    never matches an unsalted request, even when their prompts are identical.

    The internal policy is this (it may change in the future):

    1. Mixes between three strategies to balance prefix cache hit rate and load
    balancing:
       - When load is balanced (queue length difference < threshold), it
       selects replicas with the highest prefix match rate for the input text
       - When load is balanced but match rate is below 10%, it falls back to
       the smallest tenants (i.e. the replica with the least kv cache)
       - When load is imbalanced, it uses the default Power of Two selection

    2. Maintains a prefix tree to track which replicas have processed similar
    inputs:
       - Inserts prompt text into the prefix tree after routing
       - Uses this history to inform future routing decisions

    Parameters:
        imbalanced_threshold: The threshold for considering the load imbalanced.
        match_rate_threshold: The threshold for considering the match rate.
        do_eviction: Whether to do eviction.
        eviction_threshold_chars: Number of characters in the tree to trigger
            eviction.
        eviction_target_chars: Number of characters in the tree to target for
            eviction.
        eviction_interval_secs: How often (in seconds) to run the eviction
        policy.
    """

    pass


@PublicAPI(stability="alpha")
class KVAwareRouter(_KVAwareRouter):
    """A request router that routes by KV-cache overlap via a KV router actor."""

    pass
