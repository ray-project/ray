import copy
import math
from typing import Any, Callable, Dict, Optional, Tuple, Union

from ray.serve.config import AutoscalingContext


def normalize_context_for_gang_scaling(
    ctx: AutoscalingContext, gang_size: Optional[int]
) -> AutoscalingContext:
    """Preserve a base policy's logical 1 -> 0 transition for single-gang targets."""
    if (
        gang_size is not None
        and gang_size > 1
        and ctx.config is not None
        and ctx.config.min_replicas == 0
        and ctx.target_num_replicas == gang_size
    ):
        ctx = copy.copy(ctx)
        ctx.target_num_replicas = 1
    return ctx


def round_up_to_gang_size(
    num_replicas: Union[int, float], gang_size: Optional[int]
) -> int:
    """Round a positive replica count up to the next multiple of gang_size."""
    num_replicas = math.ceil(num_replicas)
    if gang_size is not None and gang_size > 1 and num_replicas > 0:
        return math.ceil(num_replicas / gang_size) * gang_size
    return num_replicas


class GangSchedulingAutoscalingPolicy:
    """Autoscaling policy that aligns replica counts to gang size multiples.

    When gang scheduling is enabled, the number of replicas must always be a
    multiple of gang_size so that complete gangs can be scheduled or released
    atomically. This policy wraps a base scaling policy (e.g.
    replica_queue_length_autoscaling_policy or user's custom policy) and rounds
    up to the next gang-aligned multiple.

    Always rounding up ensures the deployment never operates below the capacity
    the base policy requested, avoiding capacity deficits. The result is
    deterministic — the same desired count always produces the same output
    regardless of the current replica count, which prevents oscillation.

    This class is not intended to be configured directly by users. It is
    automatically injected with a gang-scheduled deployment with autoscaling
    enabled.
    """

    def __init__(self, base_scaling_policy: Callable, gang_size: int):
        self._base_scaling_policy = base_scaling_policy
        self._gang_size = gang_size

    def __call__(self, ctx: AutoscalingContext) -> Tuple[int, Dict[str, Any]]:
        ctx = normalize_context_for_gang_scaling(ctx, self._gang_size)
        num_replicas, policy_state = self._base_scaling_policy(ctx)
        return round_up_to_gang_size(num_replicas, self._gang_size), policy_state
