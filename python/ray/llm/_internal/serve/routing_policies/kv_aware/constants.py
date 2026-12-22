from ray.serve._private.constants import SERVE_INGRESS_ROUTER_HEADER_PREFIX
from ray.serve._private.constants_utils import (
    get_env_bool,
    get_env_float_positive,
    get_env_int_positive,
)

# choose_replica kwarg carrying the prompt token IDs to KV-aware routers.
REQUEST_TOKEN_IDS_KWARG = "request_token_ids"

# Internal metadata for moving pre-routing prompt token IDs from the selected
# LLMRouter replica to the selected LLMServer replica. The payload itself is
# sent over a replica-local ZMQ side channel; HAProxy only forwards the lookup
# key as a request header.
KV_TOKEN_KEY_HEADER = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "kv-token-key"
# routing_stats key under which each LLMServer advertises its ZMQ token endpoint
# to LLMRouter.
KV_TOKEN_METADATA_KEY = "kv_token_metadata"

# P/D: header the router stamps on every request it sends to a decode replica.
# It carries prefill's KV transfer params (base64 JSON), or is empty when the
# router didn't run prefill and decode should serve the whole request.
KV_TRANSFER_PARAMS_HEADER = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "kv-transfer-params"

# Log one line per request with what the router predicted and what the engine
# observed (see routing_log.py).
RAY_SERVE_LLM_LOG_KV_ROUTING = get_env_bool("RAY_SERVE_LLM_LOG_KV_ROUTING", "0")
# choose_replica kwarg holding a dict that KVAwareRouter fills in with its
# prediction for the request.
ROUTING_LOG_KWARG = "routing_log"
# Header that carries the prediction (base64 JSON) to the selected replica, which
# logs it once the request ends.
KV_ROUTING_LOG_HEADER = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "kv-routing-log"

# How each P/D stage's selection service costs a replica. The lowest cost wins.
# - Prefill: queued prefill tokens plus the request's uncached tokens. The scale
#   makes them outweigh the replica's booked KV blocks, which only break ties.
# - Decode: booked KV blocks only. Decode pulls the prompt's KV from prefill, so
#   the prompt adds no prefill load, and cache overlap earns no credit unless the
#   decode config sets kv_overlap_score_credit (see SCORING_WEIGHT_KWARG_ENV).
# The selection service reads its router config from DYN_ROUTER_* env vars once,
# at construction, and takes these knobs from nowhere else.
# TODO(https://github.com/ai-dynamo/dynamo/issues/21232): Pass these to
# SelectionService directly once it accepts a router config.
# TODO(https://github.com/ai-dynamo/dynamo/issues/21282): Turn off active-block
# tracking for prefill instead of scaling its load once SelectionService honors
# that.
PREFILL_SELECTION_SVC_ENV = {
    "DYN_ROUTER_PREFILL_LOAD_SCALE": "1000000",
}
DECODE_SELECTION_SVC_ENV = {
    "DYN_ROUTER_KV_OVERLAP_SCORE_CREDIT": "0",
    "DYN_ROUTER_ASSUME_KV_REUSE": "false",
    "DYN_ROUTER_TRACK_PREFILL_TOKENS": "false",
}

# request_router_kwargs that set a deployment's scoring weights, and the
# selection service variable each one sets. They override the stage's defaults.
SCORING_WEIGHT_KWARG_ENV = {
    "kv_overlap_score_credit": "DYN_ROUTER_KV_OVERLAP_SCORE_CREDIT",
    "active_request_weight": "DYN_ROUTER_DECODE_ACTIVE_REQUEST_WEIGHT",
}

# Prompt-token channel resource bounds. Sending is best effort: if a ZMQ
# pipe is unavailable or backed up, the router omits the token key and the
# engine falls back to normal tokenization.
KV_TOKEN_STAGING_TTL_S = get_env_float_positive(
    "RAY_SERVE_LLM_KV_TOKEN_STAGING_TTL_S", 60
)
KV_TOKEN_STAGING_MAX_ENTRIES = get_env_int_positive(
    "RAY_SERVE_LLM_KV_TOKEN_STAGING_MAX_ENTRIES", 8192
)
KV_TOKEN_STAGING_MAX_BYTES = get_env_int_positive(
    "RAY_SERVE_LLM_KV_TOKEN_STAGING_MAX_BYTES", 1024**3
)
KV_TOKEN_ZMQ_SEND_QUEUE_LIMIT = 256
KV_TOKEN_ZMQ_RECEIVE_QUEUE_LIMIT = 1024
KV_TOKEN_ZMQ_MAX_SOCKETS = 4096

# experimental_configs key overriding the per-node base port.
KV_EVENTS_PORT_BASE_KEY = "KV_EVENTS_PORT_BASE"
DEFAULT_KV_EVENTS_PORT_BASE = 5557

# experimental_configs key overriding the per-node base port for the prompt-token
# ZMQ PULL sockets. Defaults above the KV-events PUB and replay port ranges.
KV_TOKEN_PORT_BASE_KEY = "KV_TOKEN_PORT_BASE"
DEFAULT_KV_TOKEN_PORT_BASE = 7557

# experimental_configs key overriding the selection service's KV-indexer thread count.
KV_INDEXER_THREADS_KEY = "KV_INDEXER_THREADS"
DEFAULT_KV_INDEXER_THREADS = 4

# Autoscaling snapshot key: estimated uncached prefill tokens of all in-flight
# requests that are queued or in prefill.
# KVTokenTracker publishes the snapshot via set_autoscaling_metrics_callback.
OUTSTANDING_EFFECTIVE_PREFILL_TOKENS = "outstanding_effective_prefill_tokens"

RAY_SERVE_LLM_AUTOSCALING_METRIC_PUSH_INTERVAL_S = get_env_float_positive(
    "RAY_SERVE_LLM_AUTOSCALING_METRIC_PUSH_INTERVAL_S", 10.0
)

# The engine's KV-event replay (ROUTER) socket sits this many ports above its PUB
# port, a separate range so it never collides with the PUB ports of colocated
# replicas (PORT_BASE + replica rank). Dynamo's selection service dials it to recover
# events missed before its SUB connected.
DEFAULT_KV_EVENTS_REPLAY_PORT_OFFSET = 1000

# Session pinning idle timeout in seconds.
DEFAULT_SESSION_AFFINITY_TTL_S = 1800.0

# Soft affinity rebinds a session when Serve excludes its bound worker from the
# request's candidates; hard affinity would reject the request instead.
SESSION_AFFINITY_MODE = "soft"

# routing_stats keys for an LLMRouter's replica mesh endpoint and an LLMServer's
# lifecycle event endpoint. The mesh key is suffixed with the tracked
# deployment's app and name, since a P/D router has one mesh per stage.
KV_REPLICA_SYNC_METADATA_KEY = "kv_replica_sync_metadata"
KV_LIFECYCLE_METADATA_KEY = "kv_lifecycle_metadata"

# The selection service keys all worker, indexer, and load state by
# (model_name, routing_group). Each LLMRouter serves one model, so one fixed key
# scopes all of its workers. Lifecycle events must carry the same key.
SELECTION_MODEL_NAME = "default"
SELECTION_ROUTING_GROUP = "default"
