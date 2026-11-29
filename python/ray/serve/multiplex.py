import asyncio
import contextvars
import inspect
import logging
import time
import weakref
from collections import Counter, OrderedDict
from typing import Any, Callable, List, Optional, Set

from ray._raylet import Config
from ray.serve import metrics
from ray.serve._private.common import ReplicaID, RequestRoutingInfo
from ray.serve._private.constants import (
    MODEL_LOAD_LATENCY_BUCKETS_MS,
    PUSH_MULTIPLEXED_MODEL_IDS_INTERVAL_S,
    SERVE_LOGGER_NAME,
)
from ray.serve._private.usage import ServeUsageTag
from ray.serve.context import (
    _get_global_client,
    _get_internal_replica_context,
    _get_replica_user_code_event_loop,
)
from ray.util.debug import log_once

logger = logging.getLogger(SERVE_LOGGER_NAME)

_GAUGE_RETRY_DELAY_S = 1.0


def _record_metric(record: Callable, *args, **kwargs) -> bool:
    """Return whether the write succeeded, keeping failures out of model loading."""
    try:
        record(*args, **kwargs)
        return True
    except Exception:
        if log_once("serve_multiplexed_metric_write_error"):
            logger.warning(
                "Failed to record a model multiplexing metric.", exc_info=True
            )
        return False


class _ModelMultiplexWrapper:
    """A wrapper class that wraps the model load function and
    provides the LRU caching functionality.

    The model multiplexer is a wrapper class that wraps the model load function
    and provides the LRU caching functionality, and the model load function should
    be a coroutine function that takes the model ID as the first argument and
    returns the user-constructed model object.
    The model multiplexer will also ensure that the number of models on the current
    replica does not exceed the specified limit.
    The model will be unloaded in the LRU order, the model multiplexer will call the
    model's __del__ attribute if it exists to clean up the model resources eagerly.

    """

    def __init__(
        self,
        model_load_func: Callable[[str], Any],
        self_arg: Any,
        max_num_models_per_replica: int,
    ):
        """Initialize the model multiplexer.
        Args:
            model_load_func: the model load async function.
            self_arg: self argument when model_load_func is class method.
            max_num_models_per_replica: the maximum number of models to be loaded on the
                current replica. If it is -1, there is no limit for the number of models
                per replica.
        """

        ServeUsageTag.MULTIPLEXED_API_USED.record("1")

        self.models = OrderedDict()
        self._func: Callable = model_load_func
        self.self_arg: Any = self_arg
        self.max_num_models_per_replica: int = max_num_models_per_replica

        # log MODEL_LOAD_LATENCY_BUCKET_MS
        logger.debug(f"MODEL_LOAD_LATENCY_BUCKET_MS: {MODEL_LOAD_LATENCY_BUCKETS_MS}")
        self.model_load_latency_ms = metrics.Histogram(
            "serve_multiplexed_model_load_latency_ms",
            description="The time it takes to load a model.",
            boundaries=MODEL_LOAD_LATENCY_BUCKETS_MS,
        )
        self.model_unload_latency_ms = metrics.Histogram(
            "serve_multiplexed_model_unload_latency_ms",
            description="The time it takes to unload a model.",
            boundaries=MODEL_LOAD_LATENCY_BUCKETS_MS,
        )
        self.num_models_gauge = metrics.Gauge(
            "serve_num_multiplexed_models",
            description="The number of models loaded on the current replica.",
        )

        self.registered_model_gauge = metrics.Gauge(
            "serve_registered_multiplexed_model_id",
            description="The model id registered on the current replica.",
            tag_keys=("model_id",),
        )
        self.get_model_requests_counter = metrics.Counter(
            "serve_multiplexed_get_model_requests_counter",
            description="The counter for get model requests on the current replica.",
        )
        self.models_unload_counter = metrics.Counter(
            "serve_multiplexed_models_unload_counter",
            description="The counter for unloaded models on the current replica.",
        )
        self.models_load_counter = metrics.Counter(
            "serve_multiplexed_models_load_counter",
            description="The counter for loaded models on the current replica.",
        )

        context = _get_internal_replica_context()
        if context is None:
            raise RuntimeError(
                "`@serve.multiplex` can only be used within a deployment "
                "(failed to retrieve Serve replica context)."
            )

        self._app_name: str = context.app_name
        self._deployment_name: str = context.deployment
        self._replica_id: ReplicaID = context.replica_id

        self._reporting_loop = _get_replica_user_code_event_loop()
        self._pending_push: Optional[asyncio.TimerHandle] = None
        self._next_push_time = 0.0
        self._shutting_down = False
        self._model_cache_lock = asyncio.Lock()
        # Count waiters so a failed or cancelled request cannot remove another
        # request for the same model from the controller's routing view.
        self._model_load_tasks: Counter[str] = Counter()
        # None identifies the replica's model count. Each ID has its own gauge.
        self._failed_gauges: Set[Optional[str]] = set()
        self._gauge_retry: Optional[asyncio.TimerHandle] = None
        # The metrics agent expires idle gauges after two export intervals.
        # Match the emitter's one-second floor, independently of routing updates.
        self._gauge_refresh_interval_s = max(
            1, Config.metrics_report_interval_ms() / 1000
        )
        self._gauge_refresh: Optional[asyncio.TimerHandle] = None
        self._on_reporting_loop(self._update_gauge)
        self._on_reporting_loop(self._schedule_gauge_refresh)

    def _on_reporting_loop(self, callback: Callable, *args) -> None:
        # Sync handlers may call the loader via asyncio.run() on a short-lived loop.
        if asyncio.get_running_loop() is self._reporting_loop:
            callback(*args)
        else:
            self._reporting_loop.call_soon_threadsafe(callback, *args)

    def _schedule_gauge_refresh(self) -> None:
        if not self._shutting_down:
            # The recurring timer must not own the cache or the initiating request.
            self._gauge_refresh = self._reporting_loop.call_later(
                self._gauge_refresh_interval_s,
                self._refresh_gauges,
                weakref.ref(self),
                context=contextvars.Context(),
            )

    @staticmethod
    def _refresh_gauges(wrapper_ref: "weakref.ReferenceType[_ModelMultiplexWrapper]"):
        wrapper = wrapper_ref()
        if wrapper is None or wrapper._shutting_down:
            return
        wrapper._update_gauge(retry_on_failure=False)
        for model_id in list(wrapper.models):
            wrapper._update_gauge(model_id, retry_on_failure=False)
        wrapper._schedule_gauge_refresh()

    def _update_cache_gauges(self, model_id: str) -> None:
        self._update_gauge()
        self._update_gauge(model_id)

    def _write_gauge(self, model_id: Optional[str]) -> bool:
        if model_id is None:
            return _record_metric(self.num_models_gauge.set, len(self.models))
        return _record_metric(
            self.registered_model_gauge.set,
            int(model_id in self.models),
            tags={"model_id": model_id},
        )

    def _update_gauge(
        self, model_id: Optional[str] = None, *, retry_on_failure: bool = True
    ) -> None:
        if self._write_gauge(model_id):
            self._failed_gauges.discard(model_id)
            if not self._failed_gauges and self._gauge_retry is not None:
                self._gauge_retry.cancel()
                self._gauge_retry = None
        elif retry_on_failure and not self._shutting_down:
            self._failed_gauges.add(model_id)
            if self._gauge_retry is None:
                self._gauge_retry = self._reporting_loop.call_later(
                    _GAUGE_RETRY_DELAY_S, self._retry_failed_gauges
                )

    def _retry_failed_gauges(self) -> None:
        # Retry the current values once. A rejected label must not keep an idle
        # replica awake, and replaying a counter or histogram could double count.
        self._gauge_retry = None
        for model_id in self._failed_gauges:
            self._write_gauge(model_id)
        self._failed_gauges.clear()

    def _schedule_model_ids_push(self):
        # Send on the next loop turn after idle. During a burst, keep one
        # deadline relative to the last send so later changes cannot postpone it.
        if self._pending_push is None and not self._shutting_down:
            self._pending_push = self._reporting_loop.call_at(
                max(self._reporting_loop.time(), self._next_push_time),
                self._push_model_ids_info,
            )

    def _get_loading_and_loaded_model_ids(self) -> List[str]:
        """Get the model IDs of the loaded models & loading models in the replica.
        This is to push the model id information early to the controller, so that
        requests can be routed to the replica.
        """
        # A load on another loop can move from pending to cached between reads.
        # Read pending IDs first so the report includes the ID on either side.
        model_ids = set(self._model_load_tasks)
        model_ids.update(self.models)
        return list(model_ids)

    def _push_model_ids_info(self):
        """Push the multiplexed replica info to the controller."""
        self._pending_push = None
        self._next_push_time = (
            self._reporting_loop.time() + PUSH_MULTIPLEXED_MODEL_IDS_INTERVAL_S
        )
        try:
            _get_global_client().record_request_routing_info(
                RequestRoutingInfo(
                    replica_id=self._replica_id,
                    multiplexed_model_ids=self._get_loading_and_loaded_model_ids(),
                )
            )
        except Exception as e:
            logger.warning(
                "Failed to push the multiplexed replica info "
                f"to the controller. Error: {e}"
            )
            self._schedule_model_ids_push()

    def _cancel_reporting(self) -> None:
        if self._pending_push is not None:
            self._pending_push.cancel()
            self._pending_push = None
        if self._gauge_retry is not None:
            self._gauge_retry.cancel()
            self._gauge_retry = None
        if self._gauge_refresh is not None:
            self._gauge_refresh.cancel()
            self._gauge_refresh = None
        self._failed_gauges.clear()

    async def shutdown(self):
        """Unload all the models when the model multiplexer is deleted."""
        self._shutting_down = True
        self._on_reporting_loop(self._cancel_reporting)
        while len(self.models) > 0:
            try:
                await self.unload_model_lru()
            except Exception as e:
                logger.exception(
                    f"Failed to unload model. Error: {e}",
                )

    async def load_model(self, model_id: str) -> Any:
        """Load the model if it is not loaded yet, and return
            the user-constructed model object.

        Args:
            model_id: the model ID.

        Returns:
            The user-constructed model object.
        """

        if not isinstance(model_id, str):
            raise TypeError("The model ID must be a string.")

        if not model_id:
            raise ValueError("The model ID cannot be empty.")

        _record_metric(self.get_model_requests_counter.inc)

        if model_id in self.models:
            # Move the model to the end of the OrderedDict to mark it as
            # most-recently-used. Using move_to_end() instead of pop()+reinsert
            # avoids a race condition where concurrent coroutines could see the
            # key as missing during the brief window between pop and reinsert.
            self.models.move_to_end(model_id)
            return self.models[model_id]

        # Advertise the first miss even if it has to wait for another load.
        self._model_load_tasks[model_id] += 1
        if self._model_load_tasks[model_id] == 1:
            self._on_reporting_loop(self._schedule_model_ids_push)
        try:
            async with self._model_cache_lock:
                # Check if the model has been loaded by another request.
                if model_id in self.models:
                    return self.models[model_id]
                try:
                    # If the number of models per replica is specified, check
                    # if the number of models on the current replica has
                    # reached the limit.
                    if (
                        self.max_num_models_per_replica > 0
                        and len(self.models) >= self.max_num_models_per_replica
                    ):
                        # Unload the least recently used model.
                        await self.unload_model_lru()

                    # Load the model.
                    logger.debug(f"Loading model '{model_id}'.")
                    _record_metric(self.models_load_counter.inc)
                    load_start_time = time.time()
                    if self.self_arg is None:
                        self.models[model_id] = await self._func(model_id)
                    else:
                        self.models[model_id] = await self._func(
                            self.self_arg, model_id
                        )
                    load_latency_ms = (time.time() - load_start_time) * 1000.0
                    logger.debug(
                        f"Successfully loaded model '{model_id}' in "
                        f"{load_latency_ms:.1f}ms."
                    )
                    self._on_reporting_loop(self._update_cache_gauges, model_id)
                    _record_metric(self.model_load_latency_ms.observe, load_latency_ms)
                    return self.models[model_id]
                except Exception as e:
                    logger.error(
                        f"Failed to load model '{model_id}'. Error: {e}",
                    )
                    raise
        finally:
            self._model_load_tasks[model_id] -= 1
            if self._model_load_tasks[model_id] == 0:
                del self._model_load_tasks[model_id]
                if model_id not in self.models:
                    self._on_reporting_loop(self._schedule_model_ids_push)

    async def unload_model_lru(self) -> None:
        """Unload the least recently used model."""

        _record_metric(self.models_unload_counter.inc)
        unload_start_time = time.time()
        model_id, model = self.models.popitem(last=False)
        self._on_reporting_loop(self._update_cache_gauges, model_id)
        if model_id not in self._model_load_tasks:
            self._on_reporting_loop(self._schedule_model_ids_push)
        logger.debug(f"Unloading model '{model_id}'.")

        # If the model has __del__ attribute, call it.
        # This is to clean up the model resources eagerly.
        if hasattr(model, "__del__"):
            if not inspect.iscoroutinefunction(model.__del__):
                await asyncio.get_running_loop().run_in_executor(None, model.__del__)
            else:
                await model.__del__()
            model.__del__ = lambda _: None
        unload_latency_ms = (time.time() - unload_start_time) * 1000.0
        _record_metric(self.model_unload_latency_ms.observe, unload_latency_ms)
        logger.debug(
            f"Successfully unloaded model '{model_id}' in {unload_latency_ms:.1f}ms."
        )
