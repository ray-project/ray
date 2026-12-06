import asyncio
import contextvars
import inspect
import logging
import threading
import time
import weakref
from collections import Counter, OrderedDict
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Callable, Dict, List, Set

from ray.serve import metrics
from ray.serve._private.common import ReplicaID, RequestRoutingInfo
from ray.serve._private.constants import (
    MODEL_LOAD_LATENCY_BUCKETS_MS,
    PUSH_MULTIPLEXED_MODEL_IDS_INTERVAL_S,
    SERVE_LOGGER_NAME,
)
from ray.serve._private.metrics_utils import MetricsPusher
from ray.serve._private.usage import ServeUsageTag
from ray.serve.context import (
    _get_global_client,
    _get_internal_replica_context,
    _get_replica_user_code_event_loop,
)
from ray.util.debug import log_once

logger = logging.getLogger(SERVE_LOGGER_NAME)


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

    _PUSH_MULTIPLEXED_MODEL_IDS_TASK_NAME = "push_multiplexed_model_ids"

    _creation_lock = threading.Lock()
    _pending_creations: Dict[int, Set[asyncio.Future]] = {}

    @classmethod
    async def get_or_create(cls, multiplex_object, func, self_arg, capacity):
        attr = "__serve_multiplex_wrapper"
        while True:
            wrapper = getattr(multiplex_object, attr, None)
            if wrapper is not None:
                return wrapper
            # Only protect the registry. User attribute hooks can enter other
            # caches, and waiting for this cache must leave the caller's loop free.
            key = id(multiplex_object)
            waiter = asyncio.get_running_loop().create_future()
            with cls._creation_lock:
                waiters = cls._pending_creations.get(key)
                if waiters is None:
                    cls._pending_creations[key] = set()
                    break
                waiters.add(waiter)
            try:
                await waiter
            finally:
                with cls._creation_lock:
                    waiters.discard(waiter)

        try:
            # Another caller may have published between the lookup and our claim.
            wrapper = getattr(multiplex_object, attr, None)
            if wrapper is None:
                wrapper = cls(func, self_arg, capacity)
                setattr(multiplex_object, attr, wrapper)
            return wrapper
        finally:
            with cls._creation_lock:
                pending = tuple(cls._pending_creations.pop(key))
            for waiter in pending:
                loop = waiter.get_loop()
                try:
                    loop.call_soon_threadsafe(
                        cls._wake_waiter, waiter, context=contextvars.Context()
                    )
                except RuntimeError:
                    # A cancelled waiter's loop may close after the snapshot.
                    if not loop.is_closed():
                        raise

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

        # Whether to push the multiplexed replica info to the controller.
        self._push_multiplexed_replica_info: bool = False

        # Protect short cache/queue operations. Only the head of the queue may
        # load or evict; user code always runs outside the mutex.
        self._state_lock = threading.Lock()
        self._refreshing_gauges: set[str] | None = None
        self._deferred_gauge_clears: set[str] = set()
        self._gauge_clear_retries: set[str] = set()
        self._clearing_gauges: Counter[str] = Counter()
        self._cache_turns: OrderedDict[asyncio.Future, str] = OrderedDict()
        self._model_load_tasks: Counter[str] = Counter()

        self.metrics_pusher = MetricsPusher()
        loop = _get_replica_user_code_event_loop()
        # Reporting belongs to the replica, even if the first caller's loop
        # and request context only live for the duration of one asyncio.run().
        owner = weakref.ref(self)
        if loop is asyncio.get_running_loop():
            contextvars.Context().run(self._start_metrics, owner)
        else:
            loop.call_soon_threadsafe(
                self._start_metrics, owner, context=contextvars.Context()
            )

    @staticmethod
    def _start_metrics(owner):
        wrapper = owner()
        if wrapper is None:
            return
        pusher = wrapper.metrics_pusher

        def report():
            wrapper = owner()
            if wrapper is None:
                pusher.stop_event.set()
            else:
                wrapper._push_model_ids_info()

        pusher.register_or_update_task(
            wrapper._PUSH_MULTIPLEXED_MODEL_IDS_TASK_NAME,
            report,
            PUSH_MULTIPLEXED_MODEL_IDS_INTERVAL_S,
        )
        pusher.start()

    def _get_loading_and_loaded_model_ids(self) -> List[str]:
        """Get the model IDs of the loaded models & loading models in the replica.
        This is to push the model id information early to the controller, so that
        requests can be routed to the replica.
        """
        with self._state_lock:
            return list(self.models.keys() | self._model_load_tasks.keys())

    def _refresh_cache_gauges(self, count: int, cached_ids: Set[str]) -> None:
        try:
            self.num_models_gauge.set(count)
        except Exception:
            if log_once("serve_multiplexed_model_count_gauge_refresh_error"):
                logger.warning(
                    "Failed to refresh the multiplexed model count.", exc_info=True
                )

        for model_id in cached_ids:
            try:
                self.registered_model_gauge.set(1, tags={"model_id": model_id})
            except Exception:
                if log_once("serve_multiplexed_model_id_gauge_refresh_error"):
                    logger.warning(
                        "Failed to refresh the gauge for cached model %r.",
                        model_id,
                        exc_info=True,
                    )

    def _push_model_ids_info(self):
        should_push = False
        try:
            with self._state_lock:
                # An eviction of an ID in this snapshot defers its 0 until
                # the reporter finishes writing 1 for the cached IDs.
                if self._refreshing_gauges is not None:
                    return
                count = len(self.models)
                cached_ids = set(self.models)
                cached_ids.difference_update(self._clearing_gauges)
                self._refreshing_gauges = cached_ids
                # Failures during this refresh belong to the next one.
                retry_clears = tuple(self._gauge_clear_retries)
                self._gauge_clear_retries.clear()
                should_push = self._push_multiplexed_replica_info
                self._push_multiplexed_replica_info = False

            try:
                for model_id in retry_clears:
                    self._clear_evicted_model_gauge(model_id, retry_on_failure=False)
                self._refresh_cache_gauges(count, cached_ids)
            finally:
                with self._state_lock:
                    self._refreshing_gauges = None
                    deferred = tuple(self._deferred_gauge_clears)
                    self._deferred_gauge_clears.clear()
                for model_id in deferred:
                    self._clear_evicted_model_gauge(model_id)

            if should_push:
                _get_global_client().record_request_routing_info(
                    RequestRoutingInfo(
                        replica_id=self._replica_id,
                        multiplexed_model_ids=self._get_loading_and_loaded_model_ids(),
                    )
                )
        except Exception as e:
            if should_push:
                with self._state_lock:
                    self._push_multiplexed_replica_info = True
            logger.warning(
                f"Failed to push the multiplexed replica info to the controller. Error: {e}"
            )

    @staticmethod
    def _wake_waiter(waiter: asyncio.Future) -> None:
        # A cancellation can reach the waiter's loop before a cross-loop wakeup.
        if not waiter.done():
            waiter.set_result(None)

    def _remove_cache_turn(self, turn: asyncio.Future) -> None:
        # Called under _state_lock for both normal exits and abandoned waiters.
        model_id = self._cache_turns.pop(turn)
        self._model_load_tasks[model_id] -= 1
        if not self._model_load_tasks[model_id]:
            del self._model_load_tasks[model_id]
            if model_id not in self.models:
                self._push_multiplexed_replica_info = True

    def _wake_next_cache_waiter(self, loop: asyncio.AbstractEventLoop) -> None:
        # Called under _state_lock. Each failed handoff removes a closed waiter.
        while self._cache_turns:
            waiter = next(iter(self._cache_turns))
            waiter_loop = waiter.get_loop()
            if waiter_loop is loop:
                self._wake_waiter(waiter)
                return
            try:
                waiter_loop.call_soon_threadsafe(
                    self._wake_waiter, waiter, context=contextvars.Context()
                )
                return
            except RuntimeError:
                if not waiter_loop.is_closed():
                    raise
            self._remove_cache_turn(waiter)

    @asynccontextmanager
    async def _cache_turn(self, model_id: str) -> AsyncIterator[None]:
        loop = asyncio.get_running_loop()
        turn = loop.create_future()
        with self._state_lock:
            must_wait = bool(self._cache_turns)
            self._cache_turns[turn] = model_id
            self._model_load_tasks[model_id] += 1
            self._push_multiplexed_replica_info = True
        try:
            if must_wait:
                await turn
            yield
        finally:
            with self._state_lock:
                # A closed loop's waiter may be finalized after we skipped it.
                if turn in self._cache_turns:
                    was_head = next(iter(self._cache_turns)) is turn
                    self._remove_cache_turn(turn)
                    if was_head:
                        self._wake_next_cache_waiter(loop)

    async def shutdown(self):
        """Unload all the models when the model multiplexer is deleted."""
        while True:
            try:
                if not await self.unload_model_lru():
                    return
            except Exception as e:
                logger.exception(f"Failed to unload model. Error: {e}")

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

        self.get_model_requests_counter.inc()
        with self._state_lock:
            if model_id in self.models:
                self.models.move_to_end(model_id)
                return self.models[model_id]

        async with self._cache_turn(model_id):
            with self._state_lock:
                if model_id in self.models:
                    return self.models[model_id]
                at_capacity = (
                    self.max_num_models_per_replica > 0
                    and len(self.models) >= self.max_num_models_per_replica
                )
            try:
                if at_capacity:
                    await self.unload_model_lru()

                logger.debug(f"Loading model '{model_id}'.")
                self.models_load_counter.inc()
                load_start_time = time.time()
                if self.self_arg is None:
                    model = await self._func(model_id)
                else:
                    model = await self._func(self.self_arg, model_id)
                with self._state_lock:
                    self.models[model_id] = model
                    self._gauge_clear_retries.discard(model_id)
                load_latency_ms = (time.time() - load_start_time) * 1000.0
                logger.debug(
                    f"Successfully loaded model '{model_id}' in {load_latency_ms:.1f}ms."
                )
                self.model_load_latency_ms.observe(load_latency_ms)
                # Shutdown on another loop may already have removed the model.
                with self._state_lock:
                    return self.models[model_id]
            except Exception as e:
                logger.error(f"Failed to load model '{model_id}'. Error: {e}")
                raise

    async def unload_model_lru(self) -> bool:
        """Unload the least recently used model. Return False if the cache is empty."""
        with self._state_lock:
            if not self.models:
                return False
            model_id, model = self.models.popitem(last=False)
            self._push_multiplexed_replica_info = True

        try:
            self.models_unload_counter.inc()
        except Exception:
            # The model has left the cache and this call owns its cleanup.
            logger.warning(
                "Failed to record unload count for model %r.", model_id, exc_info=True
            )
        unload_start_time = time.time()
        logger.debug(f"Unloading model '{model_id}'.")
        if hasattr(model, "__del__"):
            if inspect.iscoroutinefunction(model.__del__):
                await model.__del__()
            else:
                await asyncio.get_running_loop().run_in_executor(None, model.__del__)
            model.__del__ = lambda _: None

        unload_latency_ms = (time.time() - unload_start_time) * 1000.0
        self.model_unload_latency_ms.observe(unload_latency_ms)
        logger.debug(
            f"Successfully unloaded model '{model_id}' in {unload_latency_ms:.1f}ms."
        )
        self._clear_evicted_model_gauge(model_id)
        return True

    def _clear_evicted_model_gauge(
        self, model_id: str, *, retry_on_failure: bool = True
    ) -> None:
        with self._state_lock:
            if model_id in self.models:
                return
            if self._refreshing_gauges and model_id in self._refreshing_gauges:
                self._deferred_gauge_clears.add(model_id)
                return
            self._clearing_gauges[model_id] += 1
        try:
            self.registered_model_gauge.set(0, tags={"model_id": model_id})
        except Exception:
            if retry_on_failure:
                with self._state_lock:
                    if model_id not in self.models:
                        self._gauge_clear_retries.add(model_id)
            logger.warning(
                "Failed to clear gauge for evicted model %r.", model_id, exc_info=True
            )
        finally:
            with self._state_lock:
                self._clearing_gauges[model_id] -= 1
                if not self._clearing_gauges[model_id]:
                    del self._clearing_gauges[model_id]
