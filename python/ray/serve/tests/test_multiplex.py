import asyncio
import concurrent.futures
import contextvars
import gc
import os
import threading
import weakref
from typing import List
from unittest.mock import Mock

import httpx
import pytest

import ray
from ray import serve
from ray._common.test_utils import SignalActor, wait_for_condition
from ray._common.utils import get_or_create_event_loop
from ray.serve._private.common import DeploymentID, ReplicaID
from ray.serve._private.config import DeploymentConfig
from ray.serve._private.constants import SERVE_MULTIPLEXED_MODEL_ID
from ray.serve._private.request_router import RequestRouter
from ray.serve._private.test_utils import passthrough_decorator
from ray.serve.context import _get_internal_replica_context
from ray.serve.handle import DeploymentHandle
from ray.serve.multiplex import _ModelMultiplexWrapper


def _get_request_router(handle: DeploymentHandle) -> RequestRouter:
    # TODO(edoakes): we shouldn't be reaching into private fields, but better
    # to isolate it to one place (this function).
    return handle._router._asyncio_router._request_router


@pytest.fixture()
def start_serve_with_context():
    serve.start()
    ray.serve.context._set_internal_replica_context(
        replica_id=ReplicaID(
            "fake_replica_id",
            deployment_id=DeploymentID(name="fake_deployment", app_name="fake_app"),
        ),
        servable_object=None,
        _deployment_config=DeploymentConfig(),
        rank=0,
        world_size=1,
    )
    try:
        yield
    finally:
        serve.shutdown()
        ray.serve.context._set_request_context()
        ray.shutdown()


@pytest.mark.asyncio
class TestMultiplexWrapper:
    async def test_failed_to_get_replica_context(self):
        async def model_load_func(model_id: str):
            return model_id

        with pytest.raises(RuntimeError, match="can only be used within a deployment"):
            _ModelMultiplexWrapper(model_load_func, None, max_num_models_per_replica=2)

    async def test_push_model_ids_info(self, start_serve_with_context):
        async def model_load_func(model_id: str):
            return model_id

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=1
        )
        await multiplexer.metrics_pusher.graceful_shutdown()
        assert multiplexer._push_multiplexed_replica_info is False
        multiplexer._push_multiplexed_replica_info = True
        multiplexer._push_model_ids_info()
        assert multiplexer._push_multiplexed_replica_info is False

    async def test_collect_model_ids(self):
        multiplexer = _ModelMultiplexWrapper(None, None, max_num_models_per_replica=1)
        multiplexer.models = {"1": "1", "2": "2"}
        assert sorted(multiplexer._get_loading_and_loaded_model_ids()) == ["1", "2"]
        multiplexer._model_load_tasks.update(["3"])
        assert sorted(multiplexer._get_loading_and_loaded_model_ids()) == [
            "1",
            "2",
            "3",
        ]

    async def test_multiplex_wrapper(self, start_serve_with_context):
        """Test multiplex wrapper with LRU caching."""

        async def model_load_func(model_id: str):
            return model_id

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=2
        )
        await multiplexer.metrics_pusher.graceful_shutdown()

        # Load model1
        await multiplexer.load_model("1")
        assert multiplexer.models == {"1": "1"}
        assert multiplexer._push_multiplexed_replica_info
        multiplexer._push_multiplexed_replica_info = False

        # Load model2
        await multiplexer.load_model("2")
        assert multiplexer.models == {"1": "1", "2": "2"}
        assert multiplexer._push_multiplexed_replica_info
        multiplexer._push_multiplexed_replica_info = False

        # Load model3, model1 should be unloaded
        await multiplexer.load_model("3")
        assert multiplexer.models == {"2": "2", "3": "3"}
        assert multiplexer._push_multiplexed_replica_info
        multiplexer._push_multiplexed_replica_info = False

        # reload model2, model2 should be moved to the end of the LRU cache
        # _push_multiplexed_replica_info should be False.
        await multiplexer.load_model("2")
        assert multiplexer.models == {"3": "3", "2": "2"}
        assert multiplexer._push_multiplexed_replica_info is False

        # Load model4, model3 should be unloaded
        await multiplexer.load_model("4")
        assert multiplexer._push_multiplexed_replica_info
        assert multiplexer.models == {"2": "2", "4": "4"}

    async def test_bad_call_multiplexed_func(self, start_serve_with_context):
        """Test bad call to multiplexed function"""

        async def model_load_func(model_id: str):
            return model_id

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=2
        )
        with pytest.raises(TypeError):
            await multiplexer.load_model(1)
        with pytest.raises(TypeError):
            await multiplexer.load_model()

    async def test_unload_model_call_del(self, start_serve_with_context):
        class MyModel:
            def __init__(self, model_id):
                self.model_id = model_id

            def __del__(self):
                raise Exception(f"{self.model_id} is dead")

            def __eq__(self, model):
                return model.model_id == self.model_id

        async def model_load_func(model_id: str) -> MyModel:
            return MyModel(model_id)

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=1
        )
        await multiplexer.metrics_pusher.graceful_shutdown()
        await multiplexer.load_model("1")
        assert multiplexer.models == {"1": MyModel("1")}
        with pytest.raises(Exception, match="1 is dead"):
            await multiplexer.load_model("2")

    async def test_push_model_ids_info_after_unload_model(self):
        """
        Push the model ids info right after the model is unloaded, even though
        new model is not loaded yet.
        """
        signal = SignalActor.remote()

        async def model_load_func(model_id: str):
            if model_id == "1":
                return model_id
            await signal.wait.remote()
            return

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=1
        )
        await multiplexer.metrics_pusher.graceful_shutdown()
        await multiplexer.load_model("1")
        assert multiplexer._push_multiplexed_replica_info
        multiplexer._push_multiplexed_replica_info = False

        loop = get_or_create_event_loop()
        loop.create_task(multiplexer.load_model("2"))
        # _push_multiplexed_replica_info is True right after model1 is unloaded.
        # and model2 is not finished loading.
        await asyncio.sleep(1)
        assert len(multiplexer.models) == 0
        assert "2" in multiplexer._model_load_tasks
        assert multiplexer._push_multiplexed_replica_info
        signal.send.remote()

    async def test_load_models_concurrently(self, start_serve_with_context):
        """
        Test load models concurrently. models info should include loading models and
        loaded models.
        And the models cache should not execeed the limit.
        """

        signal = SignalActor.remote()

        async def model_load_func(model_id: str):
            await signal.wait.remote()
            return

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=1
        )
        await multiplexer.metrics_pusher.graceful_shutdown()

        loop = get_or_create_event_loop()
        tasks = [
            loop.create_task(multiplexer.load_model("1")),
            loop.create_task(multiplexer.load_model("2")),
            loop.create_task(multiplexer.load_model("3")),
        ]
        await asyncio.sleep(1)
        assert len(multiplexer.models) == 0
        assert len(multiplexer._model_load_tasks) == len(tasks)
        assert multiplexer._push_multiplexed_replica_info
        signal.send.remote()
        done, _ = await asyncio.wait(tasks, timeout=1)
        assert len(done) == len(tasks)
        assert len(multiplexer.models) == 1
        assert "3" in multiplexer.models
        assert len(multiplexer._model_load_tasks) == 0


class TestBasicAPI:
    def test_decorator_validation(self):
        @serve.multiplexed
        async def get_model(model: str):
            return

        @serve.multiplexed(max_num_models_per_replica=1)
        async def get_model2(model: str):
            return

        @serve.deployment
        class MyModel:
            @serve.multiplexed
            async def get_model(model: str):
                return

        @serve.deployment
        class MyModel2:
            @serve.multiplexed(max_num_models_per_replica=1)
            async def get_model(self, model: str):
                return

        # multiplex can only be used with func or method.
        with pytest.raises(TypeError):

            @serve.deployment
            @serve.multiplexed
            class BadDecorator:
                pass

        # max_num_models_per_replica must be an integer
        with pytest.raises(TypeError):

            @serve.multiplexed(max_num_models_per_replica="1")
            async def get_model3(model: str):
                pass

        # max_num_models_per_replica must be positive
        with pytest.raises(ValueError):

            @serve.multiplexed(max_num_models_per_replica=0)
            async def get_model4(model: str):
                pass

        # multiplexed function must be async def
        with pytest.raises(TypeError):

            @serve.multiplexed
            def get_model5(model: str):
                pass

        with pytest.raises(TypeError):

            @serve.deployment
            class MyModel3:
                @serve.multiplexed
                def get_model(self, model: str):
                    return

        # no model_id argument in multiplexed function
        with pytest.raises(TypeError):

            @serve.multiplexed
            def get_model6():
                pass

        with pytest.raises(TypeError):

            @serve.deployment
            class MyModel4:
                @serve.multiplexed
                def get_model(self):
                    return

    def test_get_multiplexed_model_id(self):
        """Test get_multiplexed_model_id() API"""
        assert serve.get_multiplexed_model_id() == ""
        ray.serve.context._serve_request_context.set(
            ray.serve.context._RequestContext(multiplexed_model_id="1")
        )
        assert serve.get_multiplexed_model_id() == "1"

    @pytest.mark.asyncio
    async def test_multiplexed_method_wrapped_by_other_decorator(self, monkeypatch):
        monkeypatch.setattr(
            _ModelMultiplexWrapper, "_push_model_ids_info", lambda self: None
        )
        monkeypatch.setattr(
            ray.serve.context,
            "_INTERNAL_REPLICA_CONTEXT",
            ray.serve.context.ReplicaContext(
                replica_id=ReplicaID(
                    "wrapped-method", deployment_id=DeploymentID(name="model")
                ),
                servable_object=None,
                _deployment_config=DeploymentConfig(),
                rank=0,
                world_size=1,
            ),
        )

        class Model:
            def __init__(self):
                self.num_loads = 0

            @passthrough_decorator
            @serve.multiplexed
            async def load_model(self, model_id: str):
                self.num_loads += 1
                return model_id

        model = Model()
        try:
            assert await model.load_model("model") == "model"
            assert await model.load_model("model") == "model"
            assert model.num_loads == 1
        finally:
            multiplexer = getattr(model, "__serve_multiplex_wrapper", None)
            if multiplexer is not None:
                await multiplexer.metrics_pusher.graceful_shutdown()


@pytest.mark.parametrize("fail_first_load", [False, True], ids=["success", "retry"])
def test_same_model_waiters_on_different_loops(serve_instance, fail_first_load):
    @serve.deployment
    class Deployment:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()
            self.loads = 0

        @serve.multiplexed(max_num_models_per_replica=1)
        async def load(self, model_id):
            self.loads += 1
            self.started.set()
            await self.release.wait()
            if fail_first_load and self.loads == 1:
                raise ValueError("initial load failed")
            return object()

        async def __call__(self):
            loop = asyncio.get_running_loop()
            first = asyncio.create_task(self.load("shared"))
            await self.started.wait()
            second = asyncio.create_task(self.load("shared"))
            await asyncio.sleep(0)  # The second request is now waiting for the first.

            async def third_request():
                # Release the first load only after this request has entered load().
                asyncio.get_running_loop().call_soon(
                    loop.call_soon_threadsafe, self.release.set
                )
                return await self.load("shared")

            third = asyncio.create_task(asyncio.to_thread(asyncio.run, third_request()))
            if fail_first_load:
                with pytest.raises(ValueError, match="initial load failed"):
                    await first
            b, c = await asyncio.gather(second, third)
            assert b is c
            if not fail_first_load:
                assert await first is b
            return self.loads

    handle = serve.run(Deployment.bind())
    assert handle.remote().result(timeout_s=10) == (2 if fail_first_load else 1)


def test_model_loader_can_await_caller_loop_future(serve_instance):
    @serve.deployment
    class Deployment:
        @serve.multiplexed(max_num_models_per_replica=1)
        async def load(self, model_id):
            assert asyncio.current_task() is self.request_task
            # Keep the Future pending until the loader actually awaits it.
            asyncio.get_running_loop().call_soon(
                self.download.get_loop().call_soon_threadsafe,
                self.download.set_result,
                model_id,
            )
            return await self.download

        async def __call__(self, model_id):
            async def request():
                self.request_task = asyncio.current_task()
                self.download = asyncio.get_running_loop().create_future()
                return await self.load(model_id)

            return await asyncio.to_thread(asyncio.run, request())

    handle = serve.run(Deployment.bind())
    for model_id in ("first", "second"):
        assert handle.remote(model_id).result(timeout_s=10) == model_id
    wait_for_condition(check_model_id_in_replicas, handle=handle, model_id="second")


def test_cancelled_cross_loop_loader_releases_cache(serve_instance):
    @serve.deployment
    class Deployment:
        def __init__(self):
            self.cleaning_up = asyncio.Event()
            self.cleaned_up = False

        @serve.multiplexed(max_num_models_per_replica=1)
        async def load(self, model_id):
            if model_id == "cancelled":
                loop = asyncio.get_running_loop()
                self.finish_cleanup = loop.create_future()
                try:
                    loop.call_soon(asyncio.current_task().cancel)
                    await loop.create_future()
                finally:
                    self.replica_loop.call_soon_threadsafe(self.cleaning_up.set)
                    await self.finish_cleanup
                    self.cleaned_up = True
            assert self.cleaned_up
            return model_id

        async def __call__(self):
            self.replica_loop = asyncio.get_running_loop()
            first = asyncio.create_task(
                asyncio.to_thread(asyncio.run, self.load("cancelled"))
            )
            await self.cleaning_up.wait()
            second = asyncio.create_task(self.load("next"))
            try:
                await asyncio.sleep(0)
                assert not second.done()
            finally:
                self.finish_cleanup.get_loop().call_soon_threadsafe(
                    self.finish_cleanup.set_result, None
                )
            with pytest.raises(asyncio.CancelledError):
                await first
            assert await second == "next"
            wrapper = getattr(self, "__serve_multiplex_wrapper")
            return wrapper._get_loading_and_loaded_model_ids()

    handle = serve.run(Deployment.bind())
    assert handle.remote().result(timeout_s=10) == ["next"]


@pytest.mark.asyncio
class TestCrossLoopCache:
    @pytest.fixture(autouse=True)
    async def replica_context(self, monkeypatch):
        monkeypatch.setattr(
            ray.serve.context,
            "_replica_user_code_event_loop",
            asyncio.get_running_loop(),
        )
        monkeypatch.setattr(
            ray.serve.context,
            "_INTERNAL_REPLICA_CONTEXT",
            ray.serve.context.ReplicaContext(
                replica_id=ReplicaID("replica", deployment_id=DeploymentID("models")),
                servable_object=None,
                _deployment_config=DeploymentConfig(),
                rank=0,
                world_size=1,
            ),
        )
        monkeypatch.setattr(
            "ray.serve.multiplex.MetricsPusher.register_or_update_task",
            lambda *args: None,
        )

    async def test_concurrent_first_calls_create_one_cache(self):
        both_missing = threading.Barrier(2)
        caller = threading.local()
        loaded = []

        class Catalog:
            def __getattr__(self, name):
                # Let both callers observe the initial cache miss before either
                # can publish its wrapper. Later lookups proceed normally.
                if name == "__serve_multiplex_wrapper" and not getattr(
                    caller, "checked", False
                ):
                    caller.checked = True
                    both_missing.wait(timeout=5)
                raise AttributeError(name)

            @serve.multiplexed(max_num_models_per_replica=1)
            async def load(self, model_id):
                model = object()
                loaded.append(model)
                return model

        catalog = Catalog()
        first, second = await asyncio.gather(
            asyncio.to_thread(asyncio.run, catalog.load("shared")),
            asyncio.to_thread(asyncio.run, catalog.load("shared")),
        )
        assert len(loaded) == 1
        assert first is second is loaded[0]

    async def test_initializing_one_cache_allows_another_to_load(self):
        loop = asyncio.get_running_loop()

        class Catalog:
            @serve.multiplexed(max_num_models_per_replica=1)
            async def load(self, model_id):
                return model_id

        other = Catalog()

        class ObservedCatalog(Catalog):
            def __setattr__(self, name, value):
                if name == "__serve_multiplex_wrapper":
                    # This worker waits for a different cache on the replica loop.
                    result = asyncio.run_coroutine_threadsafe(other.load("B"), loop)
                    assert result.result(timeout=2) == "B"
                super().__setattr__(name, value)

        first = ObservedCatalog()
        assert await asyncio.to_thread(asyncio.run, first.load("A")) == "A"

    async def test_failed_cache_publication_can_be_retried_after_waiter_cancels(self):
        loop = asyncio.get_running_loop()
        entered, release = asyncio.Event(), threading.Event()
        attempts = 0
        loaded = []

        class Catalog:
            def __setattr__(self, name, value):
                nonlocal attempts
                if name == "__serve_multiplex_wrapper":
                    attempts += 1
                    if attempts == 1:
                        loop.call_soon_threadsafe(entered.set)
                        assert release.wait(timeout=5)
                        raise ValueError("publication failed")
                super().__setattr__(name, value)

            @serve.multiplexed
            async def load(self, model_id):
                loaded.append(model_id)
                return object()

        catalog = Catalog()
        first = asyncio.create_task(asyncio.to_thread(asyncio.run, catalog.load("A")))
        await asyncio.wait_for(entered.wait(), timeout=5)
        try:
            cancelled = asyncio.create_task(catalog.load("A"))
            retry = asyncio.create_task(catalog.load("A"))
            await asyncio.sleep(0)
            cancelled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled
        finally:
            release.set()
        with pytest.raises(ValueError, match="publication failed"):
            await first
        model = await asyncio.wait_for(retry, timeout=5)
        assert await catalog.load("A") is model
        assert attempts == 2
        assert loaded == ["A"]

    async def test_cancelled_cache_creation_waiter_releases_loop_and_context(self):
        loop = asyncio.get_running_loop()
        entered, release = asyncio.Event(), threading.Event()
        request_context = contextvars.ContextVar("request")

        class Request:
            pass

        class Catalog:
            def __setattr__(self, name, value):
                if name == "__serve_multiplex_wrapper":
                    loop.call_soon_threadsafe(entered.set)
                    assert release.wait(timeout=5)
                super().__setattr__(name, value)

            @serve.multiplexed
            async def load(self, key):
                return key

        catalog = Catalog()

        async def cancelled_request():
            request = Request()
            request_context.set(request)
            waiting = asyncio.create_task(catalog.load("A"))
            await asyncio.sleep(0)
            assert not waiting.done()
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
            return weakref.ref(request), weakref.ref(asyncio.get_running_loop())

        creator = asyncio.create_task(asyncio.to_thread(asyncio.run, catalog.load("A")))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            request, caller_loop = await asyncio.to_thread(
                asyncio.run, cancelled_request()
            )
            gc.collect()
            assert request() is None
            assert caller_loop() is None
        finally:
            release.set()
            assert await creator == "A"

    async def test_cross_loop_wakeup_releases_finished_request_context(self):
        current_request = contextvars.ContextVar("current_request")
        loading, finish_load = threading.Event(), threading.Event()

        class Request:
            pass

        async def load(model_id):
            loading.set()
            assert finish_load.wait(timeout=5)
            return object()

        wrapper = _ModelMultiplexWrapper(load, None, 1)

        async def first_request():
            request = Request()
            current_request.set(request)
            return await wrapper.load_model("shared"), weakref.ref(request)

        async def waiting_request():
            current_request.set("waiter")
            model = await wrapper.load_model("shared")
            assert current_request.get() == "waiter"
            return model

        with concurrent.futures.ThreadPoolExecutor(1) as executor:
            first = executor.submit(asyncio.run, first_request())
            try:
                assert loading.wait(timeout=5)
                waiter = asyncio.create_task(waiting_request())
                await asyncio.sleep(0)  # Let the waiter enter the cache queue.
            finally:
                finish_load.set()

            # Keep the wakeup queued while checking the finished request's lifetime.
            model, request_ref = first.result(timeout=5)
            gc.collect()
            collected_before_wakeup = request_ref() is None

        assert await waiter is model
        assert collected_before_wakeup

    async def test_same_loop_waiter_uses_local_wakeup(self, monkeypatch):
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), asyncio.Event()

        @serve.multiplexed
        async def load(model_id):
            started.set()
            await release.wait()
            return object()

        first = asyncio.create_task(load("shared"))
        await started.wait()
        second = asyncio.create_task(load("shared"))
        await asyncio.sleep(0)

        threadsafe_send = loop.call_soon_threadsafe
        thread = threading.get_ident()
        local_sends = []

        def record_send(*args, **kwargs):
            if threading.get_ident() == thread:
                local_sends.append(args[0])
            return threadsafe_send(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(loop, "call_soon_threadsafe", record_send)
            release.set()
            a, b = await asyncio.gather(first, second)
        assert a is b
        assert not local_sends

    async def test_waiting_for_same_model_preserves_eviction_order(self):
        started = asyncio.Event()
        release = asyncio.Event()
        loads = []

        async def load(model_id):
            loads.append(model_id)
            if model_id == "A":
                started.set()
                await release.wait()
            return object()

        wrapper = _ModelMultiplexWrapper(load, None, 2)
        first = asyncio.create_task(wrapper.load_model("A"))
        await started.wait()
        second = asyncio.create_task(wrapper.load_model("B"))
        repeat = asyncio.create_task(wrapper.load_model("A"))
        await asyncio.sleep(0)
        release.set()
        a1, b, a2 = await asyncio.gather(first, second, repeat)
        assert a1 is a2
        await wrapper.load_model("C")
        assert await wrapper.load_model("B") is b
        assert loads == ["A", "B", "C"]

    @pytest.mark.parametrize(
        "failed_gauge", ["번역", "warm", None], ids=["translation", "warm", "count"]
    )
    async def test_failed_gauge_does_not_interrupt_refresh_or_routing(
        self, monkeypatch, failed_gauge
    ):
        async def load(model_id):
            return model_id

        wrapper = _ModelMultiplexWrapper(load, None, 3)
        client = Mock()
        monkeypatch.setattr("ray.serve.multiplex._get_global_client", lambda: client)
        refreshed = {}

        def record(value, tags=None):
            key = tags["model_id"] if tags else None
            if key == failed_gauge:
                raise ValueError("injected gauge write failure")
            refreshed[key] = value

        monkeypatch.setattr(wrapper.num_models_gauge, "set", record)
        monkeypatch.setattr(wrapper.registered_model_gauge, "set", record)
        await wrapper.load_model("warm")
        await wrapper.load_model("번역")

        expected = {None: 2, "warm": 1, "번역": 1}
        del expected[failed_gauge]
        # Every refresh must renew the healthy series, even when the cache is idle.
        for _ in range(3):
            refreshed.clear()
            wrapper._push_model_ids_info()
            assert refreshed == expected
        await wrapper.load_model("next")
        wrapper._push_model_ids_info()
        assert [
            set(call.args[0].multiplexed_model_ids)
            for call in client.record_request_routing_info.call_args_list
        ] == [{"warm", "번역"}, {"warm", "번역", "next"}]

    async def test_cached_model_available_during_gauge_write(self, monkeypatch):
        async def load(model_id):
            return object()

        wrapper = _ModelMultiplexWrapper(load, None, 1)
        model = await wrapper.load_model("warm")
        # Exercise the idle metrics tick after the model ID has been reported.
        wrapper._push_multiplexed_replica_info = False
        recording = threading.Event()
        hit_returned = threading.Event()
        progress = []

        async def hit():
            assert recording.wait(timeout=5)
            result = await wrapper.load_model("warm")
            hit_returned.set()
            return result

        def record(value, tags):
            recording.set()
            progress.append(hit_returned.wait(timeout=2))

        monkeypatch.setattr(wrapper.registered_model_gauge, "set", record)
        worker = asyncio.get_running_loop().run_in_executor(None, asyncio.run, hit())
        wrapper._push_model_ids_info()
        assert await worker is model
        assert progress == [True]

    @pytest.mark.parametrize("reload_a", [False, True], ids=["evicted", "reloaded"])
    async def test_replace_model_during_gauge_refresh(self, monkeypatch, reload_a):
        async def load(model_id):
            return model_id

        wrapper = _ModelMultiplexWrapper(load, None, 1)
        await wrapper.load_model("A")
        wrapper._push_multiplexed_replica_info = False
        refreshing, caller_advanced = threading.Event(), threading.Event()
        progress, a_writes = [], []

        def record(value, tags):
            if tags["model_id"] == "A":
                if value == 1:
                    refreshing.set()
                    progress.append(caller_advanced.wait(timeout=2))
                a_writes.append(value)

        async def replace():
            assert refreshing.wait(timeout=5)
            assert await wrapper.load_model("B") == "B"
            if reload_a:
                assert await wrapper.load_model("A") == "A"
            asyncio.get_running_loop().call_soon(caller_advanced.set)

        monkeypatch.setattr(wrapper.registered_model_gauge, "set", record)
        worker = asyncio.get_running_loop().run_in_executor(
            None, asyncio.run, replace()
        )
        wrapper._push_model_ids_info()
        await worker

        assert progress == [True], "Caller loop did not advance during gauge refresh"
        assert list(wrapper.models) == (["A"] if reload_a else ["B"])
        assert a_writes == ([1] if reload_a else [1, 0])

    @pytest.mark.parametrize(
        "during_refresh", [False, True], ids=["direct", "deferred"]
    )
    @pytest.mark.parametrize(
        "reload_a, failures, expected_a_gauge",
        [(False, 1, 0), (True, 1, 1), (False, 2, 1)],
        ids=["retry-succeeds", "reloaded", "retry-fails"],
    )
    async def test_retry_failed_eviction_gauge_on_next_refresh(
        self, monkeypatch, during_refresh, reload_a, failures, expected_a_gauge
    ):
        async def load(model_id):
            return model_id

        wrapper = _ModelMultiplexWrapper(load, None, 1)
        values = {}
        clear_attempts = 0

        def record(value, tags):
            nonlocal clear_attempts
            model_id = tags["model_id"]
            if model_id == "A" and value == 0:
                clear_attempts += 1
                if clear_attempts <= failures:
                    raise RuntimeError("injected gauge write failure")
            values[model_id] = value

        monkeypatch.setattr("ray.serve.multiplex._get_global_client", Mock())
        monkeypatch.setattr(wrapper.registered_model_gauge, "set", record)
        await wrapper.load_model("A")
        wrapper._push_model_ids_info()

        if during_refresh:
            # Evict A after the reporter takes its snapshot of the cache.
            with concurrent.futures.ThreadPoolExecutor(1) as executor:

                def evict(_):
                    future = executor.submit(asyncio.run, wrapper.load_model("B"))
                    future.result(timeout=5)

                with monkeypatch.context() as patch:
                    patch.setattr(wrapper.num_models_gauge, "set", evict)
                    wrapper._push_model_ids_info()
        else:
            await wrapper.load_model("B")

        assert list(wrapper.models) == ["B"]
        assert clear_attempts == 1
        assert values["A"] == 1
        if reload_a:
            await wrapper.load_model("A")

        wrapper._push_model_ids_info()
        expected_attempts = 1 if reload_a else 2
        assert clear_attempts == expected_attempts
        assert values["A"] == expected_a_gauge
        wrapper._push_model_ids_info()
        assert clear_attempts == expected_attempts

    async def test_reporting_progresses_during_eviction_gauge_write(self, monkeypatch):
        async def load(model_id):
            return model_id

        wrapper = _ModelMultiplexWrapper(load, None, 2)
        await wrapper.load_model("old")
        await wrapper.load_model("retained")
        clearing, reported = threading.Event(), threading.Event()
        progress, reports, gauges = [], [], []

        def record(value, tags):
            if value == 0:
                clearing.set()
                progress.append(reported.wait(timeout=2))
            gauges.append((tags["model_id"], value))

        class Client:
            def record_request_routing_info(self, info):
                reports.append(set(info.multiplexed_model_ids))

        monkeypatch.setattr(wrapper.registered_model_gauge, "set", record)
        monkeypatch.setattr("ray.serve.multiplex._get_global_client", Client)
        worker = asyncio.create_task(
            asyncio.to_thread(asyncio.run, wrapper.load_model("new"))
        )
        try:
            assert await asyncio.to_thread(clearing.wait, 5)
            wrapper._push_model_ids_info()
            assert ("retained", 1) in gauges
            assert reports == [{"retained", "new"}]
        finally:
            reported.set()
            await worker
        assert progress == [True]

    async def test_pending_metrics_start_releases_unused_model(self):
        class Model:
            pass

        class Catalog:
            @serve.multiplexed(max_num_models_per_replica=1)
            async def load(self, model_id):
                return Model()

        async def prewarm():
            catalog = Catalog()
            model = await catalog.load("temporary")
            return weakref.ref(catalog), weakref.ref(model)

        # A synchronous constructor can wait for a worker before the replica
        # loop gets a turn to start metrics for the worker's temporary cache.
        with concurrent.futures.ThreadPoolExecutor(1) as executor:
            catalog, model = executor.submit(asyncio.run, prewarm()).result(timeout=5)
        gc.collect()
        assert catalog() is None
        assert model() is None

    async def test_cache_hit_is_usable_before_next_eviction(self):
        class Model:
            def __init__(self):
                self.closed = False
                self.__del__ = self.close

            async def close(self):
                self.closed = True

        @serve.multiplexed(max_num_models_per_replica=1)
        async def load(model_id):
            return Model()

        async def use(model_id):
            return not (await load(model_id)).closed

        async def requests():
            return await asyncio.gather(use("old"), use("new"))

        await load("old")
        assert await asyncio.to_thread(asyncio.run, requests()) == [True, True]

    async def test_background_load_cannot_return_model_removed_by_shutdown(
        self, monkeypatch
    ):
        loop = asyncio.get_running_loop()
        closed = []

        class Model:
            async def close(self):
                closed.append(self)

        model = Model()
        model.__del__ = model.close

        async def load(model_id):
            return model

        wrapper = _ModelMultiplexWrapper(load, None, 1)

        def finish_shutdown_before_return(_):
            # The worker has published the model. Drain it on the replica loop.
            asyncio.run_coroutine_threadsafe(wrapper.shutdown(), loop).result(timeout=5)

        monkeypatch.setattr(
            wrapper.model_load_latency_ms, "observe", finish_shutdown_before_return
        )
        with pytest.raises(KeyError, match="shared"):
            await asyncio.to_thread(asyncio.run, wrapper.load_model("shared"))
        assert closed == [model]

    async def test_eviction_preserves_caller_task(self):
        caller = asyncio.current_task()
        closed = []

        class Model:
            async def close(self):
                closed.append(asyncio.current_task())

        @serve.multiplexed(max_num_models_per_replica=1)
        async def load(model_id):
            model = Model()
            model.__del__ = model.close
            return model

        await load("old")
        await load("new")
        assert closed == [caller]

    @pytest.mark.parametrize(
        "fail_on", [{1}, {2}, {1, 2}], ids=["replacement", "shutdown", "both"]
    )
    async def test_unload_counter_failure_preserves_cleanup(self, monkeypatch, fail_on):
        closed = []

        class Model:
            def __init__(self, model_id):
                self.model_id = model_id
                self.__del__ = self.close

            async def close(self):
                closed.append(self.model_id)

        async def load(model_id):
            return Model(model_id)

        wrapper = _ModelMultiplexWrapper(load, None, 1)
        attempts = 0

        def record():
            nonlocal attempts
            attempts += 1
            if attempts in fail_on:
                raise RuntimeError("unload counter unavailable")

        monkeypatch.setattr(wrapper.models_unload_counter, "inc", record)
        await wrapper.load_model("first")
        await wrapper.load_model("second")
        assert closed == ["first"]
        await wrapper.shutdown()
        assert closed == ["first", "second"]
        assert attempts == 2

    async def test_preload_while_constructor_waits(self):
        started = threading.Event()

        @serve.multiplexed
        async def load(model_id):
            return model_id

        async def prewarm():
            started.set()
            return await load("cold")

        pool = concurrent.futures.ThreadPoolExecutor(1)
        work = pool.submit(asyncio.run, prewarm())
        try:
            assert started.wait(5)
            # A synchronous deployment constructor runs on the replica loop.
            assert work.result(timeout=2) == "cold"
        finally:
            await asyncio.wrap_future(work)
            pool.shutdown()

    async def test_loader_preserves_caller_exception(self):
        dependency = concurrent.futures.Future()
        dependency.cancel()

        @serve.multiplexed
        async def load(model_id):
            return dependency.result()

        async def request():
            with pytest.raises(concurrent.futures.CancelledError):
                await load("cold")

        await asyncio.to_thread(asyncio.run, request())

    async def test_closed_waiter_loop_yields_to_next_request(self):
        started, release = asyncio.Event(), asyncio.Event()
        loads = []

        async def load(model_id):
            loads.append(model_id)
            started.set()
            await release.wait()
            return object()

        wrapper = _ModelMultiplexWrapper(load, None, 2)
        first = asyncio.create_task(wrapper.load_model("shared"))
        await started.wait()
        abandoned = wrapper.load_model("abandoned")

        def close_loop_with_waiter():
            async def enqueue():
                # Suspend the real request at its first await. Keep its coroutine
                # so the test can finalize it explicitly after closing the loop.
                waiter = abandoned.send(None)
                assert waiter.get_loop() is asyncio.get_running_loop()
                assert not waiter.done()

            loop = asyncio.new_event_loop()
            try:
                loop.run_until_complete(enqueue())
            finally:
                loop.close()

        await asyncio.to_thread(close_loop_with_waiter)
        following = asyncio.create_task(wrapper.load_model("shared"))
        try:
            await asyncio.sleep(0)  # Queue C behind B before A finishes.
            assert wrapper._model_load_tasks == {"shared": 2, "abandoned": 1}
            release.set()
            a, c = await asyncio.wait_for(asyncio.gather(first, following), timeout=5)
            assert a is c
            assert loads == ["shared"]
            assert not wrapper._cache_turns
            assert not wrapper._model_load_tasks
            assert wrapper._get_loading_and_loaded_model_ids() == ["shared"]
        finally:
            release.set()
            abandoned.close()
            following.cancel()
            await asyncio.gather(first, following, return_exceptions=True)

    async def test_cancelled_waiter_yields_to_next_loop(self):
        owner = asyncio.get_running_loop()
        started = asyncio.Event()
        release = asyncio.Event()
        loaded = []

        @serve.multiplexed
        async def load(model_id):
            if model_id == "first":
                started.set()
                await release.wait()
            loaded.append(model_id)
            return model_id

        async def wait_for_first():
            cancelled = asyncio.create_task(load("cancelled"))
            following = asyncio.create_task(load("following"))
            await asyncio.sleep(0)
            cancelled.cancel()
            try:
                with pytest.raises(asyncio.CancelledError):
                    await cancelled
            finally:
                owner.call_soon_threadsafe(release.set)
            return await following

        first = asyncio.create_task(load("first"))
        await started.wait()
        assert await asyncio.to_thread(asyncio.run, wait_for_first()) == "following"
        assert await first == "first"
        assert loaded == ["first", "following"]


def test_request_routing_info(serve_instance):
    """Test RequestRoutingInfo is passed to the controller & router"""

    @serve.deployment
    class MyModel:
        @serve.multiplexed(max_num_models_per_replica=2)
        async def get_model(self, model_id: str):
            return

        async def __call__(self, model_id: str):
            _ = await self.get_model(model_id)
            return _get_internal_replica_context().replica_id

    handle = serve.run(MyModel.bind())
    replica_id = handle.remote("model1").result()

    def check_replica_information(
        model_ids: List[str],
    ):
        if not handle.is_initialized:
            handle._init()

        request_router = _get_request_router(handle)
        for replica in request_router.curr_replicas.values():
            if (
                replica.replica_id != replica_id
                or model_ids != replica.multiplexed_model_ids
            ):
                return False

        return True

    wait_for_condition(
        check_replica_information,
        model_ids={
            "model1",
        },
    )

    handle.remote("model2").result()
    wait_for_condition(
        check_replica_information,
        model_ids={
            "model1",
            "model2",
        },
    )

    # LRU remove the model1
    handle.remote("model3").result()
    wait_for_condition(
        check_replica_information,
        model_ids={
            "model2",
            "model3",
        },
    )


def check_model_id_in_replicas(handle: DeploymentHandle, model_id: str) -> bool:
    if not handle.is_initialized:
        handle._init()

    request_router = _get_request_router(handle)
    replica_to_model_ids = {
        tag: replica.multiplexed_model_ids
        for tag, replica in request_router.curr_replicas.items()
    }
    msg = (
        f"Model ID '{model_id}' not found in replica_to_model_ids: "
        f"{replica_to_model_ids}"
    )
    assert any(model_id in rep for rep in replica_to_model_ids.values()), msg
    return True


def test_multiplexed_e2e(serve_instance):
    """Test multiplexed function end to end"""

    @serve.deployment(num_replicas=2)
    class Model:
        @serve.multiplexed(max_num_models_per_replica=1)
        async def get_model(self, tag):
            return tag

        async def __call__(self, request):
            tag = serve.get_multiplexed_model_id()
            await self.get_model(tag)
            # return pid to check if the same model is used
            return os.getpid()

    model_id = "1"
    handle = serve.run(Model.bind())
    headers = {SERVE_MULTIPLEXED_MODEL_ID: model_id}
    resp = httpx.get("http://localhost:8000", headers=headers)
    initial_pid = resp.json()

    wait_for_condition(check_model_id_in_replicas, handle=handle, model_id=model_id)

    # Check that the same replica is used repeatedly for the same model_id.
    for _ in range(10):
        resp = httpx.get("http://localhost:8000", headers=headers)
        assert resp.json() == initial_pid

    for _ in range(10):
        assert (
            handle.options(multiplexed_model_id="1").remote("blabla").result()
            == initial_pid
        )


def test_multiplexed_lru_policy(serve_instance):
    """Test multiplexed function LRU policy"""

    @serve.deployment
    class Model:
        @serve.multiplexed(max_num_models_per_replica=2)
        async def get_model(self, tag):
            return tag

        async def __call__(self, request):
            tag = serve.get_multiplexed_model_id()
            await self.get_model(tag)
            # return pid to check if the same model is used
            return os.getpid()

    handle = serve.run(Model.bind())
    headers = {SERVE_MULTIPLEXED_MODEL_ID: "1"}
    httpx.get("http://localhost:8000", headers=headers)
    headers = {SERVE_MULTIPLEXED_MODEL_ID: "2"}
    httpx.get("http://localhost:8000", headers=headers)
    # Make sure model2 will be evicted
    headers = {SERVE_MULTIPLEXED_MODEL_ID: "1"}
    httpx.get("http://localhost:8000", headers=headers)
    headers = {SERVE_MULTIPLEXED_MODEL_ID: "3"}
    httpx.get("http://localhost:8000", headers=headers)

    wait_for_condition(
        (
            lambda: check_model_id_in_replicas(handle, "1")
            and check_model_id_in_replicas(handle, "3")
        )
    )


def test_multiplexed_multiple_replicas(serve_instance):
    """Test multiplexed traffic can be sent to multiple replicas"""
    signal = SignalActor.remote()

    @serve.deployment(num_replicas=2, max_ongoing_requests=1)
    class Model:
        @serve.multiplexed(max_num_models_per_replica=2)
        async def get_model(self, tag):
            return tag

        async def __call__(self):
            tag = serve.get_multiplexed_model_id()
            await self.get_model(tag)
            await signal.wait.remote()
            # return pid to check if the same model is used
            return os.getpid()

    handle = serve.run(Model.bind()).options(multiplexed_model_id="1")

    # Each request should go to different replicas.
    pid1_ref = handle.remote()
    pid2_ref = handle.remote()
    wait_for_condition(lambda: ray.get(signal.cur_num_waiters.remote()) == 2)

    # Unblock both requests to finish.
    ray.get(signal.send.remote())
    assert pid1_ref.result() != pid2_ref.result()

    wait_for_condition(check_model_id_in_replicas, handle=handle, model_id="1")


def test_setting_model_id_on_handle_does_not_set_it_locally(serve_instance):
    """
    Verify that `.options(multiplexed_model_id="foo")` on a ServeHandle sets it in the
    downstream but does not update the model ID in the caller.
    """

    @serve.deployment
    class Downstream:
        def __call__(self):
            return serve.get_multiplexed_model_id()

    @serve.deployment
    class Upstream:
        def __init__(self, downstream: DeploymentHandle):
            self._h = downstream

        async def __call__(self):
            model_id_before = serve.get_multiplexed_model_id()

            # Make a call with another model ID, verify it's set properly.
            other_model_id = await self._h.options(multiplexed_model_id="bar").remote()
            assert other_model_id == "bar"

            # Model ID shouldn't change after the handle call.
            model_id_after = serve.get_multiplexed_model_id()
            assert model_id_before == model_id_after

            return model_id_before

    handle = serve.run(Upstream.bind(Downstream.bind()))
    assert handle.options(multiplexed_model_id="foo").remote().result() == "foo"


def test_replica_upgrade_to_cleanup_resource(serve_instance):
    """When replica is upgraded, we need to make sure model resources are released."""

    @serve.deployment
    class Recorder:
        def __init__(self):
            self.call_record = set()

        def add(self, model_id):
            self.call_record.add(model_id)

        def get_call_record(self):
            return self.call_record

    record_handle = serve.run(
        Recorder.bind(), name="recorder", route_prefix="/recorder"
    )

    class MyModel:
        def __init__(self, model_id, record_handle):
            self.model_id = model_id
            self.record_handle = record_handle

        async def __del__(self):
            await self.record_handle.add.remote(self.model_id)

        def __eq__(self, model):
            return model.model_id == self.model_id

    @serve.deployment(num_replicas=1)
    class Model:
        def __init__(self, record_handle):
            self.record_handle = record_handle

        @serve.multiplexed(max_num_models_per_replica=1)
        async def get_model(self, tag):
            return MyModel(tag, self.record_handle)

        async def __call__(self, request):
            tag = serve.get_multiplexed_model_id()
            await self.get_model(tag)
            # return pid to check if the same model is used
            return os.getpid()

    serve.run(Model.bind(record_handle))

    model_id = "1"
    headers = {"serve_multiplexed_model_id": model_id}
    httpx.get("http://localhost:8000", headers=headers)
    assert record_handle.get_call_record.remote().result() == set()
    serve.run(Model.bind(record_handle))
    assert record_handle.get_call_record.remote().result() == {"1"}


def test_multiplexed_with_batching_splits_by_model_id(serve_instance):
    """Test that batching with multiplexing splits batches by model ID.

    When using model multiplexing with batching, requests for different models
    may end up on the same replica. This test verifies that such requests are
    processed in separate batches, ensuring each batch only contains requests
    for the same model.
    """

    @serve.deployment(num_replicas=1, max_ongoing_requests=20)
    class BatchedMultiplexModel:
        def __init__(self):
            self.batch_info = []

        @serve.multiplexed(max_num_models_per_replica=3)
        async def get_model(self, model_id: str):
            return model_id

        @serve.batch(max_batch_size=10, batch_wait_timeout_s=1.0)
        async def batched_predict(self, inputs: List[str]):
            # Get the model ID from the request context
            model_id = serve.get_multiplexed_model_id()

            # Record the batch info for verification
            batch_size = len(inputs)
            self.batch_info.append(
                {
                    "model_id": model_id,
                    "batch_size": batch_size,
                    "inputs": inputs,
                }
            )

            # Load the model (would fail if different model_ids were in same batch)
            model = await self.get_model(model_id)

            # Return results
            return [f"{model}:{inp}" for inp in inputs]

        async def __call__(self, request):
            return await self.batched_predict(request)

        def get_batch_info(self):
            return self.batch_info

    handle = serve.run(BatchedMultiplexModel.bind())

    # Send concurrent requests with different model IDs
    # If batching doesn't split by model_id, requests for different models
    # would end up in the same batch, which would be incorrect.
    refs = []
    for i in range(6):
        # Alternate between model_a and model_b
        model_id = "model_a" if i % 2 == 0 else "model_b"
        refs.append(handle.options(multiplexed_model_id=model_id).remote(f"input_{i}"))

    # Wait for all results
    results = [ref.result() for ref in refs]

    # Verify results are correct - each result should have the correct model prefix
    for i, result in enumerate(results):
        expected_model = "model_a" if i % 2 == 0 else "model_b"
        assert result.startswith(
            f"{expected_model}:"
        ), f"Expected result to start with '{expected_model}:', got '{result}'"
        assert f"input_{i}" in result

    # Verify batch info - each batch should only contain requests for one model
    batch_info = handle.get_batch_info.remote().result()
    for batch in batch_info:
        # Each batch should have a non-empty model_id
        # (all requests in batch have the same model_id)
        assert batch["model_id"] in [
            "model_a",
            "model_b",
        ], f"Unexpected model_id in batch: {batch['model_id']}"
        # Batch size should be > 0
        assert batch["batch_size"] == 3

    # Verify total requests processed equals what we sent
    total_processed = sum(b["batch_size"] for b in batch_info)
    assert total_processed == 6, f"Expected 6 requests processed, got {total_processed}"
    assert len(batch_info) == 2


def test_multiplexed_with_batching_same_model_batches_together(serve_instance):
    """Test that requests for the same model are batched together.

    This test verifies that when multiple requests for the same model arrive,
    they are correctly batched together (the split-by-model-id logic doesn't
    prevent normal batching behavior).
    """
    signal = SignalActor.remote()

    @serve.deployment(num_replicas=1, max_ongoing_requests=20)
    class BatchedModel:
        def __init__(self):
            self.batch_sizes = []

        @serve.batch(max_batch_size=10, batch_wait_timeout_s=1.0)
        async def batched_predict(self, inputs: List[str]):
            model_id = serve.get_multiplexed_model_id()
            self.batch_sizes.append((model_id, len(inputs)))
            await signal.wait.remote()
            return [f"{model_id}:{inp}" for inp in inputs]

        async def __call__(self, request):
            return await self.batched_predict(request)

        def get_batch_sizes(self):
            return self.batch_sizes

    handle = serve.run(BatchedModel.bind())

    # Send multiple requests for the same model - they should batch together
    refs = []
    for i in range(5):
        refs.append(
            handle.options(multiplexed_model_id="same_model").remote(f"input_{i}")
        )

    # Wait for the batch to form
    wait_for_condition(lambda: ray.get(signal.cur_num_waiters.remote()) == 1)

    # Unblock processing
    ray.get(signal.send.remote())

    # Wait for results
    results = [ref.result() for ref in refs]
    assert len(results) == 5

    # Check batch sizes - all requests should have been in one batch
    batch_sizes = handle.get_batch_sizes.remote().result()
    total_in_batches = sum(size for _, size in batch_sizes)
    assert total_in_batches == 5

    # All batches should be for the same model
    for model_id, _ in batch_sizes:
        assert model_id == "same_model"

    assert len(batch_sizes) == 1


def test_multiplexed_batching_concurrent_subbatches_context_isolation(serve_instance):
    # Two signals for two-phase synchronization
    signal_barrier = SignalActor.remote()

    @serve.deployment(num_replicas=1, max_ongoing_requests=100)
    class ConcurrentBatchedModel:
        def __init__(self):
            self.model_id_readings = []

        @serve.multiplexed(max_num_models_per_replica=5)
        async def get_model(self, model_id: str):
            return model_id

        @serve.batch(max_batch_size=10, batch_wait_timeout_s=1.0)
        async def batched_predict(self, inputs: List[str]):
            # Phase 1: Wait at the barrier.
            await signal_barrier.wait.remote()

            # Phase 2: NOW read the model_id.
            model_id_read = serve.get_multiplexed_model_id()

            # Record for verification
            self.model_id_readings.append(
                {
                    "model_id": model_id_read,
                    "batch_size": len(inputs),
                    "inputs": inputs,
                }
            )

            return [f"{model_id_read}:{inp}" for inp in inputs]

        async def __call__(self, request):
            return await self.batched_predict(request)

        def get_model_id_readings(self):
            return self.model_id_readings

    handle = serve.run(ConcurrentBatchedModel.bind())

    # Send concurrent requests with different model IDs.
    # These will be split into separate sub-batches and processed concurrently.
    refs = []
    model_ids = ["model_a", "model_b", "model_c"]
    requests_per_model = 3

    for model_id in model_ids:
        for i in range(requests_per_model):
            refs.append(
                handle.options(multiplexed_model_id=model_id).remote(
                    f"{model_id}_input_{i}"
                )
            )

    # Wait for all sub-batches to be at the barrier
    wait_for_condition(
        lambda: ray.get(signal_barrier.cur_num_waiters.remote()) == len(model_ids)
    )

    # Release all sub-batches to read their model_id
    ray.get(signal_barrier.send.remote())

    # Collect results
    results = [ref.result() for ref in refs]

    # Verify each result has the correct model prefix
    # With the bug, all results might have the same (wrong) model prefix
    for i, result in enumerate(results):
        expected_model = model_ids[i // requests_per_model]
        assert result.startswith(f"{expected_model}:"), (
            f"Expected result to start with '{expected_model}:', got '{result}'. "
            "This indicates context isolation failure - a sub-batch read another "
            "sub-batch's model_id because they share the same context."
        )

    # Verify model ID readings
    readings = handle.get_model_id_readings.remote().result()

    # Count how many different model_ids were read
    read_model_ids = {r["model_id"] for r in readings}

    # With the bug: all sub-batches read the same model_id (only 1 unique)
    # With the fix: each sub-batch reads its own model_id (3 unique)
    assert len(read_model_ids) == len(model_ids), (
        f"Expected {len(model_ids)} different model_ids to be read, but got "
        f"{len(read_model_ids)}: {read_model_ids}. "
        f"This indicates context isolation failure - multiple sub-batches "
        f"read the same model_id because they share context. "
        f"Full readings: {readings}"
    )


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-s", __file__]))
