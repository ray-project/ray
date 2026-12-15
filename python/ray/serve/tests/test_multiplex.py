import asyncio
import contextvars
import gc
import os
import weakref
from collections import Counter
from typing import List
from unittest.mock import Mock, call

import httpx
import pytest
import pytest_asyncio

import ray
from ray import serve
from ray._common.test_utils import SignalActor, wait_for_condition
from ray._common.utils import get_or_create_event_loop
from ray.serve import metrics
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


@pytest.fixture
def routing_client(monkeypatch):
    client = Mock()
    monkeypatch.setattr("ray.serve.multiplex._get_global_client", lambda: client)
    monkeypatch.setattr(
        "ray.serve.multiplex._get_internal_replica_context", lambda: Mock()
    )
    monkeypatch.setattr(
        "ray.serve.multiplex.PUSH_MULTIPLEXED_MODEL_IDS_INTERVAL_S", 0.01
    )
    return client


@pytest_asyncio.fixture
async def advance_clock(monkeypatch):
    # Exercise the one-off retries before the next periodic gauge export.
    monkeypatch.setattr(
        "ray.serve.multiplex.Config", Mock(metrics_report_interval_ms=lambda: 60_000)
    )
    loop = asyncio.get_running_loop()
    now = loop.time()
    monkeypatch.setattr(loop, "time", lambda: now)

    async def advance(seconds):
        nonlocal now
        now += seconds
        done = loop.create_future()
        loop.call_later(0, done.set_result, None)
        await done

    return advance


@pytest.mark.asyncio
class TestMultiplexWrapper:
    async def test_failed_to_get_replica_context(self):
        async def model_load_func(model_id: str):
            return model_id

        with pytest.raises(RuntimeError, match="can only be used within a deployment"):
            _ModelMultiplexWrapper(model_load_func, None, max_num_models_per_replica=2)

    async def test_idle_models_do_not_refresh_gauges_on_routing_interval(
        self, routing_client, advance_clock
    ):
        async def load(model_id):
            return model_id

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=2)
        gauge = Mock()
        mux.registered_model_gauge = gauge
        try:
            await mux.load_model("a")
            await mux.load_model("b")
            await advance_clock(0.1)
            await mux.load_model("a")  # Cache hit.
            pushes = routing_client.record_request_routing_info.call_args_list
            assert len(pushes) == 1
            assert set(pushes[0].args[0].multiplexed_model_ids) == {"a", "b"}
            assert gauge.set.call_args_list == [
                call(1, tags={"model_id": "a"}),
                call(1, tags={"model_id": "b"}),
            ]
            assert mux._pending_push is None
            assert mux._gauge_retry is None

            gauge.set.reset_mock()
            await advance_clock(60)
            gauge.set.assert_has_calls(
                [call(1, tags={"model_id": key}) for key in ("a", "b")],
                any_order=True,
            )
            assert gauge.set.call_count == 2
            assert routing_client.record_request_routing_info.call_count == 1
        finally:
            await mux.shutdown()

    @pytest.mark.parametrize("failed", ["count", "registered", "evicted"])
    async def test_only_failed_gauge_retried_while_idle(
        self, routing_client, advance_clock, failed
    ):
        async def load(model_id):
            return model_id

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=2)
        count, registered = Mock(), Mock()
        try:
            await mux.load_model("a")
            await mux.load_model("b")
            await advance_clock(1)
            mux.num_models_gauge.set = count
            mux.registered_model_gauge.set = registered
            error = RuntimeError("one failed gauge write")
            mux.models_load_counter.inc = Mock(side_effect=RuntimeError)
            mux.model_load_latency_ms.observe = Mock(side_effect=RuntimeError)
            if failed == "count":
                count.side_effect = [None, error, None]
            elif failed == "registered":
                registered.side_effect = [None, error, None]
            else:
                registered.side_effect = [error, None, None]

            assert await mux.load_model("c") == "c"
            await advance_clock(1)
            await advance_clock(10)

            counts = [call(1), call(2)]
            removed = call(0, tags={"model_id": "a"})
            added = call(1, tags={"model_id": "c"})
            registrations = [removed, added]
            if failed == "count":
                counts.append(call(2))
            else:
                registrations.append(added if failed == "registered" else removed)
            assert count.call_args_list == counts
            assert registered.call_args_list == registrations
            mux.models_load_counter.inc.assert_called_once_with()
            mux.model_load_latency_ms.observe.assert_called_once()
            assert routing_client.record_request_routing_info.call_count == 2
        finally:
            count.side_effect = registered.side_effect = None
            await mux.shutdown()

    async def test_successful_eviction_supersedes_failed_gauge(
        self, routing_client, advance_clock
    ):
        async def load(model_id):
            return model_id

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=1)
        registered = Mock(side_effect=[RuntimeError("write failed"), None, None])
        mux.registered_model_gauge.set = registered
        try:
            await mux.load_model("a")
            await mux.load_model("b")
            assert mux._gauge_retry is None
            await advance_clock(10)
            assert registered.call_args_list == [
                call(1, tags={"model_id": "a"}),
                call(0, tags={"model_id": "a"}),
                call(1, tags={"model_id": "b"}),
            ]
        finally:
            registered.side_effect = None
            await mux.shutdown()

    async def test_persistent_gauge_failure_uses_latest_values_and_stops(
        self, routing_client, advance_clock
    ):
        async def load(model_id):
            return model_id

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=1)
        registered = Mock(side_effect=RuntimeError("metric unavailable"))
        mux.registered_model_gauge.set = registered
        try:
            await mux.load_model("a")
            await mux.load_model("b")
            registered.reset_mock()
            await advance_clock(10)
            registered.assert_has_calls(
                [call(0, tags={"model_id": "a"}), call(1, tags={"model_id": "b"})],
                any_order=True,
            )
            await advance_clock(10)
            assert registered.call_count == 2

            await advance_clock(40)  # The normal export refreshes resident b.
            assert registered.call_args_list[-1] == call(1, tags={"model_id": "b"})
            await advance_clock(1)
            assert registered.call_count == 3

            await mux.load_model("c")
        finally:
            await mux.shutdown()
        registered.reset_mock()
        await advance_clock(61)
        registered.assert_not_called()

    async def test_gauge_refresh_releases_unused_multiplexer(
        self, routing_client, advance_clock
    ):
        class Model:
            pass

        class Loader:
            @serve.multiplexed
            async def load(self, model_id):
                return Model()

        loader = Loader()
        request_helper = contextvars.ContextVar("request_helper")
        token = request_helper.set(loader)
        try:
            model = await loader.load("a")
        finally:
            request_helper.reset(token)
        model_ref = weakref.ref(model)
        loader_ref = weakref.ref(loader)
        del model, loader
        await advance_clock(0)  # Finish the initial routing update.
        gc.collect()
        assert loader_ref() is None
        assert model_ref() is None
        await advance_clock(60)

    async def test_push_immediately_after_idle_and_coalesce_burst(
        self, routing_client, monkeypatch, advance_clock
    ):
        monkeypatch.setattr(
            "ray.serve.multiplex.PUSH_MULTIPLEXED_MODEL_IDS_INTERVAL_S", 0.1
        )

        async def load(model_id):
            return model_id

        snapshots = []
        routing_client.record_request_routing_info.side_effect = (
            lambda info: snapshots.append(set(info.multiplexed_model_ids))
        )
        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=2)
        try:
            await mux.load_model("a")
            await advance_clock(0)
            assert snapshots == [{"a"}]

            await advance_clock(0.03)
            await mux.load_model("b")
            await advance_clock(0.05)
            await mux.load_model("c")
            await advance_clock(0)
            assert snapshots == [{"a"}]

            # The first push set the deadline. Loading c must not postpone it.
            await advance_clock(0.021)
            assert snapshots == [{"a"}, {"b", "c"}]

            await advance_clock(1)
            await mux.load_model("d")
            await advance_clock(0)
            assert snapshots == [{"a"}, {"b", "c"}, {"c", "d"}]
        finally:
            await mux.shutdown()

    async def test_retry_push(self, routing_client):
        delivered = asyncio.Event()

        def record(info):
            if routing_client.record_request_routing_info.call_count == 1:
                raise RuntimeError("controller unavailable")
            assert info.multiplexed_model_ids == ["a"]
            delivered.set()

        routing_client.record_request_routing_info.side_effect = record
        mux = _ModelMultiplexWrapper(None, None, max_num_models_per_replica=1)
        mux.models["a"] = "a"
        mux._schedule_model_ids_push()
        await asyncio.wait_for(delivered.wait(), timeout=3)
        assert mux._pending_push is None
        await mux.shutdown()

    async def test_cancel_duplicate_load(self, routing_client):
        updates = asyncio.Queue()
        release = asyncio.Event()
        routing_client.record_request_routing_info.side_effect = (
            lambda info: updates.put_nowait(info.multiplexed_model_ids)
        )

        async def load(model_id):
            await release.wait()
            return model_id

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=1)
        first = asyncio.create_task(mux.load_model("a"))
        assert await asyncio.wait_for(updates.get(), timeout=3) == ["a"]
        second = asyncio.create_task(mux.load_model("a"))
        await asyncio.sleep(0)  # Let the second request join the first.
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert mux._get_loading_and_loaded_model_ids() == ["a"]
        release.set()
        assert await second == "a"
        await mux.shutdown()
        assert mux._pending_push is None

    async def test_collect_model_ids(self, routing_client):
        multiplexer = _ModelMultiplexWrapper(None, None, max_num_models_per_replica=1)
        multiplexer.models = {"1": "1", "2": "2"}
        assert sorted(multiplexer._get_loading_and_loaded_model_ids()) == ["1", "2"]
        multiplexer._model_load_tasks["3"] += 1
        assert sorted(multiplexer._get_loading_and_loaded_model_ids()) == [
            "1",
            "2",
            "3",
        ]

    async def test_routing_includes_model_finishing_during_snapshot(
        self, routing_client
    ):
        mux = _ModelMultiplexWrapper(None, None, max_num_models_per_replica=2)

        class PendingLoads(Counter):
            def __iter__(self):
                # Simulate B finishing just before the reporter reads pending IDs.
                mux.models["B"] = "B"
                del self["B"]
                return super().__iter__()

        try:
            mux.models["A"] = "A"
            mux._model_load_tasks = PendingLoads({"B": 1})
            mux._push_model_ids_info()
            info = routing_client.record_request_routing_info.call_args.args[0]
            assert set(mux.models) == {"A", "B"}
            assert set(info.multiplexed_model_ids) == {"A", "B"}
        finally:
            await mux.shutdown()

    async def test_multiplex_wrapper(self, start_serve_with_context):
        """Test multiplex wrapper with LRU caching."""

        async def model_load_func(model_id: str):
            return model_id

        multiplexer = _ModelMultiplexWrapper(
            model_load_func, None, max_num_models_per_replica=2
        )

        # Load model1
        await multiplexer.load_model("1")
        assert multiplexer.models == {"1": "1"}

        # Load model2
        await multiplexer.load_model("2")
        assert multiplexer.models == {"1": "1", "2": "2"}

        # Load model3, model1 should be unloaded
        await multiplexer.load_model("3")
        assert multiplexer.models == {"2": "2", "3": "3"}

        # reload model2, model2 should be moved to the end of the LRU cache
        await multiplexer.load_model("2")
        assert multiplexer.models == {"3": "3", "2": "2"}

        # Load model4, model3 should be unloaded
        await multiplexer.load_model("4")
        assert multiplexer.models == {"2": "2", "4": "4"}
        await multiplexer.shutdown()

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

    async def test_metric_errors_do_not_interrupt_model_lifecycle(
        self, routing_client, monkeypatch
    ):
        released = []

        class Resource:
            def __init__(self, model_id):
                self.model_id = model_id

            def __del__(self):
                released.append(self.model_id)

        # Keep references so only explicit cleanup can satisfy the assertions.
        resources = {key: Resource(key) for key in ("first", "second")}

        async def load(model_id):
            return resources[model_id]

        def fail_to_record(*args, **kwargs):
            raise RuntimeError("metric unavailable")

        for cls, method in (
            (metrics.Gauge, "set"),
            (metrics.Counter, "inc"),
            (metrics.Histogram, "observe"),
        ):
            monkeypatch.setattr(cls, method, fail_to_record)

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=1)
        assert await mux.load_model("first") is resources["first"]
        assert await mux.load_model("first") is resources["first"]
        assert await mux.load_model("second") is resources["second"]
        assert released == ["first"]
        await mux.shutdown()
        assert released == ["first", "second"]
        assert not mux.models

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
        await multiplexer.load_model("1")
        assert multiplexer.models == {"1": MyModel("1")}
        with pytest.raises(Exception, match="1 is dead"):
            await multiplexer.load_model("2")

    async def test_push_model_ids_info_after_unload_model(self, routing_client):
        # A slow replacement should be advertised before it is ready. If it
        # fails, remove it from routing even when there are no further loads.
        updates = asyncio.Queue()
        release = asyncio.Event()
        routing_client.record_request_routing_info.side_effect = (
            lambda info: updates.put_nowait(set(info.multiplexed_model_ids))
        )

        async def load(model_id):
            if model_id == "1":
                return model_id
            await release.wait()
            raise ValueError("load failed")

        mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=1)
        await mux.load_model("1")
        assert await asyncio.wait_for(updates.get(), timeout=3) == {"1"}
        loading = asyncio.create_task(mux.load_model("2"))
        assert await asyncio.wait_for(updates.get(), timeout=3) == {"2"}
        assert not mux.models
        release.set()
        with pytest.raises(ValueError, match="load failed"):
            await loading
        assert await asyncio.wait_for(updates.get(), timeout=3) == set()
        await mux.shutdown()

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

        loop = get_or_create_event_loop()
        tasks = [
            loop.create_task(multiplexer.load_model("1")),
            loop.create_task(multiplexer.load_model("2")),
            loop.create_task(multiplexer.load_model("3")),
        ]
        await asyncio.sleep(1)
        assert len(multiplexer.models) == 0
        assert len(multiplexer._model_load_tasks) == len(tasks)
        signal.send.remote()
        done, _ = await asyncio.wait(tasks, timeout=1)
        assert len(done) == len(tasks)
        assert len(multiplexer.models) == 1
        assert "3" in multiplexer.models
        assert len(multiplexer._model_load_tasks) == 0
        await multiplexer.shutdown()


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
                await multiplexer.shutdown()


def test_request_routing_info(serve_instance):
    """Test RequestRoutingInfo is passed to the controller & router"""

    @serve.deployment
    class MyModel:
        @serve.multiplexed(max_num_models_per_replica=2)
        async def get_model(self, model_id: str):
            return

        async def __call__(self):
            await self.get_model(serve.get_multiplexed_model_id())
            return _get_internal_replica_context().replica_id

    handle = serve.run(MyModel.bind())
    # A non-ASCII metric tag must not prevent the first request or routing update.
    first_model_id = "번역"
    replica_id = handle.options(multiplexed_model_id=first_model_id).remote().result()

    def check_replica_information(model_ids):
        if not handle.is_initialized:
            handle._init()

        replicas = _get_request_router(handle).curr_replicas
        return (
            set(replicas) == {replica_id}
            and replicas[replica_id].multiplexed_model_ids == model_ids
        )

    wait_for_condition(
        check_replica_information,
        model_ids={first_model_id},
    )

    handle.options(multiplexed_model_id="model2").remote().result()
    wait_for_condition(
        check_replica_information,
        model_ids={first_model_id, "model2"},
    )

    # Evict the first model.
    handle.options(multiplexed_model_id="model3").remote().result()
    wait_for_condition(
        check_replica_information,
        model_ids={
            "model2",
            "model3",
        },
    )


def test_request_routing_after_temporary_loop_closes(serve_instance):
    @serve.deployment
    class Model:
        @serve.multiplexed(max_num_models_per_replica=3)
        async def get_model(self, model_id):
            return model_id

        async def load_on_temporary_loop(self):
            async def load_pair():
                await self.get_model("A")
                # Let the first update run, then load B in the same 100 ms window.
                await asyncio.sleep(0.005)
                return await self.get_model("B")

            return await asyncio.to_thread(asyncio.run, load_pair())

        async def load_on_replica_loop(self):
            return await self.get_model("C")

    handle = serve.run(Model.bind(), route_prefix=None)
    assert handle.load_on_temporary_loop.remote().result() == "B"

    def router_has(expected):
        replicas = _get_request_router(handle).curr_replicas.values()
        return any(r.multiplexed_model_ids == expected for r in replicas)

    wait_for_condition(lambda: router_has({"A", "B"}), timeout=5)
    assert handle.load_on_replica_loop.remote().result() == "C"
    wait_for_condition(lambda: router_has({"A", "B", "C"}), timeout=5)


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


@pytest.mark.asyncio
async def test_first_request_with_unicode_model_id(routing_client):
    async def load(model_id):
        return model_id

    mux = _ModelMultiplexWrapper(load, None, max_num_models_per_replica=1)
    try:
        assert await mux.load_model("번역") == "번역"
        assert await mux.load_model("replacement") == "replacement"
    finally:
        await mux.shutdown()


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
