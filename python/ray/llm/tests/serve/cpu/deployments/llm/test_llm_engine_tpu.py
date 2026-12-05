import asyncio
import copy
import logging
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import ray
from ray import serve
from ray.llm._internal.serve.core.configs import accelerators as accelerators_mod
from ray.llm._internal.serve.core.configs.accelerators import (
    CPUAccelerator,
    CPUConfig,
    GPUAccelerator,
    GPUConfig,
    TPUAccelerator,
    TPUConfig,
    prepare_tpu_bundles_and_label_selector,
)
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm._internal.serve.utils.node_initialization_utils import initialize_node
from ray.llm.tests.serve.mocks.mock_vllm_engine import PGCreationMockEngine
from ray.serve._private.config import ReplicaConfig
from ray.serve.llm import LLMConfig, ModelLoadingConfig
from ray.serve.schema import DeploymentSchema
from ray.util.placement_group import PlacementGroup, placement_group_table


def test_tpu_slice_placement_group_creation_default_resources(ray_tpu_cluster):
    """
    Verifies that requesting a multi-host TPU topology correctly intercepts
    standard PG creation and returns a PACK SlicePlacementGroup.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        engine_kwargs={"tensor_parallel_size": 16},
    )

    engine_config = llm_config.get_engine_config()

    pg = None
    try:
        pg = engine_config.get_or_create_pg()

        assert isinstance(pg, PlacementGroup)

        pg_table = placement_group_table(pg)
        assert pg_table["strategy"] == "PACK"

        # 4x4 v6e = 16 chips. We default to 4 TPU chips per bundle (per-host).
        assert len(pg_table["bundles"]) == 4
        for bundle in pg_table["bundles"].values():
            assert "TPU" in bundle
            assert bundle["TPU"] == 4.0
    finally:
        # Let the backend tear down its own resources if it has any
        engine_config.accelerator.shutdown()
        if pg is not None:
            try:
                ray.util.remove_placement_group(pg)
            except Exception:
                pass


def test_tpu_slice_placement_group_creation_host_resources(
    ray_tpu_cluster, caplog, monkeypatch
):
    """
    Verifies that explicitly providing host-level bundles via
    placement_group_config configures 4 host bundles and warns when ignoring a
    custom placement strategy on the SlicePlacementGroup path.
    """
    monkeypatch.setattr(logging.getLogger("ray"), "propagate", True)
    monkeypatch.setattr(logging.getLogger("ray.serve"), "propagate", True)
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        placement_group_config={
            "strategy": "STRICT_SPREAD",
            "bundles": [{"TPU": 4}] * 4,
        },
    )

    engine_config = llm_config.get_engine_config()

    pg = None
    try:
        with caplog.at_level(logging.WARNING):
            pg = engine_config.get_or_create_pg()

        assert isinstance(pg, PlacementGroup)
        assert "Ignoring placement group strategy 'STRICT_SPREAD'" in caplog.text

        pg_table = placement_group_table(pg)
        assert pg_table["strategy"] == "PACK"
        assert len(pg_table["bundles"]) == 4
        for bundle in pg_table["bundles"].values():
            assert "TPU" in bundle
            assert bundle["TPU"] == 4
    finally:
        # Let the backend tear down its own resources if it has any
        engine_config.accelerator.shutdown()
        if pg is not None:
            try:
                ray.util.remove_placement_group(pg)
            except Exception:
                pass


def test_single_tpu_fallback(ray_tpu_cluster):
    """
    Verifies that requesting a TPU without a topology gracefully
    falls back to standard single-host bundle packing.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
    )

    engine_config = llm_config.get_engine_config()
    pg = engine_config.get_or_create_pg()

    pg_table = placement_group_table(pg)

    # Verify it falls back to the default PACK strategy for 1 GPU/TPU
    assert len(pg_table["bundles"]) == 1
    assert pg_table["strategy"] == "PACK"

    serve_options = LLMServer.get_deployment_options(llm_config)
    assert serve_options["placement_group_bundles"] == [{"CPU": 1, "GPU": 0, "TPU": 1}]
    assert serve_options["placement_group_bundle_label_selector"] == [
        {"ray.io/accelerator-type": "TPU-V6E"}
    ]

    # Let the backend tear down its own resources if it has any
    engine_config.accelerator.shutdown()
    try:
        ray.util.remove_placement_group(pg)
    except Exception:
        pass  # Already cleaned up by the wrapper


def test_tpu_label_selector_merge_and_bundle_extraction(ray_tpu_cluster):
    """Verify multi-bundle selector broadcast/merging and bundle constraint extraction."""
    # Single-element list selector broadcasts across both TPU bundles and merges with pin.
    llm_config_broadcast = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        engine_kwargs={"tensor_parallel_size": 2},
        deployment_config={
            "placement_group_bundle_label_selector": [{"ray.io/market-type": "spot"}]
        },
    )
    broadcast_options = LLMServer.get_deployment_options(llm_config_broadcast)
    assert broadcast_options["placement_group_bundle_label_selector"] == [
        {"ray.io/accelerator-type": "TPU-V6E", "ray.io/market-type": "spot"},
        {"ray.io/accelerator-type": "TPU-V6E", "ray.io/market-type": "spot"},
    ]

    # Single-element tuple selector also broadcasts and retains the TPU generation pin.
    llm_config_tuple_broadcast = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        engine_kwargs={"tensor_parallel_size": 2},
        deployment_config={
            "placement_group_bundle_label_selector": ({"ray.io/market-type": "spot"},)
        },
    )
    tuple_options = LLMServer.get_deployment_options(llm_config_tuple_broadcast)
    assert tuple_options["placement_group_bundle_label_selector"] == [
        {"ray.io/accelerator-type": "TPU-V6E", "ray.io/market-type": "spot"},
        {"ray.io/accelerator-type": "TPU-V6E", "ray.io/market-type": "spot"},
    ]

    # Bundle-level accelerator_type:* constraints are preserved as label selectors when
    # top-level accelerator_type_str is None.
    assert prepare_tpu_bundles_and_label_selector(
        [{"CPU": 1, "TPU": 1, "accelerator_type:TPU-V6E": 0.001}],
        accelerator_type_str=None,
    ) == ([{"CPU": 1, "TPU": 1}], [{"ray.io/accelerator-type": "TPU-V6E"}])


def test_initialize_node_awaits_placement_group_ready(monkeypatch):
    """initialize_node awaits ctx.placement_group.ready() before reading bundles_to_node_id."""
    events = []

    async def _ready():
        events.append("ready")

    fake_pg = SimpleNamespace(ready=_ready)
    fake_ctx = SimpleNamespace(placement_group=fake_pg, runtime_env={})
    fake_engine_cfg = SimpleNamespace(hf_model_id=None)
    fake_llm_cfg = SimpleNamespace(
        get_or_create_callback=lambda: SimpleNamespace(ctx=fake_ctx),
        get_engine_config=lambda: fake_engine_cfg,
    )

    def _fake_pg_table(pg):
        assert pg is fake_pg
        events.append("table")
        return {"bundles_to_node_id": {0: "1" * 56, 1: "2" * 56}}

    async def _remote_result():
        return "/tmp/downloaded-model"

    fake_remote_fn = MagicMock()
    fake_remote_fn.options.return_value = fake_remote_fn
    fake_remote_fn.remote.side_effect = lambda _cfg: _remote_result()

    monkeypatch.setattr(ray.util, "placement_group_table", _fake_pg_table)
    monkeypatch.setattr(ray, "remote", lambda _fn: fake_remote_fn)

    asyncio.run(initialize_node(fake_llm_cfg))

    assert events == ["ready", "table"]
    assert fake_engine_cfg.hf_model_id == "/tmp/downloaded-model"


def test_tpu_slice_placement_group_creation_bundle_per_worker(ray_tpu_cluster):
    """
    Verifies that specifying bundle_per_worker correctly expands to bundles,
    includes the accelerator hint for TPU, and correctly identifies TPU usage.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config={"kind": "tpu", "topology": "4x4"},
        placement_group_config={
            "bundle_per_worker": {"TPU": 1},
        },
        engine_kwargs={
            "tensor_parallel_size": 2,
        },
    )

    engine_config = llm_config.get_engine_config()

    # Validate the accelerator backend was correctly inferred
    assert isinstance(engine_config.accelerator, TPUAccelerator)

    bundles = engine_config.placement_bundles
    assert len(bundles) == 2
    for bundle in bundles:
        assert bundle["TPU"] == 1
        assert "accelerator_type:TPU-V6E" in bundle
        assert bundle["accelerator_type:TPU-V6E"] == 0.001


def test_accelerator_inference_logic():
    """
    Verifies that LLMConfig correctly infers the accelerator config
    when no explicit accelerator_config is provided, and passes it
    correctly to the engine.
    """
    # TPU string correctly infers TPUConfig and TPUAccelerator
    cfg1 = LLMConfig(
        model_loading_config={"model_id": "test"},
        accelerator_type="TPU-V6E",
    )
    assert isinstance(cfg1.accelerator_config, TPUConfig)
    assert isinstance(cfg1.get_engine_config().accelerator, TPUAccelerator)

    # GPU string falls back to GPUConfig and GPUAccelerator
    cfg2 = LLMConfig(
        model_loading_config={"model_id": "test"},
        accelerator_type="A10G",
    )
    assert isinstance(cfg2.accelerator_config, GPUConfig)
    assert isinstance(cfg2.get_engine_config().accelerator, GPUAccelerator)

    # No accelerator hints falls back to GPU by default
    cfg3 = LLMConfig(model_loading_config={"model_id": "test"})
    assert isinstance(cfg3.accelerator_config, GPUConfig)
    assert isinstance(cfg3.get_engine_config().accelerator, GPUAccelerator)

    # Explicit CPU config correctly yields CPUAccelerator
    cfg4 = LLMConfig(
        model_loading_config={"model_id": "test"},
        accelerator_config={"kind": "cpu"},
    )
    assert isinstance(cfg4.accelerator_config, CPUConfig)
    assert isinstance(cfg4.get_engine_config().accelerator, CPUAccelerator)


def test_tpu_slice_placement_group_creation_heterogeneous_tpu_bundles_fail():
    """
    Verifies that a ValueError is raised when heterogeneous TPU bundles are provided.
    """
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))

    with pytest.raises(ValueError, match="Heterogeneous TPU bundles are not supported"):
        accelerator.create_placement_group(
            bundles=[{"TPU": 4}, {"TPU": 2}],
            strategy="PACK",
            name="test-pg",
            accelerator_type_str="TPU-V6E",
        )


def test_tpu_slice_placement_group_creation_cpu_driver_homogeneous_tpu_bundles_pass(
    ray_tpu_cluster,
):
    """
    Verifies that CPU-only driver bundles are ignored and do not trigger an error
    if subsequent TPU bundles are homogeneous.
    """
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))

    pg = accelerator.create_placement_group(
        bundles=[{"CPU": 2}, {"TPU": 4}, {"TPU": 4}],
        strategy="PACK",
        name="test-pg",
        accelerator_type_str="TPU-V6E",
    )

    # Verify valid PG creation
    assert isinstance(pg, PlacementGroup)

    accelerator.shutdown()
    try:
        ray.util.remove_placement_group(pg)
    except Exception:
        pass


def test_tpu_serve_deployment_default_host_level_bundles(ray_tpu_cluster):
    """
    Verifies that a Serve deployment created for a multi-host TPU slice defaults
    to host-level bundles when no placement_group_config is specified.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        engine_kwargs={"tensor_parallel_size": 16},
    )

    app = serve.deployment(LLMServer).bind(llm_config, engine_cls=PGCreationMockEngine)
    serve.run(app)

    pg_table = ray.util.placement_group_table()
    active_pgs = list(
        {k: v for k, v in pg_table.items() if v["state"] == "CREATED"}.values()
    )

    assert len(active_pgs) == 1, "Expected 1 topology-aware PG for the TPU slice"
    worker_pg = active_pgs[0]

    assert worker_pg["strategy"] == "PACK"
    # 4x4 topology = 16 chips. Default is 4 bundles of 4 TPUs (per-host).
    assert len(worker_pg["bundles"]) == 4
    for bundle in worker_pg["bundles"].values():
        assert bundle.get("TPU", 0) == 4
        assert "accelerator_type:TPU-V6E" not in bundle

    serve.shutdown()


def test_tpu_serve_deployment_explicit_host_level_bundles(ray_tpu_cluster):
    """
    Verifies that a user can explicitly request host-level bundles (4 TPUs per bundle)
    for a Serve deployment via placement_group_config.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        placement_group_config={"bundle_per_worker": {"TPU": 4}},
        engine_kwargs={"tensor_parallel_size": 16},
    )

    app = serve.deployment(LLMServer).bind(llm_config, engine_cls=PGCreationMockEngine)
    serve.run(app)

    pg_table = ray.util.placement_group_table()
    active_pgs = list(
        {k: v for k, v in pg_table.items() if v["state"] == "CREATED"}.values()
    )

    assert len(active_pgs) == 1, "Expected 1 topology-aware PG for the TPU slice"
    worker_pg = active_pgs[0]

    assert worker_pg["strategy"] == "PACK"
    # 4x4 topology = 16 chips. With 4 TPUs per bundle, expect exactly 4 bundles.
    assert len(worker_pg["bundles"]) == 4
    for bundle in worker_pg["bundles"].values():
        assert bundle.get("TPU", 0) == 4
        assert "accelerator_type:TPU-V6E" not in bundle

    serve.shutdown()


def test_tpu_serve_deployment_explicit_per_chip_bundles(ray_tpu_cluster):
    """
    Verifies that a user can explicitly request chip-level bundles (1 TPU per bundle)
    for a full multi-host TPU slice via placement_group_config.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        placement_group_config={"bundle_per_worker": {"TPU": 1}},
        engine_kwargs={"tensor_parallel_size": 16},
    )

    app = serve.deployment(LLMServer).bind(llm_config, engine_cls=PGCreationMockEngine)
    serve.run(app)

    pg_table = ray.util.placement_group_table()
    active_pgs = list(
        {k: v for k, v in pg_table.items() if v["state"] == "CREATED"}.values()
    )

    assert len(active_pgs) == 1, "Expected 1 topology-aware PG for the TPU slice"
    worker_pg = active_pgs[0]

    assert worker_pg["strategy"] == "PACK"
    # 4x4 topology = 16 chips. Explicitly requested 16 bundles of 1 TPU.
    assert len(worker_pg["bundles"]) == 16
    for bundle in worker_pg["bundles"].values():
        assert bundle.get("TPU", 0) == 1.0
        assert "accelerator_type:TPU-V6E" not in bundle

    serve.shutdown()


_REPLICA_CONFIG_KEYS = (
    "ray_actor_options",
    "placement_group_bundles",
    "placement_group_strategy",
    "placement_group_bundle_label_selector",
    "max_replicas_per_node",
)


def _validate_serve_deployment_options(
    opts: dict,
    name: str = "test-tpu",
    server_cls=LLMServer,
) -> None:
    """Validate deployment options against DeploymentSchema, ReplicaConfig, and serve.deployment."""
    DeploymentSchema(name=name, **copy.deepcopy(opts))
    replica_kwargs = {
        k: copy.deepcopy(v) for k, v in opts.items() if k in _REPLICA_CONFIG_KEYS
    }
    replica_config = ReplicaConfig.create(server_cls, **replica_kwargs)
    roundtripped = ReplicaConfig.from_proto(replica_config.to_proto())
    assert (
        roundtripped.placement_group_bundle_label_selector
        == replica_config.placement_group_bundle_label_selector
    )
    serve.deployment(server_cls, **copy.deepcopy(opts))
    serve.deployment(server_cls).options(**copy.deepcopy(opts))


@pytest.mark.parametrize(
    "selector,expected_normalized",
    [
        ([{"ray.io/market-type": "spot"}], [{"ray.io/market-type": "spot"}]),
        (({"ray.io/market-type": "spot"},), [{"ray.io/market-type": "spot"}]),
        ([{"pool": "a"}] * 4, [{"pool": "a"}] * 4),
        ([], []),
        ((), []),
        (None, None),
    ],
)
def test_tpu_deferred_pg_strips_bundle_label_selector_for_serve_validation(
    selector, expected_normalized
):
    """Deferred TPU PG strips placement_group_bundle_label_selector from Serve options without mutating LLMConfig."""
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        engine_kwargs={"tensor_parallel_size": 16},
        deployment_config={"placement_group_bundle_label_selector": selector},
    )

    opts = LLMServer.get_deployment_options(llm_config)
    assert "placement_group_bundles" not in opts
    assert "placement_group_bundle_label_selector" not in opts

    _validate_serve_deployment_options(opts, name="test-tpu-deferred")

    # LLMConfig.deployment_config is not mutated and repeated calls are idempotent.
    assert (
        llm_config.deployment_config["placement_group_bundle_label_selector"]
        == selector
    )
    assert LLMServer.get_deployment_options(llm_config) == opts
    assert (
        llm_config.get_engine_config().placement_group_bundle_label_selector
        == expected_normalized
    )


def test_tpu_deferred_pg_forwards_bundle_label_selector_to_slice_pg(monkeypatch):
    """Deferred TPU PG forwards bundle_label_selector through VLLMEngineConfig into SlicePlacementGroup."""
    pg_calls = []

    def _fake_placement_group(*args, **kwargs):
        pg_calls.append(kwargs)
        return MagicMock(spec=PlacementGroup, name=f"pg_{len(pg_calls) - 1}")

    monkeypatch.setattr("ray._private.client_mode_hook.auto_init_ray", lambda: None)
    monkeypatch.setattr("ray.util.tpu.placement_group", _fake_placement_group)
    monkeypatch.setattr(
        "ray.llm._internal.serve.engines.vllm.vllm_models.get_current_placement_group",
        lambda: None,
    )
    monkeypatch.setattr(
        "ray.llm._internal.serve.engines.vllm.vllm_models.placement_group_table",
        lambda _pg: {},
    )

    def _deferred_cfg(selector, **extra):
        return LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
            accelerator_type="TPU-V6E",
            accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
            engine_kwargs=extra.pop("engine_kwargs", {"tensor_parallel_size": 16}),
            deployment_config={"placement_group_bundle_label_selector": selector},
            **extra,
        )

    def _base(extra=None):
        return [
            {
                "ray.io/tpu-topology": "4x4",
                "ray.io/accelerator-type": "TPU-V6E",
                "ray.io/tpu-worker-id": str(i),
                **(extra or {}),
            }
            for i in range(4)
        ]

    # Empty, 1-element broadcast, user override, and per-bundle N-element selectors.
    for sel, expected in (
        ([], _base()),
        (({"ray.io/market-type": "spot"},), _base({"ray.io/market-type": "spot"})),
        (
            [{"ray.io/accelerator-type": "TPU-V5P"}],
            _base({"ray.io/accelerator-type": "TPU-V5P"}),
        ),
        (
            [{"tier": f"t{i}"} for i in range(4)],
            [{**b, "tier": f"t{i}"} for i, b in enumerate(_base())],
        ),
    ):
        pg_calls.clear()
        _deferred_cfg(sel).get_engine_config().get_or_create_pg()
        assert pg_calls[0]["bundle_label_selector"] == expected

    # Topology bundle count (16) differs from len(placement_bundles) (2).
    pg_calls.clear()
    engine_16 = _deferred_cfg(
        [{"chip": str(i)} for i in range(16)],
        placement_group_config={"bundle_per_worker": {"TPU": 1}},
        engine_kwargs={"tensor_parallel_size": 2},
    ).get_engine_config()
    assert len(engine_16.placement_bundles) == 2
    engine_16.get_or_create_pg()
    assert len(pg_calls[0]["bundle_label_selector"]) == 16

    with pytest.raises(ValueError, match="bundle_label_selector length"):
        _deferred_cfg(
            [{"chip": "0"}, {"chip": "1"}],
            placement_group_config={"bundle_per_worker": {"TPU": 1}},
            engine_kwargs={"tensor_parallel_size": 2},
        ).get_engine_config().get_or_create_pg()

    # CPU driver + homogeneous TPU bundles with 4-element selector succeeds.
    pg_calls.clear()
    acc = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))
    acc.create_placement_group(
        bundles=[{"CPU": 2}, {"TPU": 4}, {"TPU": 4}],
        strategy="PACK",
        name="test-pg",
        accelerator_type_str="TPU-V6E",
        bundle_label_selector=[{"tier": f"t{i}"} for i in range(4)],
    )
    assert len(pg_calls[0]["bundle_label_selector"]) == 4

    # Invalid selector shapes raise ValueError in VLLMEngineConfig and TPUAccelerator.
    for bad_selector in ({"a": "1"}, "bad", [123], [{"a": 123}]):
        with pytest.raises(ValueError):
            _deferred_cfg(bad_selector).get_engine_config()
    with pytest.raises(ValueError, match="list or tuple"):
        acc.create_placement_group(
            bundles=[{"TPU": 4}] * 4,
            strategy="PACK",
            name="test-pg",
            accelerator_type_str="TPU-V6E",
            bundle_label_selector={"a": "1"},
        )


def test_tpu_deferred_pg_serve_run_with_bundle_label_selector(ray_tpu_cluster):
    """End-to-end serve.run using LLMServer.get_deployment_options with deferred TPU bundle_label_selector."""
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        engine_kwargs={"tensor_parallel_size": 16},
        deployment_config={
            "placement_group_bundle_label_selector": [{"ray.io/tpu-pod-type": "v6e-16"}]
        },
    )
    opts = LLMServer.get_deployment_options(llm_config)
    assert "placement_group_bundles" not in opts
    assert "placement_group_bundle_label_selector" not in opts

    app = (
        serve.deployment(LLMServer)
        .options(**opts)
        .bind(llm_config, engine_cls=PGCreationMockEngine)
    )
    try:
        serve.run(app)
        pg_table = ray.util.placement_group_table()
        active_pgs = [v for v in pg_table.values() if v["state"] == "CREATED"]
        assert len(active_pgs) == 1
        assert len(active_pgs[0]["bundles"]) == 4
    finally:
        serve.shutdown()


def test_non_deferred_and_accelerator_bundle_label_selector_forwarding(monkeypatch):
    """Non-topology TPU, Serve non-deferred options, and CPU/GPU backends forward selectors via _resolve_bundle_label_selector."""
    captured = []

    def _fake_pg(**kwargs):
        captured.append(kwargs)
        return MagicMock(spec=PlacementGroup)

    monkeypatch.setattr(accelerators_mod, "placement_group", _fake_pg)
    acc = TPUAccelerator(TPUConfig(kind="tpu", topology=None))
    two_tpu = [{"TPU": 1}, {"TPU": 1}]

    # 1. Non-topology TPUAccelerator: default, broadcast (non-aliasing), override, None accel, mismatch, zero stripping.
    caller_sel = {"pool": "a"}
    broadcast_out = None
    for accel, sel, expected in (
        ("TPU-V6E", None, [{"ray.io/accelerator-type": "TPU-V6E"}] * 2),
        (
            "TPU-V6E",
            [caller_sel],
            [{"ray.io/accelerator-type": "TPU-V6E", "pool": "a"}] * 2,
        ),
        (
            "TPU-V6E",
            [{"ray.io/accelerator-type": "TPU-V5P"}],
            [{"ray.io/accelerator-type": "TPU-V5P"}] * 2,
        ),
        (None, [{"pool": "a"}], [{"pool": "a"}] * 2),
    ):
        captured.clear()
        acc.create_placement_group(
            bundles=two_tpu,
            strategy="PACK",
            name="pg",
            accelerator_type_str=accel,
            bundle_label_selector=sel,
        )
        out = captured[0]["bundle_label_selector"]
        assert out == expected and out[0] is not out[1]
        if sel == [caller_sel]:
            broadcast_out = out
    caller_sel["pool"] = "mutated"
    assert broadcast_out[0]["pool"] == "a"

    with pytest.raises(ValueError, match="bundle_label_selector length"):
        acc.create_placement_group(
            bundles=[{"TPU": 1}] * 3,
            strategy="PACK",
            name="pg",
            accelerator_type_str="TPU-V6E",
            bundle_label_selector=[{"pool": "a"}, {"pool": "b"}],
        )
    assert prepare_tpu_bundles_and_label_selector(
        [{"TPU": 1, "accelerator_type:TPU-V5P": 0}], accelerator_type_str=None
    ) == ([{"TPU": 1}], None)

    # 2. Non-deferred LLMServer.get_deployment_options: default, tuple broadcast, N-elem, override, and negative cases.
    for tp_size, sel, expected in (
        (1, None, [{"ray.io/accelerator-type": "TPU-V6E"}]),
        (
            1,
            [{"ray.io/accelerator-type": "TPU-V5P"}],
            [{"ray.io/accelerator-type": "TPU-V5P"}],
        ),
        (
            2,
            ({"pool": "a"},),
            [{"ray.io/accelerator-type": "TPU-V6E", "pool": "a"}] * 2,
        ),
        (
            2,
            [{"pool": "a"}, {"pool": "b"}],
            [
                {"ray.io/accelerator-type": "TPU-V6E", "pool": "a"},
                {"ray.io/accelerator-type": "TPU-V6E", "pool": "b"},
            ],
        ),
    ):
        cfg = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
            accelerator_type="TPU-V6E",
            engine_kwargs={"tensor_parallel_size": tp_size},
            deployment_config={"placement_group_bundle_label_selector": sel},
        )
        opts = LLMServer.get_deployment_options(cfg)
        assert all(
            "accelerator_type:TPU-V6E" not in b for b in opts["placement_group_bundles"]
        )
        actual = opts["placement_group_bundle_label_selector"]
        assert isinstance(actual, list) and actual == expected
        if len(actual) > 1:
            assert actual[0] is not actual[1]
        assert cfg.deployment_config["placement_group_bundle_label_selector"] == sel
        _validate_serve_deployment_options(opts, name=f"test-tpu-tp{tp_size}")

    with pytest.raises(
        ValueError,
        match=r"placement_group_bundle_label_selector length \(3\) must be 1 or match the number of bundles \(2\)\.",
    ):
        LLMServer.get_deployment_options(
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
                accelerator_type="TPU-V6E",
                engine_kwargs={"tensor_parallel_size": 2},
                deployment_config={
                    "placement_group_bundle_label_selector": [
                        {"p": "a"},
                        {"p": "b"},
                        {"p": "c"},
                    ]
                },
            )
        )
    for bad_shape in ({"a": "1"}, [{"a": 123}]):
        with pytest.raises(ValueError):
            LLMServer.get_deployment_options(
                LLMConfig(
                    model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
                    accelerator_type="TPU-V6E",
                    deployment_config={
                        "placement_group_bundle_label_selector": bad_shape
                    },
                )
            )

    # 3. CPUAccelerator and GPUAccelerator forward and validate selectors.
    two_cpu = [{"CPU": 1}, {"CPU": 1}]
    for backend in (CPUAccelerator(), GPUAccelerator()):
        captured.clear()
        backend.create_placement_group(
            bundles=two_cpu, strategy="PACK", name="pg", bundle_label_selector=[]
        )
        assert captured[0]["bundle_label_selector"] is None

        captured.clear()
        backend.create_placement_group(
            bundles=two_cpu,
            strategy="PACK",
            name="pg",
            bundle_label_selector=[{"pool": "a"}],
        )
        out = captured[0]["bundle_label_selector"]
        assert out == [{"pool": "a"}, {"pool": "a"}] and out[0] is not out[1]

        with pytest.raises(ValueError, match="bundle_label_selector length"):
            backend.create_placement_group(
                bundles=[{"CPU": 1}] * 3,
                strategy="PACK",
                name="pg",
                bundle_label_selector=[{"pool": "a"}, {"pool": "b"}],
            )
        with pytest.raises(ValueError):
            backend.create_placement_group(
                bundles=two_cpu,
                strategy="PACK",
                name="pg",
                bundle_label_selector={"a": "1"},
            )


@pytest.mark.parametrize("bad_tpu", [True, float("inf"), float("nan"), "4"])
def test_tpu_create_pg_rejects_non_finite_tpu_counts(monkeypatch, bad_tpu):
    """Serve TPUAccelerator rejects bool, non-numeric, and non-finite TPU counts instead of defaulting to 1."""
    monkeypatch.setattr("ray._private.client_mode_hook.auto_init_ray", lambda: None)
    monkeypatch.setattr(
        ray._private.worker.global_worker, "check_connected", lambda: None
    )
    acc = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))
    with pytest.raises(ValueError, match="finite number"):
        acc.create_placement_group(
            bundles=[{"TPU": bad_tpu}],
            strategy="PACK",
            name="probe-pg",
            accelerator_type_str="TPU-V6E",
        )


def test_tpu_create_pg_replaces_existing_slice_on_valid_reconfiguration(monkeypatch):
    """Valid reconfiguration shuts down the previous named slice PG before creating the replacement."""
    events = []
    pg_calls = []
    created_pg = MagicMock(spec=PlacementGroup, name="replacement_pg")

    def _fake_placement_group(*args, **kwargs):
        events.append("create")
        pg_calls.append(kwargs)
        return created_pg

    monkeypatch.setattr("ray._private.client_mode_hook.auto_init_ray", lambda: None)
    monkeypatch.setattr("ray.util.tpu.placement_group", _fake_placement_group)

    existing = MagicMock()
    existing.shutdown.side_effect = lambda: events.append("shutdown")
    acc = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))
    acc._slice_pg_wrapper = existing

    result = acc.create_placement_group(
        bundles=[{"TPU": 4}] * 4,
        strategy="PACK",
        name="dp_0",
        accelerator_type_str="TPU-V6E",
        bundle_label_selector=[{"pool": "a"}],
    )

    assert events == ["shutdown", "create"]
    assert acc._slice_pg_wrapper is not existing
    assert result is created_pg
    assert len(pg_calls) == 1
    assert pg_calls[0]["name"] == "dp_0"
    assert len(pg_calls[0]["bundle_label_selector"]) == 4


def test_tpu_config_chips_per_vm_shapes_bundles_and_slice_pg(monkeypatch):
    """TPUConfig.chips_per_vm=4 configures two 4-chip host bundles and multi-host slice PG selectors."""
    import pydantic

    pg_calls = []

    def _fake_placement_group(*args, **kwargs):
        pg_calls.append(kwargs)
        return MagicMock(spec=PlacementGroup)

    monkeypatch.setattr("ray._private.client_mode_hook.auto_init_ray", lambda: None)
    monkeypatch.setattr("ray.util.tpu.placement_group", _fake_placement_group)

    two_vm = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4", chips_per_vm=4))
    one_vm = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4"))
    assert two_vm.default_bundles(num_devices=8, accelerator_type_str="TPU-V6E") == [
        {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
        {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
    ]
    assert one_vm.default_bundles(num_devices=8, accelerator_type_str="TPU-V6E") == [
        {"TPU": 8, "accelerator_type:TPU-V6E": 0.001},
    ]

    two_vm.create_placement_group(
        bundles=[{"TPU": 4}] * 2,
        strategy="PACK",
        name="",
        accelerator_type_str="TPU-V6E",
    )
    (pg_kwargs,) = pg_calls
    assert [bundle["TPU"] for bundle in pg_kwargs["bundles"]] == [4, 4]
    assert pg_kwargs["topology_strategy"] == {"ray.io/tpu-slice-name": "STRICT_PACK"}
    assert [
        selector["ray.io/tpu-worker-id"]
        for selector in pg_kwargs["bundle_label_selector"]
    ] == ["0", "1"]

    for invalid in (0, -4):
        with pytest.raises(pydantic.ValidationError):
            TPUConfig(kind="tpu", topology="2x4", chips_per_vm=invalid)


def test_prepare_tpu_bundles_bool_and_non_finite_values():
    """Whitespace constraint suffixes and bool/NaN values are not treated as positive resource counts."""
    # Whitespace-only constraint suffix is stripped without emitting an invalid label.
    assert prepare_tpu_bundles_and_label_selector(
        [{"TPU": 1, "accelerator_type:   ": 0.001}],
        accelerator_type_str=None,
    ) == ([{"TPU": 1}], None)

    # Boolean resource values are not treated as positive numeric resource counts.
    assert prepare_tpu_bundles_and_label_selector(
        [{"TPU": 1, "accelerator_type:TPU-V5P": True}],
        accelerator_type_str=None,
    ) == ([{"TPU": 1}], None)
    assert prepare_tpu_bundles_and_label_selector(
        [{"TPU": True}],
        accelerator_type_str="TPU-V6E",
    ) == ([{"TPU": True}], None)
    assert prepare_tpu_bundles_and_label_selector(
        [{"TPU": False}],
        accelerator_type_str="TPU-V6E",
    ) == ([{"TPU": False}], None)
    assert prepare_tpu_bundles_and_label_selector(
        [{"TPU": 1, "accelerator_type:TPU-V5P": float("nan")}],
        accelerator_type_str=None,
    ) == ([{"TPU": 1}], None)


def test_tpu_default_bundles_scales_by_tpu_resource_per_chip(monkeypatch):
    """TPUAccelerator.default_bundles scales host bundle size by RAY_TPU_RESOURCE_PER_CHIP."""
    monkeypatch.setenv("RAY_TPU_RESOURCE_PER_CHIP", "2")
    acc = TPUAccelerator(TPUConfig(kind="tpu", topology="2x2x2"))
    # tpu7x 2x2x2 has 2 hosts x 4 chips x 2 logical devices = 16 devices (8 per host).
    assert acc.default_bundles(num_devices=16, accelerator_type_str="TPU-V7X") == [
        {"TPU": 8, "accelerator_type:TPU-V7X": 0.001},
        {"TPU": 8, "accelerator_type:TPU-V7X": 0.001},
    ]
    # Non-multiple of 8 logical devices per host must raise ValueError.
    with pytest.raises(ValueError, match="multiple of"):
        acc.default_bundles(num_devices=12, accelerator_type_str="TPU-V7X")


@pytest.mark.asyncio
async def test_vllm_engine_shuts_down_tpu_slice_pg_on_shutdown_and_start_failure(
    monkeypatch,
):
    """VLLMEngine releases deferred TPU slice PGs in shutdown() and on start() error/cancellation."""
    from ray.llm._internal.serve.engines.vllm import vllm_engine as vllm_engine_mod

    VLLMEngine = vllm_engine_mod.VLLMEngine

    # 1. shutdown() calls accelerator.shutdown() even if token receiver close raises.
    acc_1 = MagicMock()
    engine_cfg_1 = SimpleNamespace(accelerator=acc_1)
    llm_cfg_1 = SimpleNamespace(
        get_engine_config=lambda: engine_cfg_1,
        _callback_instance=object(),
    )
    token_receiver = MagicMock()

    async def _fail_close():
        raise RuntimeError("zmq close error")

    token_receiver.close.side_effect = _fail_close
    engine_1 = VLLMEngine.__new__(VLLMEngine)
    engine_1.llm_config = llm_cfg_1
    engine_1._token_receiver = token_receiver
    with pytest.raises(RuntimeError, match="zmq close error"):
        await engine_1.shutdown()
    acc_1.shutdown.assert_called_once()
    assert llm_cfg_1._callback_instance is None

    # 2. start() cancellation during initialize_node shuts down the deferred slice PG and clears callback.
    acc_2 = MagicMock()
    engine_cfg_2 = SimpleNamespace(accelerator=acc_2)
    fake_cb = MagicMock()
    fake_cb.ctx = SimpleNamespace(run_init_node=True)

    async def _noop_cb(name):
        return None

    fake_cb.run_callback.side_effect = _noop_cb
    llm_cfg_2 = SimpleNamespace(
        get_engine_config=lambda: engine_cfg_2,
        _callback_instance=fake_cb,
        get_or_create_callback=lambda: fake_cb,
    )
    engine_2 = VLLMEngine.__new__(VLLMEngine)
    engine_2.llm_config = llm_cfg_2
    engine_2._running = False
    engine_2._token_receiver = None

    async def _cancel_init(_cfg):
        raise asyncio.CancelledError("replica cancelled while waiting for TPU slice")

    monkeypatch.setattr(vllm_engine_mod, "is_model_express", lambda _cfg: False)
    monkeypatch.setattr(vllm_engine_mod, "initialize_node", _cancel_init)
    with pytest.raises(asyncio.CancelledError):
        await engine_2.start()
    acc_2.shutdown.assert_called_once()
    assert llm_cfg_2._callback_instance is None

    # 3. start() runtime failure after callback creation also shuts down the deferred slice PG.
    acc_3 = MagicMock()
    engine_cfg_3 = SimpleNamespace(accelerator=acc_3)
    llm_cfg_3 = SimpleNamespace(
        get_engine_config=lambda: engine_cfg_3,
        _callback_instance=fake_cb,
        get_or_create_callback=lambda: fake_cb,
    )
    engine_3 = VLLMEngine.__new__(VLLMEngine)
    engine_3.llm_config = llm_cfg_3
    engine_3._running = False
    engine_3._token_receiver = None

    async def _fail_init(_cfg):
        raise RuntimeError("node init failed")

    monkeypatch.setattr(vllm_engine_mod, "initialize_node", _fail_init)
    with pytest.raises(RuntimeError, match="node init failed"):
        await engine_3.start()
    acc_3.shutdown.assert_called_once()
    assert llm_cfg_3._callback_instance is None


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
