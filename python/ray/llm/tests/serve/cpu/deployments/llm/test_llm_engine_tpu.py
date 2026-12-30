import asyncio
import math
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import ray
from ray import serve
from ray.llm._internal.serve.core.configs.accelerators import (
    CPUAccelerator,
    CPUConfig,
    GPUAccelerator,
    GPUConfig,
    TPUAccelerator,
    TPUConfig,
)
from ray.llm._internal.serve.core.server.llm_server import LLMServer
from ray.llm._internal.serve.engines.vllm.vllm_engine import VLLMEngine
from ray.llm._internal.serve.engines.vllm.vllm_models import VLLMEngineConfig
from ray.llm._internal.serve.utils.node_initialization_utils import initialize_node
from ray.llm.tests.serve.mocks.mock_vllm_engine import PGCreationMockEngine
from ray.serve.llm import LLMConfig, ModelLoadingConfig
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


def test_tpu_slice_placement_group_creation_host_resources(ray_tpu_cluster):
    """
    Verifies that explicitly providing host-level bundles via
    placement_group_config correctly overrides the 1-chip default.
    """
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
        pg = engine_config.get_or_create_pg()

        assert isinstance(pg, PlacementGroup)

        pg_table = placement_group_table(pg)
        assert pg_table["strategy"] == "STRICT_SPREAD"
        # We should provision 4 host-level bundles instead of the default 16 chip-level bundles.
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

    # Let the backend tear down its own resources if it has any
    engine_config.accelerator.shutdown()
    try:
        ray.util.remove_placement_group(pg)
    except Exception:
        pass  # Already cleaned up by the wrapper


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

    assert (
        len(active_pgs) == 2
    ), "Expected 2 PGs - one for TPU Head, one for worker bundles"

    tpu_head_resource = "TPU-v6e-16-head"
    head_pgs = [
        pg
        for pg in active_pgs
        if len(pg["bundles"]) == 1
        and tpu_head_resource in list(pg["bundles"].values())[0]
    ]
    assert len(head_pgs) == 1

    worker_pg = [pg for pg in active_pgs if pg not in head_pgs][0]

    assert worker_pg["strategy"] == "PACK"
    # 4x4 topology = 16 chips. Default is 4 bundles of 4 TPUs (per-host).
    assert len(worker_pg["bundles"]) == 4
    for bundle in worker_pg["bundles"].values():
        assert bundle.get("TPU", 0) == 4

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

    assert (
        len(active_pgs) == 2
    ), "Expected 2 PGs - one for TPU Head, one for worker bundles"

    tpu_head_resource = "TPU-v6e-16-head"
    head_pgs = [
        pg
        for pg in active_pgs
        if len(pg["bundles"]) == 1
        and tpu_head_resource in list(pg["bundles"].values())[0]
    ]
    assert len(head_pgs) == 1

    worker_pg = [pg for pg in active_pgs if pg not in head_pgs][0]

    assert worker_pg["strategy"] == "PACK"
    # 4x4 topology = 16 chips. With 4 TPUs per bundle, expect exactly 4 bundles.
    assert len(worker_pg["bundles"]) == 4
    for bundle in worker_pg["bundles"].values():
        assert bundle.get("TPU", 0) == 4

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

    assert (
        len(active_pgs) == 2
    ), "Expected 2 PGs - one for TPU Head, one for worker bundles"

    tpu_head_resource = "TPU-v6e-16-head"
    head_pgs = [
        pg
        for pg in active_pgs
        if len(pg["bundles"]) == 1
        and tpu_head_resource in list(pg["bundles"].values())[0]
    ]
    assert len(head_pgs) == 1

    worker_pg = [pg for pg in active_pgs if pg not in head_pgs][0]

    assert worker_pg["strategy"] == "PACK"
    # 4x4 topology = 16 chips. Explicitly requested 16 bundles of 1 TPU.
    assert len(worker_pg["bundles"]) == 16
    for bundle in worker_pg["bundles"].values():
        assert bundle.get("TPU", 0) == 1.0

    serve.shutdown()


def test_tpu_create_placement_group_forwards_chips_per_vm_and_broadcasts_selector(
    monkeypatch,
):
    """TPUAccelerator.create_placement_group computes slice bundle count via
    get_tpu_worker_resources, forwards chips_per_vm, broadcasts a single-element
    selector into independent dict copies, and clears _slice_pg_wrapper on shutdown.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4", chips_per_vm=4))
    mock_pg = MagicMock(spec=PlacementGroup)
    mock_wrapper = MagicMock()
    mock_wrapper.placement_group = mock_pg
    caller_selector = [{"ray.io/tpu-slice-name": "slice-a"}]

    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group",
        return_value=mock_wrapper,
    ) as mock_slice_pg:
        pg = accelerator.create_placement_group(
            bundles=[{"TPU": 4}, {"TPU": 4}],
            strategy="PACK",
            name="test-tpu-pg",
            accelerator_type_str="TPU-V6E",
            bundle_label_selector=caller_selector,
        )

    assert pg is mock_pg
    assert accelerator._slice_pg_wrapper is mock_wrapper
    call_kwargs = mock_slice_pg.call_args.kwargs
    assert call_kwargs["topology"] == "2x4"
    assert call_kwargs["accelerator_version"] == "v6e"
    assert call_kwargs["resources_per_bundle"] == {"TPU": 4}
    assert call_kwargs["chips_per_vm"] == 4
    assert call_kwargs["tpu_resource_per_chip"] is None
    broadcast = call_kwargs["bundle_label_selector"]
    assert broadcast == [
        {"ray.io/tpu-slice-name": "slice-a"},
        {"ray.io/tpu-slice-name": "slice-a"},
    ]
    # Broadcast copies must be independent dicts so per-bundle label merges do not alias.
    broadcast[0]["extra"] = "only-first"
    assert "extra" not in broadcast[1]
    assert "extra" not in caller_selector[0]

    accelerator.shutdown()
    mock_wrapper.shutdown.assert_called_once()
    assert accelerator._slice_pg_wrapper is None


def test_tpu_create_placement_group_forwards_tpu_resource_per_chip_and_replaces_prior(
    monkeypatch,
):
    """TPUAccelerator.create_placement_group forwards tpu_resource_per_chip=2 on TPU-V7X
    and shuts down any prior slice wrapper before creating a replacement.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(
        TPUConfig(kind="tpu", topology="2x2x2", tpu_resource_per_chip=2)
    )
    first_wrapper = MagicMock(placement_group=MagicMock(spec=PlacementGroup))
    second_wrapper = MagicMock(placement_group=MagicMock(spec=PlacementGroup))

    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group",
        side_effect=[first_wrapper, second_wrapper],
    ) as mock_slice_pg:
        pg1 = accelerator.create_placement_group(
            bundles=[{"TPU": 8}, {"TPU": 8}],
            strategy="PACK",
            name="test-v7x-pg",
            accelerator_type_str="TPU-V7X",
            bundle_label_selector=[{"ray.io/tpu-slice-name": "slice-v7x"}],
        )
        pg2 = accelerator.create_placement_group(
            bundles=[{"TPU": 8}, {"TPU": 8}],
            strategy="PACK",
            name="test-v7x-pg-2",
            accelerator_type_str="TPU-V7X",
        )

    assert pg1 is first_wrapper.placement_group
    assert pg2 is second_wrapper.placement_group
    assert accelerator._slice_pg_wrapper is second_wrapper
    first_wrapper.shutdown.assert_called_once()
    second_wrapper.shutdown.assert_not_called()
    first_kwargs = mock_slice_pg.call_args_list[0].kwargs
    assert first_kwargs["accelerator_version"] == "v7x"
    assert first_kwargs["tpu_resource_per_chip"] == 2
    assert first_kwargs["bundle_label_selector"] == [
        {"ray.io/tpu-slice-name": "slice-v7x"},
        {"ray.io/tpu-slice-name": "slice-v7x"},
    ]


@pytest.mark.parametrize(
    "bad_slice_name",
    [
        "",
        " ",
        "in(a,b)",
        "in(a, b)",
        "in(a)",
        "in()",
        "!in(a,b)",
        "!a",
        "!=a",
        "(a,b)",
        "=a",
        "a,b",
        "a" * 64,
    ],
)
def test_tpu_create_placement_group_rejects_invalid_slice_name_selector(
    monkeypatch, bad_slice_name
):
    """ray.io/tpu-slice-name rejects empty values, selector operators, and
    invalid label values before shutting down any prior wrapper or calling
    slice_placement_group.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4", chips_per_vm=4))
    prior_wrapper = MagicMock()
    accelerator._slice_pg_wrapper = prior_wrapper

    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group"
    ) as mock_slice_pg:
        with pytest.raises(ValueError, match="ray.io/tpu-slice-name"):
            accelerator.create_placement_group(
                bundles=[{"TPU": 4}, {"TPU": 4}],
                strategy="PACK",
                name="test-bad-slice-name",
                accelerator_type_str="TPU-V6E",
                bundle_label_selector=[{"ray.io/tpu-slice-name": bad_slice_name}],
            )

    mock_slice_pg.assert_not_called()
    prior_wrapper.shutdown.assert_not_called()
    assert accelerator._slice_pg_wrapper is prior_wrapper


@pytest.mark.parametrize(
    "bundles",
    [
        [{"TPU": 4}],
        [{"TPU": 1}] * 4,
    ],
)
@pytest.mark.parametrize("bad_slice_name", ["in(a,b)", "!a", ""])
def test_tpu_create_placement_group_rejects_slice_name_predicate_single_host(
    monkeypatch, bundles, bad_slice_name
):
    """Single-host topology-aware requests enforce the same literal slice-name
    requirement when forwarding bundle_label_selector to slice_placement_group.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="2x2"))

    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group"
    ) as mock_slice_pg:
        with pytest.raises(ValueError, match="ray.io/tpu-slice-name"):
            accelerator.create_placement_group(
                bundles=bundles,
                strategy="PACK",
                name="test-sh-bad-slice-name",
                accelerator_type_str="TPU-V6E",
                bundle_label_selector=[{"ray.io/tpu-slice-name": bad_slice_name}],
            )

    mock_slice_pg.assert_not_called()


@pytest.mark.parametrize(
    "selector",
    [
        [
            {"ray.io/tpu-slice-name": "slice-a"},
            {"ray.io/tpu-slice-name": "slice-b"},
        ],
        [
            {"ray.io/tpu-slice-name": "slice-a"},
            {"zone": "us-a"},
        ],
        [
            {"zone": "us-a"},
            {"ray.io/tpu-slice-name": "slice-a"},
        ],
        [
            {"ray.io/tpu-slice-name": "slice-a"},
            {},
        ],
        [
            {"ray.io/tpu-slice-name": "slice-a"},
            {"ray.io/tpu-slice-name": ""},
        ],
        [
            {"ray.io/tpu-slice-name": ""},
            {"ray.io/tpu-slice-name": "slice-a"},
        ],
    ],
)
def test_tpu_create_placement_group_rejects_conflicting_or_partial_slice_name(
    monkeypatch, selector
):
    """Per-bundle selectors must agree on one literal ray.io/tpu-slice-name when
    any bundle sets it (no conflicting names, empty values, or unpinned bundles).
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4", chips_per_vm=4))

    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group"
    ) as mock_slice_pg:
        with pytest.raises(ValueError, match="ray.io/tpu-slice-name"):
            accelerator.create_placement_group(
                bundles=[{"TPU": 4}, {"TPU": 4}],
                strategy="PACK",
                name="test-conflict-slice-name",
                accelerator_type_str="TPU-V6E",
                bundle_label_selector=selector,
            )

    mock_slice_pg.assert_not_called()


@pytest.mark.parametrize(
    "selector,expected",
    [
        (
            [{"pool": "in(p1,p2)"}],
            [{"pool": "in(p1,p2)"}, {"pool": "in(p1,p2)"}],
        ),
        (
            [{"pool": "in(p1,p2)"}, {"pool": "!canary"}],
            [{"pool": "in(p1,p2)"}, {"pool": "!canary"}],
        ),
        (
            [
                {"ray.io/tpu-slice-name": "slice-a", "zone": "in(us-a,us-b)"},
                {"ray.io/tpu-slice-name": "slice-a", "zone": "!us-c"},
            ],
            [
                {"ray.io/tpu-slice-name": "slice-a", "zone": "in(us-a,us-b)"},
                {"ray.io/tpu-slice-name": "slice-a", "zone": "!us-c"},
            ],
        ),
    ],
)
def test_tpu_create_placement_group_preserves_unrelated_selector_operators(
    monkeypatch, selector, expected
):
    """Operator expressions on unrelated label keys remain intact when
    ray.io/tpu-slice-name is omitted or pinned to one consistent literal.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4", chips_per_vm=4))
    mock_wrapper = MagicMock(placement_group=MagicMock(spec=PlacementGroup))

    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group",
        return_value=mock_wrapper,
    ) as mock_slice_pg:
        pg = accelerator.create_placement_group(
            bundles=[{"TPU": 4}, {"TPU": 4}],
            strategy="PACK",
            name="test-unrelated-ops",
            accelerator_type_str="TPU-V6E",
            bundle_label_selector=selector,
        )

    assert pg is mock_wrapper.placement_group
    assert mock_slice_pg.call_args.kwargs["bundle_label_selector"] == expected


def test_tpu_create_placement_group_rejects_rpc_exceeding_cores_per_chip(monkeypatch):
    """Negative counter-case: tpu_resource_per_chip=2 is rejected for single-core v6e."""
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    accelerator = TPUAccelerator(
        TPUConfig(kind="tpu", topology="2x4", tpu_resource_per_chip=2)
    )
    with pytest.raises(ValueError, match="exceeds the 1 core\\(s\\) per chip"):
        accelerator.create_placement_group(
            bundles=[{"TPU": 1}],
            strategy="PACK",
            name="test-invalid-rpc",
            accelerator_type_str="TPU-V6E",
        )


@pytest.mark.parametrize(
    "topology,chips_per_vm",
    [
        ("2x4", 3),
        ("1x1", 8),
    ],
)
def test_tpu_create_placement_group_rejects_non_divisible_chips_per_vm(
    monkeypatch, topology, chips_per_vm
):
    """Explicit placement_group_config cannot bypass chips_per_vm divisibility
    validation on create_placement_group.
    """
    monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(
            kind="tpu", topology=topology, chips_per_vm=chips_per_vm
        ),
        placement_group_config={"bundle_per_worker": {"TPU": 1}},
    )
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    with patch(
        "ray.llm._internal.serve.core.configs.accelerators.slice_placement_group"
    ) as mock_slice_pg:
        with pytest.raises(ValueError, match="must evenly divide total chips"):
            engine_config.accelerator.create_placement_group(
                bundles=engine_config.placement_bundles,
                strategy="PACK",
                name="test-invalid-cpv",
                accelerator_type_str="TPU-V6E",
            )
    mock_slice_pg.assert_not_called()


def test_base_accelerator_create_placement_group_broadcasts_single_selector():
    """AcceleratorBackend.create_placement_group broadcasts a 1-element selector
    across all bundles as independent dict copies for non-deferred backends.
    """
    caller_selector = [{"zone": "us-a"}]
    mock_pg = MagicMock(spec=PlacementGroup)

    for backend, bundles in [
        (GPUAccelerator(), [{"GPU": 1.0}, {"GPU": 1.0}]),
        (TPUAccelerator(TPUConfig(kind="tpu")), [{"TPU": 1.0}, {"TPU": 1.0}]),
    ]:
        with patch(
            "ray.llm._internal.serve.core.configs.accelerators.placement_group",
            return_value=mock_pg,
        ) as mock_create_pg:
            pg = backend.create_placement_group(
                bundles=bundles,
                strategy="PACK",
                name="test-base-pg",
                bundle_label_selector=caller_selector,
            )

        assert pg is mock_pg
        resolved = mock_create_pg.call_args.kwargs["bundle_label_selector"]
        assert resolved == [{"zone": "us-a"}, {"zone": "us-a"}]
        resolved[0]["extra"] = "mutated"
        assert "extra" not in resolved[1]
        assert "extra" not in caller_selector[0]


@pytest.mark.parametrize("bad_tpu", [True, False, math.nan, math.inf])
def test_tpu_create_placement_group_rejects_invalid_tpu_values(bad_tpu):
    """Negative counter-case: bool and non-finite TPU counts survive BundleConfig
    validation and are rejected by TPUAccelerator.create_placement_group.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        placement_group_config={"bundles": [{"TPU": bad_tpu}]},
    )
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    with pytest.raises(ValueError, match="finite numeric value"):
        engine_config.accelerator.create_placement_group(
            bundles=engine_config.placement_bundles,
            strategy="PACK",
            name="test-invalid",
            accelerator_type_str="TPU-V6E",
        )


def test_deferred_tpu_pg_strips_selector_from_serve_options_and_forwards_to_engine():
    """Deferred TPU PG strips placement_group_bundle_label_selector from Serve
    deployment options while VLLMEngineConfig retains it for runtime PG creation.
    """
    selector = [{"ray.io/tpu-slice-name": "slice-0"}]
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        deployment_config={"placement_group_bundle_label_selector": selector},
    )

    opts = LLMServer.get_deployment_options(llm_config)
    assert "placement_group_bundles" not in opts
    assert "placement_group_bundle_label_selector" not in opts

    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    assert engine_config.placement_group_bundle_label_selector == selector


@pytest.mark.parametrize(
    "receiver_exc",
    [RuntimeError("zmq close err"), asyncio.CancelledError()],
)
def test_vllm_engine_shutdown_cleans_up_all_resources_on_receiver_error(receiver_exc):
    """VLLMEngine.shutdown still closes the lifecycle publisher, releases the
    TPU slice wrapper, and clears the callback cache when closing the token
    receiver raises an Exception or CancelledError.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    fake_wrapper = MagicMock()
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper
    llm_config._callback_instance = MagicMock()

    engine._token_receiver = MagicMock()
    engine._token_receiver.close = AsyncMock(side_effect=receiver_exc)
    engine._lifecycle_publisher = MagicMock()

    with pytest.raises(type(receiver_exc)):
        asyncio.run(engine.shutdown())

    engine._lifecycle_publisher.close.assert_called_once()
    fake_wrapper.shutdown.assert_called_once()
    assert engine_config.accelerator._slice_pg_wrapper is None
    assert llm_config._callback_instance is None


def test_vllm_engine_shutdown_cleans_up_accelerator_on_lifecycle_publisher_error():
    """VLLMEngine.shutdown releases accelerator resources even when
    _lifecycle_publisher.close() raises.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    fake_wrapper = MagicMock()
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper
    llm_config._callback_instance = MagicMock()

    engine._token_receiver = None
    engine._lifecycle_publisher = MagicMock()
    engine._lifecycle_publisher.close.side_effect = RuntimeError("publisher close err")

    with pytest.raises(RuntimeError, match="publisher close err"):
        asyncio.run(engine.shutdown())

    fake_wrapper.shutdown.assert_called_once()
    assert engine_config.accelerator._slice_pg_wrapper is None
    assert llm_config._callback_instance is None


def test_vllm_engine_shutdown_stops_engine_client_before_accelerator():
    """VLLMEngine.shutdown closes ZMQ resources, stops _engine_client before
    removing the deferred TPU slice PG, resets engine state, and is idempotent.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None

    events = []
    engine._running = True
    engine._token_receiver = MagicMock()
    engine._token_receiver.close = AsyncMock(
        side_effect=lambda: events.append("token_receiver.close")
    )
    engine._lifecycle_publisher = MagicMock()
    engine._lifecycle_publisher.close.side_effect = lambda: events.append(
        "lifecycle_publisher.close"
    )
    fake_client = MagicMock()
    fake_client.shutdown.side_effect = lambda: events.append("engine_client.shutdown")
    engine._engine_client = fake_client

    fake_wrapper = MagicMock()
    fake_wrapper.shutdown.side_effect = lambda: events.append("accelerator.shutdown")
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper
    llm_config._callback_instance = MagicMock()

    asyncio.run(engine.shutdown())

    assert events == [
        "token_receiver.close",
        "lifecycle_publisher.close",
        "engine_client.shutdown",
        "accelerator.shutdown",
    ]
    assert engine._engine_client is None
    assert engine._running is False
    assert engine_config.accelerator._slice_pg_wrapper is None
    assert llm_config._callback_instance is None

    # A second shutdown (e.g. after start() cleanup and again in __del__) must not
    # stop the engine client or slice wrapper twice.
    asyncio.run(engine.shutdown())
    fake_client.shutdown.assert_called_once()
    fake_wrapper.shutdown.assert_called_once()


@pytest.mark.parametrize(
    "client_exc",
    [RuntimeError("engine shutdown err"), asyncio.CancelledError()],
)
def test_vllm_engine_shutdown_cleans_up_accelerator_on_engine_client_error(client_exc):
    """VLLMEngine.shutdown still releases the TPU slice PG, clears cached state,
    and re-raises when _engine_client.shutdown() fails or is cancelled.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None

    events = []
    engine._running = True
    engine._token_receiver = None
    engine._lifecycle_publisher = None

    def _failing_client_shutdown():
        events.append("engine_client.shutdown")
        raise client_exc

    fake_client = MagicMock()
    fake_client.shutdown.side_effect = _failing_client_shutdown
    engine._engine_client = fake_client

    fake_wrapper = MagicMock()
    fake_wrapper.shutdown.side_effect = lambda: events.append("accelerator.shutdown")
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper
    llm_config._callback_instance = MagicMock()

    with pytest.raises(type(client_exc)):
        asyncio.run(engine.shutdown())

    assert events == ["engine_client.shutdown", "accelerator.shutdown"]
    assert engine._engine_client is None
    assert engine._running is False
    assert engine_config.accelerator._slice_pg_wrapper is None
    assert llm_config._callback_instance is None

    # Subsequent shutdown succeeds without retrying the cleared failing client.
    asyncio.run(engine.shutdown())
    fake_client.shutdown.assert_called_once()
    fake_wrapper.shutdown.assert_called_once()


def test_vllm_engine_shutdown_stops_client_before_accelerator_on_publisher_error():
    """VLLMEngine.shutdown still stops _engine_client before the TPU slice PG
    when closing _lifecycle_publisher raises.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None

    events = []
    engine._token_receiver = None
    engine._lifecycle_publisher = MagicMock()
    engine._lifecycle_publisher.close.side_effect = RuntimeError("publisher err")

    fake_client = MagicMock()
    fake_client.shutdown.side_effect = lambda: events.append("engine_client.shutdown")
    engine._engine_client = fake_client

    fake_wrapper = MagicMock()
    fake_wrapper.shutdown.side_effect = lambda: events.append("accelerator.shutdown")
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper

    with pytest.raises(RuntimeError, match="publisher err"):
        asyncio.run(engine.shutdown())

    assert events == ["engine_client.shutdown", "accelerator.shutdown"]
    assert engine._engine_client is None
    assert engine_config.accelerator._slice_pg_wrapper is None


@pytest.mark.parametrize(
    ("with_receiver", "with_outer_exc", "fail_accel"),
    [
        pytest.param(False, False, False, id="no_receiver-pub_client"),
        pytest.param(True, False, True, id="receiver_ok-all_three"),
        pytest.param(False, True, True, id="no_receiver-outer_exc-all_three"),
        pytest.param(True, True, False, id="receiver_ok-outer_exc-pub_client"),
    ],
)
def test_vllm_engine_shutdown_preserves_exception_context_chain(
    with_receiver: bool, with_outer_exc: bool, fail_accel: bool
):
    """VLLMEngine.shutdown runs every cleanup step in order and preserves the
    full __context__ chain (including BaseExceptionGroup, CancelledError, and
    any active outer exception) when _token_receiver is None or succeeds.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None

    events: list[str] = []

    def _step(name: str, exc: BaseException | None = None):
        def _fn() -> None:
            events.append(name)
            if exc is not None:
                raise exc

        return _fn

    engine._running = True
    expected_events = [
        "lifecycle_publisher.close",
        "engine_client.shutdown",
        "accelerator.shutdown",
    ]
    if with_receiver:
        expected_events.insert(0, "token_receiver.close")
        engine._token_receiver = MagicMock(
            close=AsyncMock(side_effect=_step("token_receiver.close"))
        )
    else:
        engine._token_receiver = None

    pub_exc = BaseExceptionGroup("pub err", [asyncio.CancelledError("pub cancelled")])
    client_exc = RuntimeError("engine shutdown err")
    # TPUAccelerator.shutdown catches Exception; raise CancelledError so a
    # third fault propagates through VLLMEngine._shutdown_accelerator.
    accel_exc = asyncio.CancelledError("accel cancelled") if fail_accel else None
    outer_exc = RuntimeError("outer start err") if with_outer_exc else None

    engine._lifecycle_publisher = MagicMock()
    engine._lifecycle_publisher.close.side_effect = _step(
        "lifecycle_publisher.close", pub_exc
    )
    engine._engine_client = MagicMock()
    engine._engine_client.shutdown.side_effect = _step(
        "engine_client.shutdown", client_exc
    )
    fake_wrapper = MagicMock()
    fake_wrapper.shutdown.side_effect = _step("accelerator.shutdown", accel_exc)
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper

    expected_chain = [
        exc for exc in (accel_exc, client_exc, pub_exc, outer_exc) if exc is not None
    ]

    async def _run_shutdown() -> None:
        if outer_exc is None:
            await engine.shutdown()
            return
        try:
            raise outer_exc
        except BaseException:
            await engine.shutdown()

    with pytest.raises(type(expected_chain[0])) as exc_info:
        asyncio.run(_run_shutdown())

    chain: list[BaseException] = []
    seen: set[int] = set()
    cur: BaseException | None = exc_info.value
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        chain.append(cur)
        cur = cur.__context__

    assert events == expected_events
    assert cur is None
    assert len(chain) == len(expected_chain)
    assert all(actual is expected for actual, expected in zip(chain, expected_chain))
    assert engine._engine_client is None
    assert engine._running is False
    assert engine_config.accelerator._slice_pg_wrapper is None


def test_vllm_engine_start_failure_after_client_creation_stops_client_before_pg():
    """If VLLMEngine.start fails after _start_async_llm_engine returns a client,
    cleanup stops the client before removing the TPU slice PG and a follow-up
    shutdown() is a no-op.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None

    events = []
    fake_wrapper = MagicMock()
    fake_wrapper.shutdown.side_effect = lambda: events.append("accelerator.shutdown")
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper

    fake_callback = MagicMock()
    fake_callback.run_callback = AsyncMock()
    fake_callback.ctx.run_init_node = False
    fake_callback.ctx.placement_group = MagicMock()
    llm_config._callback_instance = fake_callback

    fake_client = MagicMock()
    fake_client.shutdown.side_effect = lambda: events.append("engine_client.shutdown")
    fake_api_server = MagicMock(
        init_app_state=AsyncMock(side_effect=RuntimeError("app state boom"))
    )

    with (
        patch.object(
            engine,
            "_prepare_engine_config",
            return_value=(SimpleNamespace(), SimpleNamespace(), MagicMock()),
        ),
        patch.object(LLMConfig, "apply_checkpoint_info"),
        patch.object(engine, "_start_async_llm_engine", return_value=fake_client),
        patch.dict(
            sys.modules, {"vllm.entrypoints.openai.api_server": fake_api_server}
        ),
    ):
        with pytest.raises(RuntimeError, match="app state boom"):
            asyncio.run(engine.start())

    assert events == ["engine_client.shutdown", "accelerator.shutdown"]
    assert engine._engine_client is None
    assert engine._running is False
    assert engine_config.accelerator._slice_pg_wrapper is None
    assert llm_config._callback_instance is None

    asyncio.run(engine.shutdown())
    fake_client.shutdown.assert_called_once()
    fake_wrapper.shutdown.assert_called_once()


@pytest.mark.parametrize(
    "start_exc",
    [RuntimeError("init boom"), asyncio.CancelledError()],
)
def test_vllm_engine_start_failure_cleans_up_and_reraises(start_exc):
    """When VLLMEngine.start fails or is cancelled, it closes ZMQ resources,
    releases the TPU slice wrapper, clears the callback cache, and re-raises
    the original error even if token receiver cleanup raises.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    fake_wrapper = MagicMock()
    engine_config.accelerator._slice_pg_wrapper = fake_wrapper

    fake_callback = MagicMock()
    fake_callback.run_callback = AsyncMock(side_effect=start_exc)
    llm_config._callback_instance = fake_callback

    engine._token_receiver = MagicMock()
    engine._token_receiver.close = AsyncMock(side_effect=RuntimeError("close boom"))
    engine._lifecycle_publisher = MagicMock()

    with patch.dict(
        sys.modules,
        {"vllm.entrypoints.openai.api_server": MagicMock(init_app_state=MagicMock())},
    ):
        with pytest.raises(type(start_exc)):
            asyncio.run(engine.start())

    assert engine._running is False
    engine._lifecycle_publisher.close.assert_called_once()
    fake_wrapper.shutdown.assert_called_once()
    assert engine_config.accelerator._slice_pg_wrapper is None
    assert llm_config._callback_instance is None


def test_vllm_engine_start_failure_invalid_engine_kwargs_does_not_crash_shutdown():
    """When VLLMEngine.start fails inside from_llm_config before _engine_config
    is populated, teardown does not re-run from_llm_config, leaves _engine_config
    as None, and a subsequent shutdown() succeeds cleanly.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
        engine_kwargs={"totally_unknown_vllm_arg": 123},
    )
    engine = VLLMEngine(llm_config)
    assert llm_config._engine_config is None

    with (
        patch.object(
            VLLMEngineConfig,
            "from_llm_config",
            wraps=VLLMEngineConfig.from_llm_config,
        ) as spy_from_llm_config,
        patch(
            "ray.llm._internal.serve.engines.vllm.vllm_engine.logger.warning"
        ) as mock_warn,
        patch.dict(
            sys.modules,
            {
                "vllm.entrypoints.openai.api_server": MagicMock(
                    init_app_state=MagicMock()
                )
            },
        ),
    ):
        with pytest.raises(
            ValueError, match="Unknown engine argument: totally_unknown_vllm_arg"
        ):
            asyncio.run(engine.start())

        # Teardown must not re-invoke from_llm_config or log a secondary failure.
        assert spy_from_llm_config.call_count == 1
        assert llm_config._engine_config is None
        mock_warn.assert_not_called()

        # Subsequent shutdown (as called from LLMServer.__del__) must succeed cleanly.
        asyncio.run(engine.shutdown())
        assert spy_from_llm_config.call_count == 1
        assert llm_config._engine_config is None


def test_vllm_engine_early_start_failure_does_not_build_engine_config():
    """When VLLMEngine.start fails before get_engine_config is ever called
    (for example in setup_model_express), teardown leaves _engine_config as None
    and does not construct a fresh VLLMEngineConfig during shutdown.
    """
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    engine = VLLMEngine(llm_config)
    assert llm_config._engine_config is None

    vllm_mod = "ray.llm._internal.serve.engines.vllm.vllm_engine"
    with (
        patch(f"{vllm_mod}.is_model_express", return_value=True),
        patch(
            f"{vllm_mod}.setup_model_express",
            new=AsyncMock(side_effect=RuntimeError("model express boom")),
        ),
        patch.object(
            VLLMEngineConfig,
            "from_llm_config",
            wraps=VLLMEngineConfig.from_llm_config,
        ) as spy_from_llm_config,
        patch.dict(
            sys.modules,
            {
                "vllm.entrypoints.openai.api_server": MagicMock(
                    init_app_state=MagicMock()
                )
            },
        ),
    ):
        with pytest.raises(RuntimeError, match="model express boom"):
            asyncio.run(engine.start())

        assert spy_from_llm_config.call_count == 0
        assert llm_config._engine_config is None

        asyncio.run(engine.shutdown())
        assert spy_from_llm_config.call_count == 0
        assert llm_config._engine_config is None


def test_initialize_node_awaits_placement_group_ready():
    """initialize_node awaits ctx.placement_group.ready() before reading placement_group_table."""
    llm_config = LLMConfig(
        model_loading_config=ModelLoadingConfig(model_id="test-tpu-model"),
        accelerator_type="TPU-V6E",
        accelerator_config=TPUConfig(kind="tpu", topology="4x4"),
    )
    ready_called = False

    async def _fake_ready():
        nonlocal ready_called
        ready_called = True
        return True

    mock_pg = MagicMock()
    mock_pg.ready.side_effect = _fake_ready

    fake_callback = MagicMock()
    fake_callback.ctx.placement_group = mock_pg
    fake_callback.ctx.runtime_env = {}
    llm_config._callback_instance = fake_callback

    node_0 = "a" * 56
    node_1 = "b" * 56

    def _fake_pg_table(pg):
        assert (
            ready_called
        ), "placement_group.ready() must be awaited before table lookup"
        return {"bundles_to_node_id": {0: node_0, 1: node_1}}

    async def _fake_remote_call(_cfg):
        return "/tmp/model"

    mock_remote_fn = MagicMock()
    mock_remote_fn.options.return_value.remote.side_effect = _fake_remote_call

    with (
        patch(
            "ray.llm._internal.serve.utils.node_initialization_utils.ray.util.placement_group_table",
            side_effect=_fake_pg_table,
        ),
        patch(
            "ray.llm._internal.serve.utils.node_initialization_utils.ray.remote",
            return_value=mock_remote_fn,
        ),
    ):
        asyncio.run(initialize_node(llm_config))

    assert ready_called is True
    engine_config = llm_config.get_engine_config()
    assert engine_config is not None
    assert engine_config.hf_model_id == "/tmp/model"


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
