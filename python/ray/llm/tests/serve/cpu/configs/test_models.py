import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pydantic
import pytest

from ray.llm._internal.common.utils.download_utils import NodeModelDownloadable
from ray.llm._internal.serve.core.configs.accelerators import (
    CPUAccelerator,
    CPUConfig,
    GPUAccelerator,
    GPUConfig,
    TPUAccelerator,
    TPUConfig,
)
from ray.llm._internal.serve.core.configs.llm_config import (
    LLMConfig,
    LoraConfig,
    ModelLoadingConfig,
)
from ray.llm._internal.serve.engines.vllm.vllm_models import VLLMEngineConfig

CONFIG_DIRS_PATH = str(Path(__file__).parent / "configs")


class TestModelConfig:
    def test_construction(self):
        """Test construct an LLMConfig doesn't error out and has correct attributes."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="llm_model_id",
            ),
            accelerator_type="A100-40G",  # Dash instead of underscore when specifying accelerator type
            deployment_config={
                "autoscaling_config": {
                    "min_replicas": 3,
                    "max_replicas": 7,
                }
            },
        )
        assert llm_config.deployment_config["autoscaling_config"]["min_replicas"] == 3
        assert llm_config.deployment_config["autoscaling_config"]["max_replicas"] == 7
        assert llm_config.model_loading_config.model_id == "llm_model_id"
        assert llm_config.accelerator_type == "A100-40G"

    def test_construction_requires_model_loading_config(self):
        """Test that constructing an LLMConfig without model_loading_config errors out"""
        with pytest.raises(
            pydantic.ValidationError,
        ):
            LLMConfig(
                accelerator_type="L4",
            )

    def test_accelerator_type_optional(self):
        """Test that accelerator_type is optional when initializing LLMConfig."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model")
        )
        assert llm_config.model_loading_config.model_id == "test_model"
        assert llm_config.accelerator_type is None

    def test_invalid_accelerator_type(self):
        """Test that invalid accelerator types raise validation errors."""
        with pytest.raises(pydantic.ValidationError):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_type="INVALID_GPU",  # Invalid string value
            )

        # Test invalid numeric value
        with pytest.raises(pydantic.ValidationError):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_type=123,  # Must be a string
            )

        # Test that underscore is not supported in accelerator type
        with pytest.raises(pydantic.ValidationError):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_type="A100_40G",  # Should use A100-40G instead
            )

    def test_model_loading_config_forbids_extra_fields(self):
        """Test that ModelLoadingConfig rejects extra fields."""

        with pytest.raises(pydantic.ValidationError, match="engine_kwargs"):
            ModelLoadingConfig(
                model_id="test_model",
                model_source="test_source",
                engine_kwargs={"max_model_len": 8000},  # This should be rejected
            )

        valid_config = ModelLoadingConfig(
            model_id="test_model", model_source="test_source"
        )
        assert valid_config.model_id == "test_model"
        assert valid_config.model_source == "test_source"

    def test_invalid_generation_config(self, disable_placement_bundles):
        """Test that passing an invalid generation_config raises an error."""
        with pytest.raises(
            pydantic.ValidationError,
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_type="L4",
                generation_config="invalid_config",  # Should be a dictionary, not a string
            )

    def test_deployment_type_checking(self, disable_placement_bundles):
        """Test that deployment config type checking works."""
        with pytest.raises(
            pydantic.ValidationError,
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                deployment_config={
                    "max_ongoing_requests": -1,
                },
                accelerator_type="L4",
            )

    def test_autoscaling_type_checking(self, disable_placement_bundles):
        """Test that autoscaling config type checking works."""
        with pytest.raises(
            pydantic.ValidationError,
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                deployment_config={
                    "autoscaling_config": {
                        "min_replicas": -1,
                    },
                },
                accelerator_type="L4",
            )

    def test_deployment_unset_fields_are_not_included(self, disable_placement_bundles):
        """Test that unset fields are not included in the deployment config."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_type="L4",
        )
        assert "max_ongoing_requests" not in llm_config.deployment_config
        assert "graceful_shutdown_timeout_s" not in llm_config.deployment_config

    def test_autoscaling_unset_fields_are_not_included(self, disable_placement_bundles):
        """Test that unset fields are not included in the autoscaling config."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            deployment_config={
                "autoscaling_config": {
                    "min_replicas": 3,
                    "max_replicas": 7,
                },
            },
            accelerator_type="L4",
        )
        assert (
            "metrics_interval_s"
            not in llm_config.deployment_config["autoscaling_config"]
        )
        assert (
            "upscaling_factor" not in llm_config.deployment_config["autoscaling_config"]
        )

    def test_engine_config_cached(self):
        """Test that the engine config is cached and not recreated when calling
        get_engine_config so the attributes on the engine will be persisted."""

        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="llm_model_id",
            ),
        )
        old_engine_config = llm_config.get_engine_config()
        old_engine_config.hf_model_id = "fake_hf_model_id"
        new_engine_config = llm_config.get_engine_config()
        assert new_engine_config is old_engine_config

    def test_remote_model_source_uses_model_id_as_hf_model_id(self):
        """A remote model_source must not leak its URI into hf_model_id.

        Using the URI verbatim propagates the scheme and slashes into the HF
        cache directory name (e.g. ``models--s3:----bucket--...``). The URI
        should instead be carried by mirror_config while hf_model_id falls back
        to the user-supplied model_id.
        """
        bucket_uri = "s3://my-bucket/my-model"
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="llm_model_id",
                model_source=bucket_uri,
            ),
        )
        engine_config = llm_config.get_engine_config()
        assert engine_config.hf_model_id == "llm_model_id"
        assert engine_config.mirror_config is not None
        assert engine_config.mirror_config.bucket_uri == bucket_uri

    def test_streaming_load_format_falls_back_to_mirror_uri(self):
        """Streaming load formats skip local download, so hf_model_id
        falls back to mirror_config.bucket_uri instead of the alias."""
        from ray.llm._internal.serve.engines.vllm.vllm_engine import (
            _resolve_hf_model_id_from_mirror,
        )

        bucket_uri = "s3://my-bucket/my-model"
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="qwen-0.5b",
                model_source=bucket_uri,
            ),
            engine_kwargs=dict(load_format="runai_streamer"),
        )
        engine_config = llm_config.get_engine_config()
        assert engine_config.hf_model_id == "qwen-0.5b"

        with patch(
            "ray.llm._internal.common.utils.download_utils.get_model_location_on_disk",
            side_effect=lambda model_id: model_id,
        ):
            _resolve_hf_model_id_from_mirror(engine_config)

        assert engine_config.hf_model_id == bucket_uri

    def test_streaming_load_format_prefers_local_path_if_already_downloaded(self):
        """If a local path IS resolved, it should still win over the mirror
        URI fallback."""
        from ray.llm._internal.serve.engines.vllm.vllm_engine import (
            _resolve_hf_model_id_from_mirror,
        )

        local_path = "/tmp/fake/local/model/path"
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="qwen-0.5b",
                model_source="s3://my-bucket/my-model",
            ),
            engine_kwargs=dict(load_format="runai_streamer"),
        )
        engine_config = llm_config.get_engine_config()

        with patch(
            "ray.llm._internal.common.utils.download_utils.get_model_location_on_disk",
            return_value=local_path,
        ):
            _resolve_hf_model_id_from_mirror(engine_config)

        assert engine_config.hf_model_id == local_path

    def test_non_streaming_load_format_unaffected_by_mirror_fallback(self):
        """Without a streaming load_format, if nothing was downloaded yet,
        hf_model_id stays as the alias -- the new fallback must not kick in
        outside the streaming-format case."""
        from ray.llm._internal.serve.engines.vllm.vllm_engine import (
            _resolve_hf_model_id_from_mirror,
        )

        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="qwen-0.5b",
                model_source="s3://my-bucket/my-model",
            ),
        )
        engine_config = llm_config.get_engine_config()

        with patch(
            "ray.llm._internal.common.utils.download_utils.get_model_location_on_disk",
            side_effect=lambda model_id: model_id,
        ):
            _resolve_hf_model_id_from_mirror(engine_config)

        assert engine_config.hf_model_id == "qwen-0.5b"

    def test_streaming_load_format_with_empty_bucket_uri_keeps_alias(self):
        """An empty/falsy bucket_uri must not overwrite hf_model_id."""
        from ray.llm._internal.serve.engines.vllm.vllm_engine import (
            _resolve_hf_model_id_from_mirror,
        )

        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="qwen-0.5b",
                model_source="s3://my-bucket/my-model",
            ),
            engine_kwargs=dict(load_format="runai_streamer"),
        )
        engine_config = llm_config.get_engine_config()
        engine_config.mirror_config.bucket_uri = ""

        with patch(
            "ray.llm._internal.common.utils.download_utils.get_model_location_on_disk",
            side_effect=lambda model_id: model_id,
        ):
            _resolve_hf_model_id_from_mirror(engine_config)

        assert engine_config.hf_model_id == "qwen-0.5b"

    def test_hf_model_source_used_as_hf_model_id(self):
        """A plain HuggingFace model_source is used directly as hf_model_id."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="llm_model_id",
                model_source="facebook/opt-1.3b",
            ),
        )
        engine_config = llm_config.get_engine_config()
        assert engine_config.hf_model_id == "facebook/opt-1.3b"
        assert engine_config.mirror_config is None

    def test_no_model_source_falls_back_to_model_id(self):
        """With no model_source, hf_model_id falls back to model_id."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="llm_model_id",
            ),
        )
        engine_config = llm_config.get_engine_config()
        assert engine_config.hf_model_id == "llm_model_id"
        assert engine_config.mirror_config is None

    def test_experimental_configs(self):
        """Test that `experimental_configs` can be used."""
        # Test with a valid dictionary can be used.
        experimental_configs = {
            "experimental_feature1": "value1",
            "experimental_feature2": "value2",
        }
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(
                model_id="llm_model_id",
            ),
            experimental_configs=experimental_configs,
        )
        assert llm_config.experimental_configs == experimental_configs

        # test with invalid dictionary will raise a validation error.
        with pytest.raises(
            pydantic.ValidationError,
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(
                    model_id="llm_model_id",
                ),
                experimental_configs={123: "value1"},
            )

    def test_log_engine_metrics_disable_log_stats_validation(self):
        """Test that log_engine_metrics=True prevents disable_log_stats=True."""
        with pytest.raises(
            pydantic.ValidationError,
            match="disable_log_stats cannot be set to True when log_engine_metrics is enabled",
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                log_engine_metrics=True,
                engine_kwargs={"disable_log_stats": True},
            )

    @pytest.mark.parametrize(
        "load_format,expected_download_model",
        [
            ("runai_streamer", NodeModelDownloadable.NONE),
            ("runai_streamer_sharded", NodeModelDownloadable.NONE),
            ("tensorizer", NodeModelDownloadable.NONE),
            (None, NodeModelDownloadable.MODEL_AND_TOKENIZER),
        ],
    )
    def test_load_format_callback_context(self, load_format, expected_download_model):
        """Test that different load_format values set correct worker_node_download_model in callback context."""
        engine_kwargs = {"load_format": load_format} if load_format is not None else {}

        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            engine_kwargs=engine_kwargs,
        )

        # Get the callback instance which should trigger the context setup
        callback = llm_config.get_or_create_callback()

        # Check that the callback context has the correct worker_node_download_model value
        assert hasattr(callback, "ctx"), "Callback should have ctx attribute"
        assert callback.ctx.worker_node_download_model == expected_download_model


class TestFieldValidators:
    """Test the field validators for dict validation."""

    def test_model_loading_config_dict_validation(self):
        """Test that model_loading_config accepts and validates dict input."""
        config_dict = {"model_id": "microsoft/DialoGPT-medium"}

        llm_config = LLMConfig(model_loading_config=config_dict, llm_engine="vLLM")

        assert isinstance(llm_config.model_loading_config, ModelLoadingConfig)
        assert llm_config.model_loading_config.model_id == "microsoft/DialoGPT-medium"

    def test_model_loading_config_validation_error(self):
        """Test that invalid dict raises proper validation error."""
        with pytest.raises(pydantic.ValidationError) as exc_info:
            LLMConfig(
                model_loading_config={"invalid_field": "value"}, llm_engine="vLLM"
            )

        assert "Invalid model_loading_config" in str(exc_info.value)

    def test_lora_config_dict_validation(self):
        """Test that lora_config accepts and validates dict input."""
        llm_config = LLMConfig(
            model_loading_config={"model_id": "test"},
            lora_config=None,
            llm_engine="vLLM",
        )

        assert llm_config.lora_config is None

        lora_dict = {
            "dynamic_lora_loading_path": "s3://bucket/lora",
            "max_num_adapters_per_replica": 8,
        }

        llm_config2 = LLMConfig(
            model_loading_config={"model_id": "test"},
            lora_config=lora_dict,
            llm_engine="vLLM",
        )

        assert isinstance(llm_config2.lora_config, LoraConfig)
        assert llm_config2.lora_config.max_num_adapters_per_replica == 8
        assert llm_config2.lora_config.dynamic_lora_loading_path == "s3://bucket/lora"

    def test_lora_config_validation_error(self):
        """Test that invalid lora config dict raises proper validation error."""
        with pytest.raises(pydantic.ValidationError) as exc_info:
            LLMConfig(
                model_loading_config={"model_id": "test"},
                lora_config={"max_num_adapters_per_replica": "invalid_string"},
                llm_engine="vLLM",
            )

        assert "Invalid lora_config" in str(exc_info.value)


class TestAcceleratorConfigLogic:
    """Test the accelerator_config logic and its interaction with accelerator_type."""

    def test_accelerator_config_field_basic(self):
        """Test that accelerator_config field works with basic values."""
        # Test CPU config
        llm_config_cpu = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_config={"kind": "cpu"},
        )
        assert llm_config_cpu.accelerator_config.kind == "cpu"
        engine_config = llm_config_cpu.get_engine_config()
        assert engine_config.accelerator_config.kind == "cpu"

        # Test GPU config
        llm_config_gpu = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_config={"kind": "gpu"},
        )
        assert llm_config_gpu.accelerator_config.kind == "gpu"
        engine_config_gpu = llm_config_gpu.get_engine_config()
        assert engine_config_gpu.accelerator_config.kind == "gpu"

    def test_accelerator_type_with_cpu_config_raises_error(self):
        """Test that accelerator_type with CPU config raises a validation error."""
        with pytest.raises(
            pydantic.ValidationError,
            match="accelerator_type='L4' cannot be used with CPU-only configurations",
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_config={"kind": "cpu"},
                accelerator_type="L4",
            )

    def test_accelerator_type_with_cpu_only_placement_group_raises_error(self):
        """Test that accelerator_type with CPU-only placement_group_config raises error."""
        with pytest.raises(
            pydantic.ValidationError,
            match="accelerator_type='L4' cannot be used with CPU-only configurations",
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_type="L4",
                placement_group_config={"bundles": [{"CPU": 4}]},
            )

    def test_accelerator_type_with_empty_bundles_raises_error(self):
        """Test that accelerator_type with empty bundles list raises error."""
        with pytest.raises(
            pydantic.ValidationError,
            match="accelerator_type='L4' cannot be used with CPU-only configurations",
        ):
            LLMConfig(
                model_loading_config=ModelLoadingConfig(model_id="test_model"),
                accelerator_type="L4",
                placement_group_config={"bundles": []},
            )

    def test_accelerator_type_with_gpu_placement_group_succeeds(self):
        """Test that accelerator_type with GPU-containing placement_group_config succeeds."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_type="L4",
            placement_group_config={"bundles": [{"GPU": 1, "CPU": 4}]},
        )
        assert llm_config.accelerator_type == "L4"

    def test_accelerator_type_with_gpu_config_succeeds(self):
        """Test that accelerator_type with GPU config succeeds."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_type="L4",
            accelerator_config={"kind": "gpu"},
        )
        assert llm_config.accelerator_type == "L4"
        engine_config = llm_config.get_engine_config()
        assert engine_config.accelerator_type == "L4"

    def test_vllm_engine_config_accelerator_type_with_cpu_config_raises_error(self):
        """Test that VLLMEngineConfig rejects accelerator_type with CPU config."""
        with pytest.raises(
            pydantic.ValidationError,
            match="accelerator_type='L4' cannot be used with CPU-only configurations",
        ):
            VLLMEngineConfig(
                model_id="test-model",
                accelerator_type="L4",
                accelerator_config=CPUConfig(kind="cpu"),
            )

    def test_vllm_engine_config_accelerator_type_with_gpu_config_succeeds(self):
        """Test that VLLMEngineConfig accepts accelerator_type with GPU config."""
        engine_config = VLLMEngineConfig(
            model_id="test-model",
            accelerator_type="L4",
            accelerator_config=GPUConfig(kind="gpu"),
        )

        assert engine_config.accelerator_type == "L4"

    def test_llm_config_accelerator_type_hardware_mismatch(self):
        """Test that passing a GPU accelerator_type with a TPU config raises an error."""
        with pytest.raises(
            pydantic.ValidationError,
            match="Hardware mismatch",
        ):
            LLMConfig(
                model_loading_config={"model_id": "test_model"},
                accelerator_type="L4",
                accelerator_config={"kind": "tpu", "topology": "4x4"},
            )

    def test_engine_config_infers_tpu_from_accelerator_type_string(self):
        """Test that the engine config infers a TPU backend directly from the accelerator_type string."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model"),
            accelerator_type="TPU-V6E",
        )

        # Validate engine correctly inferred the TPU backend
        engine_config = llm_config.get_engine_config()

        assert isinstance(engine_config.accelerator, TPUAccelerator)
        assert engine_config.accelerator_type == "TPU-V6E"

    def test_requires_deferred_placement_group(self):
        """Test that requires_deferred_placement_group correctly identifies deferred PG requirements."""
        cpu_accel = CPUAccelerator()
        assert cpu_accel.requires_deferred_placement_group is False

        gpu_accel = GPUAccelerator()
        assert gpu_accel.requires_deferred_placement_group is False

        tpu_accel_no_topo = TPUAccelerator(TPUConfig(kind="tpu"))
        assert tpu_accel_no_topo.requires_deferred_placement_group is False

        tpu_accel_with_topo = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))
        assert tpu_accel_with_topo.requires_deferred_placement_group is True

    @pytest.mark.parametrize(
        "topology,num_devices,accelerator_type_str,expected_bundles_count,expected_chips_per_host",
        [
            ("1x1", 1, "TPU-V6E", 1, 1),
            ("1x1", 1, "TPU-V7X", 1, 1),
            ("4x4", 16, "TPU-V6E", 4, 4),
            ("2x2x2", 8, "TPU-V5P", 2, 4),
            ("2x2", 4, "TPU-V5LITEPOD", 1, 4),
            ("2x2x1", 4, "TPU-V4", 1, 4),
            ("2x4", 8, "TPU-V6E", 1, 8),
        ],
    )
    def test_default_bundles_topology(
        self,
        topology,
        num_devices,
        accelerator_type_str,
        expected_bundles_count,
        expected_chips_per_host,
    ):
        """Test that different topologies return correct per-host bundles."""
        tpu_accel = TPUAccelerator(TPUConfig(kind="tpu", topology=topology))
        bundles = tpu_accel.default_bundles(
            num_devices=num_devices, accelerator_type_str=accelerator_type_str
        )

        assert len(bundles) == expected_bundles_count
        for bundle in bundles:
            assert bundle["TPU"] == expected_chips_per_host
            assert f"accelerator_type:{accelerator_type_str}" in bundle

    def test_default_bundles_topology_missing_accelerator_type_raises(self):
        """Test that ValueError is raised when topology is present but accelerator type is missing."""
        tpu_accel = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))
        with pytest.raises(
            ValueError,
            match="`accelerator_type` must be specified when `topology` is present",
        ):
            tpu_accel.default_bundles(num_devices=16, accelerator_type_str=None)

    def test_default_bundles_topology_non_multiple_num_devices_raises(self):
        """Test that ValueError is raised when num_devices is not a multiple of tpu_resources_per_host."""
        tpu_accel = TPUAccelerator(TPUConfig(kind="tpu", topology="4x4"))
        with pytest.raises(
            ValueError, match="must be a multiple of tpu_resources_per_host"
        ):
            tpu_accel.default_bundles(num_devices=6, accelerator_type_str="TPU-V6E")

    def test_tpu_config_positive_field_validation(self):
        """chips_per_vm and tpu_resource_per_chip reject non-positive values."""
        with pytest.raises(pydantic.ValidationError):
            TPUConfig(kind="tpu", topology="2x4", chips_per_vm=0)
        with pytest.raises(pydantic.ValidationError):
            TPUConfig(kind="tpu", topology="2x4", chips_per_vm=-4)
        with pytest.raises(pydantic.ValidationError):
            TPUConfig(kind="tpu", topology="2x2x1", tpu_resource_per_chip=0)
        with pytest.raises(pydantic.ValidationError):
            TPUConfig(kind="tpu", topology="2x2x1", tpu_resource_per_chip=-2)

    def test_tpu_config_rejects_topology_dependent_fields_without_topology(self):
        """chips_per_vm and tpu_resource_per_chip require topology to be set."""
        with pytest.raises(
            pydantic.ValidationError, match="chips_per_vm.*requires.*topology"
        ):
            TPUConfig(kind="tpu", chips_per_vm=4)
        with pytest.raises(
            pydantic.ValidationError, match="tpu_resource_per_chip.*requires.*topology"
        ):
            TPUConfig(kind="tpu", tpu_resource_per_chip=2)

    def test_default_bundles_respects_tpu_resource_per_chip_and_env(self, monkeypatch):
        """default_bundles honors RAY_TPU_RESOURCE_PER_CHIP and explicit TPUConfig overrides."""
        # Unset env var defaults to rpc=1 (never assumes 8 for v7x).
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        v7x_default = TPUAccelerator(TPUConfig(kind="tpu", topology="2x2x1"))
        bundles = v7x_default.default_bundles(
            num_devices=4, accelerator_type_str="TPU-V7X"
        )
        assert bundles == [{"TPU": 4, "accelerator_type:TPU-V7X": 0.001}]

        # Env var rpc=2 scales logical TPU resources per host to 8 (4 chips * 2).
        monkeypatch.setenv("RAY_TPU_RESOURCE_PER_CHIP", "2")
        v7x_env = TPUAccelerator(TPUConfig(kind="tpu", topology="2x2x2"))
        bundles = v7x_env.default_bundles(
            num_devices=16, accelerator_type_str="TPU-V7X"
        )
        assert bundles == [
            {"TPU": 8, "accelerator_type:TPU-V7X": 0.001},
            {"TPU": 8, "accelerator_type:TPU-V7X": 0.001},
        ]
        with pytest.raises(
            ValueError, match="must be a multiple of tpu_resources_per_host \\(8\\)"
        ):
            v7x_env.default_bundles(num_devices=12, accelerator_type_str="TPU-V7X")

        # Explicit tpu_resource_per_chip=1 overrides RAY_TPU_RESOURCE_PER_CHIP=2.
        v7x_explicit_one = TPUAccelerator(
            TPUConfig(kind="tpu", topology="2x2x2", tpu_resource_per_chip=1)
        )
        bundles = v7x_explicit_one.default_bundles(
            num_devices=8, accelerator_type_str="TPU-V7X"
        )
        assert bundles == [
            {"TPU": 4, "accelerator_type:TPU-V7X": 0.001},
            {"TPU": 4, "accelerator_type:TPU-V7X": 0.001},
        ]

        # Explicit tpu_resource_per_chip=2 overrides unset env var.
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        v7x_explicit_two = TPUAccelerator(
            TPUConfig(kind="tpu", topology="2x2x1", tpu_resource_per_chip=2)
        )
        bundles = v7x_explicit_two.default_bundles(
            num_devices=8, accelerator_type_str="TPU-V7X"
        )
        assert bundles == [{"TPU": 8, "accelerator_type:TPU-V7X": 0.001}]

    def test_default_bundles_respects_chips_per_vm(self, monkeypatch):
        """chips_per_vm overrides inferred host chip count for ambiguous topologies."""
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        # v6e 2x4 defaults to 1 VM x 8 chips; chips_per_vm=4 splits into 2 VMs x 4 chips.
        accel = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4", chips_per_vm=4))
        bundles = accel.default_bundles(num_devices=8, accelerator_type_str="TPU-V6E")
        assert bundles == [
            {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
            {"TPU": 4, "accelerator_type:TPU-V6E": 0.001},
        ]

    @pytest.mark.parametrize(
        "accelerator_type_str,topology,rpc",
        [
            ("TPU-V6E", "2x4", 2),
            ("TPU-V6E", "4x4", 2),
            ("TPU-V5LITEPOD", "2x4", 2),
            ("TPU-V5LITEPOD", "4x4", 2),
            ("TPU-V7X", "2x2x1", 3),
        ],
    )
    def test_default_bundles_rejects_rpc_exceeding_cores_per_chip(
        self, monkeypatch, accelerator_type_str, topology, rpc
    ):
        """tpu_resource_per_chip values exceeding cores per chip for the TPU generation raise ValueError."""
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        accel = TPUAccelerator(
            TPUConfig(kind="tpu", topology=topology, tpu_resource_per_chip=rpc)
        )
        with pytest.raises(ValueError, match="exceeds the .* core\\(s\\) per chip"):
            accel.default_bundles(
                num_devices=4, accelerator_type_str=accelerator_type_str
            )

    def test_default_bundles_rejects_env_rpc_exceeding_cores_per_chip(
        self, monkeypatch
    ):
        """RAY_TPU_RESOURCE_PER_CHIP=2 is rejected for single-core generations like v6e."""
        monkeypatch.setenv("RAY_TPU_RESOURCE_PER_CHIP", "2")
        accel = TPUAccelerator(TPUConfig(kind="tpu", topology="2x4"))
        with pytest.raises(ValueError, match="exceeds the 1 core\\(s\\) per chip"):
            accel.default_bundles(num_devices=8, accelerator_type_str="TPU-V6E")

    @pytest.mark.parametrize(
        "accelerator_type_str,topology,chips_per_vm,num_devices",
        [
            # Non-divisor of 8 chips in 2x4
            ("TPU-V6E", "2x4", 3, 4),
            ("TPU-V6E", "2x4", 5, 4),
            # chips_per_vm larger than total chips in 1x1
            ("TPU-V6E", "1x1", 8, 4),
        ],
    )
    def test_default_bundles_rejects_non_divisible_chips_per_vm(
        self, monkeypatch, accelerator_type_str, topology, chips_per_vm, num_devices
    ):
        """chips_per_vm values that do not evenly divide topology chips raise ValueError."""
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        accel = TPUAccelerator(
            TPUConfig(kind="tpu", topology=topology, chips_per_vm=chips_per_vm)
        )
        with pytest.raises(ValueError, match="must evenly divide total chips"):
            accel.default_bundles(
                num_devices=num_devices, accelerator_type_str=accelerator_type_str
            )

    @pytest.mark.parametrize(
        "accelerator_type_str,topology,chips_per_vm,rpc,num_devices",
        [
            # 8 chips/vm * 2 rpc = 16 logical TPUs per host (not in TPU_VALID_CHIP_OPTIONS)
            ("TPU-V7X", "2x2x2", 8, 2, 16),
            # 16 chips/vm on 4x4 = 16 TPUs per host (not in TPU_VALID_CHIP_OPTIONS)
            ("TPU-V6E", "4x4", 16, 1, 16),
            # Sub-host odd logical request (3) is not in TPU_VALID_CHIP_OPTIONS
            ("TPU-V7X", "2x2x1", None, 2, 3),
        ],
    )
    def test_default_bundles_rejects_invalid_tpu_request_quantities(
        self,
        monkeypatch,
        accelerator_type_str,
        topology,
        chips_per_vm,
        rpc,
        num_devices,
    ):
        """Invalid host or per-bundle TPU quantities raise ValueError."""
        monkeypatch.delenv("RAY_TPU_RESOURCE_PER_CHIP", raising=False)
        accel = TPUAccelerator(
            TPUConfig(
                kind="tpu",
                topology=topology,
                chips_per_vm=chips_per_vm,
                tpu_resource_per_chip=rpc,
            )
        )
        with pytest.raises(ValueError, match="not a supported chip configuration"):
            accel.default_bundles(
                num_devices=num_devices, accelerator_type_str=accelerator_type_str
            )


class TestCheckpointInfo:
    def test_apply_checkpoint_info_uses_autoconfig_and_threads_trust_remote_code(self):
        """apply_checkpoint_info uses AutoConfig (not PretrainedConfig) and forwards
        trust_remote_code to every HF config load call."""
        llm_config = LLMConfig(
            model_loading_config=ModelLoadingConfig(model_id="test_model")
        )
        mock_hf_config = MagicMock(spec=["architectures", "vision_config"])
        mock_hf_config.architectures = ["LlavaForCausalLM"]

        with patch(
            "transformers.AutoConfig.from_pretrained", return_value=mock_hf_config
        ) as mock_auto:
            llm_config.apply_checkpoint_info("vision/model", trust_remote_code=True)

        assert all(
            call.kwargs["trust_remote_code"] is True
            for call in mock_auto.call_args_list
        )
        assert llm_config._supports_vision is True
        assert llm_config._model_architecture == "LlavaForCausalLM"


class TestApplyCheckpointInfo:
    """Test that apply_checkpoint_info derives capabilities from the HF config."""

    @pytest.fixture
    def mock_hf_config(self):
        hf_config = MagicMock()
        hf_config.architectures = ["Qwen2ForCausalLM"]
        del hf_config.vision_config
        return hf_config

    def _make_llm_config(self, model_id="org/model"):
        return LLMConfig(model_loading_config=ModelLoadingConfig(model_id=model_id))

    @patch("transformers.AutoConfig.from_pretrained")
    def test_uses_provided_hf_config_without_reloading(
        self, mock_from_pretrained, mock_hf_config
    ):
        config = self._make_llm_config()

        config.apply_checkpoint_info("org/repo:Q5_K_M", hf_config=mock_hf_config)

        mock_from_pretrained.assert_not_called()
        assert config._model_architecture == "Qwen2ForCausalLM"
        assert config._supports_vision is False

    def test_detects_vision_from_provided_hf_config(self, mock_hf_config):
        mock_hf_config.vision_config = MagicMock()
        config = self._make_llm_config()

        config.apply_checkpoint_info("org/repo", hf_config=mock_hf_config)

        assert config._supports_vision is True

    @patch("transformers.AutoConfig.from_pretrained")
    def test_falls_back_to_loading_from_path(
        self, mock_from_pretrained, mock_hf_config
    ):
        mock_from_pretrained.return_value = mock_hf_config
        config = self._make_llm_config()

        config.apply_checkpoint_info("org/plain-model")

        mock_from_pretrained.assert_called_once()
        assert mock_from_pretrained.call_args.args[0] == "org/plain-model"
        assert config._model_architecture == "Qwen2ForCausalLM"

    @patch("transformers.AutoConfig.from_pretrained")
    def test_load_failure_raises_value_error(self, mock_from_pretrained):
        mock_from_pretrained.side_effect = OSError("no config.json")
        config = self._make_llm_config()

        with pytest.raises(ValueError, match="Failed to load Hugging Face config"):
            config.apply_checkpoint_info("org/missing-model")


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
