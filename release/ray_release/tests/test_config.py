import copy
import sys

import pytest
import yaml

from ray_release.config import (
    CLOUD_ID_TO_NAME,
    _substitute_variable,
    get_test_cloud_name,
    load_schema_file,
    parse_test_definition,
    read_and_validate_release_test_collection,
    validate_cluster_compute,
    validate_test,
)
from ray_release.exception import ReleaseTestConfigError
from ray_release.test import Test

_TEST_COLLECTION_FILES = [
    "release/release_tests.yaml",
    "release/release_data_tests.yaml",
    "release/release_multimodal_inference_benchmarks_tests.yaml",
    "release/ray_release/tests/test_collection_data.yaml",
]

VALID_TEST = {
    "name": "validation_test",
    "group": "validation_group",
    "working_dir": "validation_dir",
    "python": "3.11",
    "frequency": "nightly",
    "team": "release",
    "cluster": {
        "byod": {"type": "gpu-cu130"},
        "cluster_compute": "tpl_cpu_small.yaml",
        "autosuspend_mins": 10,
    },
    "run": {
        "timeout": 100,
        "script": "python validate.py",
        "wait_for_nodes": {"num_nodes": 2, "timeout": 100},
        "type": "client",
    },
    "smoke_test": {"run": {"timeout": 20}, "frequency": "nightly"},
    "alert": "default",
}


def test_parse_test_definition():
    """
    Unit test for the ray_release.config.parse_test_definition function. In particular,
    we check that the code correctly parse a test definition that have the 'variations'
    field.
    """
    test_definitions = yaml.safe_load(
        """
        - name: sample_test
          working_dir: sample_dir
          frequency: nightly
          team: sample
          cluster:
            byod:
              type: gpu-cu130
            cluster_compute: compute.yaml
          run:
            timeout: 100
            script: python script.py
          variations:
            - __suffix__: aws
            - __suffix__: gce
              cluster:
                cluster_compute: compute_gce.yaml
    """
    )
    # Check that parsing returns two tests, one for each variation (aws and gce). Check
    # that both tests are valid, and their fields are populated correctly
    tests = parse_test_definition(test_definitions)
    aws_test = tests[0]
    gce_test = tests[1]
    schema = load_schema_file()
    assert not validate_test(aws_test, schema)
    assert not validate_test(gce_test, schema)
    assert aws_test["name"] == "sample_test.aws"
    assert gce_test["cluster"]["cluster_compute"] == "compute_gce.yaml"
    assert gce_test["cluster"]["byod"]["type"] == "gpu-cu130"
    invalid_test_definition = test_definitions[0]
    # Intentionally make the test definition invalid by create an empty 'variations'
    # field. Check that the parser throws exception at runtime
    invalid_test_definition["variations"] = []
    with pytest.raises(ReleaseTestConfigError):
        parse_test_definition([invalid_test_definition])
    # Intentionally make the test definition invalid by making one 'variation' entry
    # missing the __suffix__ entry. Check that the parser throws exception at runtime
    invalid_test_definition["variations"] = [{"__suffix__": "aws"}, {}]
    with pytest.raises(ReleaseTestConfigError):
        parse_test_definition([invalid_test_definition])


def test_parse_test_definition_with_python_version():
    """
    Unit test for the ray_release.config.parse_test_definition function. In particular,
    we check that the code correctly parse a test definition that have the 'variations' & 'python'
    field.
    """
    test_definitions = yaml.safe_load(
        """
        - name: sample_test
          working_dir: sample_dir
          frequency: nightly
          team: sample
          python: "3.11"
          cluster:
            byod:
              type: torch-cu128
            cluster_compute: compute.yaml
          run:
            timeout: 100
            script: python script.py
          variations:
            - __suffix__: aws
            - __suffix__: gce
              cluster:
                cluster_compute: compute_gce.yaml
    """
    )
    # Check that parsing returns two tests, one for each variation (aws and gce). Check
    # that both tests are valid, and their fields are populated correctly
    tests = parse_test_definition(test_definitions)
    aws_test = tests[0]
    gce_test = tests[1]
    schema = load_schema_file()
    assert not validate_test(aws_test, schema)
    assert not validate_test(gce_test, schema)
    assert aws_test["name"] == "sample_test.aws"
    assert gce_test["cluster"]["cluster_compute"] == "compute_gce.yaml"
    assert gce_test["cluster"]["byod"]["type"] == "torch-cu128"
    invalid_test_definition = test_definitions[0]
    # Intentionally make the test definition invalid by create an empty 'variations'
    # field. Check that the parser throws exception at runtime
    invalid_test_definition["variations"] = []
    with pytest.raises(ReleaseTestConfigError):
        parse_test_definition([invalid_test_definition])
    # Intentionally make the test definition invalid by making one 'variation' entry
    # missing the __suffix__ entry. Check that the parser throws exception at runtime
    invalid_test_definition["variations"] = [{"__suffix__": "aws"}, {}]
    with pytest.raises(ReleaseTestConfigError):
        parse_test_definition([invalid_test_definition])


def test_parse_test_definition_with_defaults():
    test_definitions = yaml.safe_load(
        """
        - name: DEFAULTS
          working_dir: default_working_dir
        - name: sample_test_with_default_working_dir
          frequency: nightly
          team: sample
          cluster:
            byod:
              type: gpu-cu130
            cluster_compute: compute.yaml
          run:
            timeout: 100
            script: python script.py
        - name: sample_test_with_overridden_working_dir
          working_dir: overridden_working_dir
          frequency: nightly
          team: sample
          cluster:
            byod:
              type: gpu-cu130
            cluster_compute: compute.yaml
          run:
            timeout: 100
            script: python script.py
    """
    )
    test_with_default, test_with_override = parse_test_definition(test_definitions)
    schema = load_schema_file()
    assert not validate_test(test_with_default, schema)
    assert not validate_test(test_with_override, schema)
    assert test_with_default["working_dir"] == "default_working_dir"
    assert test_with_override["working_dir"] == "overridden_working_dir"


def test_parse_test_definition_with_matrix_and_variations_raises():
    # Matrix and variations are mutually exclusive.
    test_definitions = yaml.safe_load(
        """
        - name: test
          frequency: nightly
          team: team
          working_dir: sample_dir
          cluster:
            byod:
              type: gpu-cu130
            cluster_compute: "{{os}}.yaml"
          matrix:
            setup:
              os: [windows, linux]
          run:
            timeout: 100
            script: python script.py
          variations:
            - __suffix__: amd64
            - __suffix__: arm64
    """
    )
    with pytest.raises(ReleaseTestConfigError):
        parse_test_definition(test_definitions)


def test_parse_test_definition_with_matrix_and_adjustments():
    test_definitions = yaml.safe_load(
        """
        - name: "test-{{compute}}-{{arg}}"
          matrix:
            setup:
              compute: [fixed, autoscaling]
              arg: [0, 1]
            adjustments:
                - with:
                    # Only run arg 2 with fixed compute
                    compute: fixed
                    arg: 2
          frequency: nightly
          team: team
          working_dir: sample_dir
          cluster:
            byod:
              type: gpu-cu130
              runtime_env:
                SCALING_MODE: "{{compute}}"
            cluster_compute: "{{compute}}.yaml"
          run:
            timeout: 100
            script: python script.py --arg "{{arg}}"
    """
    )
    tests = parse_test_definition(test_definitions)
    schema = load_schema_file()

    assert len(tests) == 5  # 4 from matrix, 1 from adjustments
    assert not any(validate_test(test, schema) for test in tests)
    for i, (compute, arg) in enumerate(
        [
            ("fixed", 0),
            ("fixed", 1),
            ("autoscaling", 0),
            ("autoscaling", 1),
            ("fixed", 2),
        ]
    ):
        assert tests[i]["name"] == f"test-{compute}-{arg}"
        assert tests[i]["cluster"]["cluster_compute"] == f"{compute}.yaml"
        assert tests[i]["cluster"]["byod"]["runtime_env"] == {"SCALING_MODE": compute}


PYTHON_LIST_TEST = """
    - name: sample_test
      working_dir: sample_dir
      frequency: nightly
      team: sample
      python: ["3.11", "3.12"]
      cluster:
        byod:
          type: cpu
        cluster_compute: compute.yaml
      run:
        timeout: 100
        script: python script.py
"""


def _python_list_definition(**overrides) -> dict:
    definition = yaml.safe_load(PYTHON_LIST_TEST)[0]
    definition.update(overrides)
    return definition


def test_parse_test_definition_with_python_list():
    tests = parse_test_definition([_python_list_definition()])

    assert [(test["name"], test["python"]) for test in tests] == [
        ("sample_test.py311", "3.11"),
        ("sample_test.py312", "3.12"),
    ]
    schema = load_schema_file()
    for test in tests:
        assert not validate_test(test, schema)
        assert test.get_python_version() == test["python"]


def test_parse_test_definition_with_python_list_placeholder():
    definition = _python_list_definition(name="sample_test_py{{python}}")
    definition["cluster"]["byod"]["python_depset"] = "sample_py{{python}}.lock"

    tests = parse_test_definition([definition])

    assert [test["name"] for test in tests] == [
        "sample_test_py3.11",
        "sample_test_py3.12",
    ]
    assert [test["cluster"]["byod"]["python_depset"] for test in tests] == [
        "sample_py3.11.lock",
        "sample_py3.12.lock",
    ]


def test_parse_test_definition_with_python_list_and_variations():
    definition = _python_list_definition(
        variations=[
            {"__suffix__": "aws"},
            {
                "__suffix__": "gce",
                "cluster": {"cluster_compute": "gce_{{python}}.yaml"},
            },
        ]
    )

    tests = parse_test_definition([definition])

    assert [(test["name"], test["python"]) for test in tests] == [
        ("sample_test.py311.aws", "3.11"),
        ("sample_test.py311.gce", "3.11"),
        ("sample_test.py312.aws", "3.12"),
        ("sample_test.py312.gce", "3.12"),
    ]
    assert tests[1]["cluster"]["cluster_compute"] == "gce_3.11.yaml"
    assert tests[3]["cluster"]["cluster_compute"] == "gce_3.12.yaml"


def test_parse_test_definition_with_python_list_and_matrix():
    definition = _python_list_definition(
        name="sample_test_{{arg}}",
        matrix={
            "setup": {"arg": [1, 2]},
            "adjustments": [{"with": {"arg": 3}}],
        },
    )

    tests = parse_test_definition([definition])

    assert [(test["name"], test["python"]) for test in tests] == [
        ("sample_test_1.py311", "3.11"),
        ("sample_test_2.py311", "3.11"),
        ("sample_test_3.py311", "3.11"),
        ("sample_test_1.py312", "3.12"),
        ("sample_test_2.py312", "3.12"),
        ("sample_test_3.py312", "3.12"),
    ]


def test_parse_test_definition_with_python_list_from_defaults():
    defaults = {"name": "DEFAULTS", "python": ["3.11", "3.12"]}
    listed = _python_list_definition()
    del listed["python"]
    pinned = _python_list_definition(name="pinned_test", python="3.13")

    tests = parse_test_definition([defaults, listed, pinned])

    assert [(test["name"], test["python"]) for test in tests] == [
        ("sample_test.py311", "3.11"),
        ("sample_test.py312", "3.12"),
        ("pinned_test", "3.13"),
    ]


def test_parse_test_definition_with_python_list_does_not_mutate_input():
    definition = _python_list_definition()
    original = copy.deepcopy(definition)

    parse_test_definition([definition])

    assert definition == original


@pytest.mark.parametrize(
    "overrides",
    [
        {"python": []},
        {"python": ["3.11", "3.11"]},
        {"python": [3.11, 3.12]},
        {
            "name": "sample_test_{{python}}",
            "matrix": {"setup": {"python": ["3.11"]}},
        },
    ],
    ids=["empty", "duplicates", "not_strings", "also_matrix_variable"],
)
def test_parse_test_definition_with_invalid_python_list(overrides):
    with pytest.raises(ReleaseTestConfigError):
        parse_test_definition([_python_list_definition(**overrides)])


def test_python_list_with_unsupported_version_fails_validation():
    tests = parse_test_definition([_python_list_definition(python=["3.11", "2.7"])])

    schema = load_schema_file()
    assert not validate_test(tests[0], schema)
    assert validate_test(tests[1], schema)


class TestSubstituteVariable:
    def test_substitute_variable_in_nested_list(self):
        test_definition = {"items": [{"inner": "item-{{arg}}"}, 1, None]}

        substituted = _substitute_variable(test_definition, "arg", "1")

        assert substituted == {"items": [{"inner": "item-1"}, 1, None]}
        assert test_definition == {"items": [{"inner": "item-{{arg}}"}, 1, None]}

    def test_does_not_mutate_original(self):
        test_definition = {"name": "test-{{arg}}"}

        substituted = _substitute_variable(test_definition, "arg", "1")

        assert substituted is not test_definition
        assert test_definition == {"name": "test-{{arg}}"}

    def test_substitute_variable_in_string(self):
        test_definition = {"name": "test-{{arg}}"}

        substituted = _substitute_variable(test_definition, "arg", "1")

        assert substituted == {"name": "test-1"}

    def test_substitute_variable_in_list(self):
        test_definition = {"items": ["item-{{arg}}"]}

        substituted = _substitute_variable(test_definition, "arg", "1")

        assert substituted == {"items": ["item-1"]}

    def test_substitute_variable_in_dict(self):
        test_definition = {"outer": {"inner": "item-{{arg}}"}}

        substituted = _substitute_variable(test_definition, "arg", "1")

        assert substituted == {"outer": {"inner": "item-1"}}


def test_schema_validation():
    test = VALID_TEST.copy()

    schema = load_schema_file()

    assert not validate_test(Test(**test), schema)

    # Remove some optional arguments
    del test["alert"]
    del test["python"]
    del test["run"]["wait_for_nodes"]
    del test["cluster"]["autosuspend_mins"]

    assert not validate_test(Test(**test), schema)

    # Add some faulty arguments

    # Faulty frequency
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["frequency"] = "invalid"

    assert validate_test(invalid_test, schema)

    # Faulty job type
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["run"]["type"] = "invalid"

    assert validate_test(invalid_test, schema)

    # Faulty file manager type
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["run"]["file_manager"] = "invalid"

    assert validate_test(invalid_test, schema)

    # Faulty smoke test

    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    del invalid_test["smoke_test"]["frequency"]

    assert validate_test(invalid_test, schema)

    # Faulty Python version
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["python"] = "invalid"

    assert validate_test(invalid_test, schema)

    # Faulty BYOD type
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["cluster"]["byod"]["type"] = "invalid"
    assert validate_test(invalid_test, schema)

    # Removed BYOD type: the ray-ml "gpu" image no longer exists
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["cluster"]["byod"]["type"] = "gpu"
    assert validate_test(invalid_test, schema)

    # Faulty BYOD and Python version match
    invalid_test = Test(**copy.deepcopy(VALID_TEST))
    invalid_test["cluster"]["byod"]["type"] = "torch-cu128"
    invalid_test["python"] = "3.12"
    assert validate_test(invalid_test, schema)

    # Python 3.15 has the CPU and CUDA release test images
    for byod_type in ["cpu", "cu123", "gpu-cu130", "gpu-cu133"]:
        valid_test = Test(**copy.deepcopy(VALID_TEST))
        valid_test["cluster"]["byod"]["type"] = byod_type
        valid_test["python"] = "3.15"
        assert not validate_test(valid_test, schema)

    # ...but no LLM or ray-torch image
    for byod_type in ["llm-cu130", "torch-cu128", "torch-cu133"]:
        invalid_test = Test(**copy.deepcopy(VALID_TEST))
        invalid_test["cluster"]["byod"]["type"] = byod_type
        invalid_test["python"] = "3.15"
        assert validate_test(invalid_test, schema)


def test_compute_config_invalid_ebs():
    compute_config = {
        "aws": {
            "BlockDeviceMappings": [
                {
                    "DeviceName": "/dev/sda1",
                    "Ebs": {
                        "VolumeSize": 1000,
                    },
                }
            ]
        }
    }
    assert validate_cluster_compute(compute_config)

    compute_config["aws"]["BlockDeviceMappings"][0]["Ebs"][
        "DeleteOnTermination"
    ] = False

    assert validate_cluster_compute(compute_config)

    compute_config["aws"]["BlockDeviceMappings"][0]["Ebs"]["DeleteOnTermination"] = True

    assert not validate_cluster_compute(compute_config)

    compute_config["head_node_type"] = {}
    compute_config["head_node_type"]["aws_advanced_configurations"] = {
        "BlockDeviceMappings": [
            {
                "DeviceName": "/dev/sda1",
                "Ebs": {
                    "VolumeSize": 1000,
                },
            }
        ]
    }

    assert validate_cluster_compute(compute_config)

    compute_config["head_node_type"]["aws_advanced_configurations"][
        "BlockDeviceMappings"
    ][0]["Ebs"]["DeleteOnTermination"] = False

    assert validate_cluster_compute(compute_config)

    compute_config["head_node_type"]["aws_advanced_configurations"][
        "BlockDeviceMappings"
    ][0]["Ebs"]["DeleteOnTermination"] = True

    assert not validate_cluster_compute(compute_config)

    compute_config["worker_node_types"] = [{}]
    compute_config["worker_node_types"][0]["aws_advanced_configurations"] = {
        "BlockDeviceMappings": [
            {
                "DeviceName": "/dev/sda1",
                "Ebs": {
                    "VolumeSize": 1000,
                },
            }
        ]
    }

    assert validate_cluster_compute(compute_config)

    compute_config["worker_node_types"][0]["aws_advanced_configurations"][
        "BlockDeviceMappings"
    ][0]["Ebs"]["DeleteOnTermination"] = False

    assert validate_cluster_compute(compute_config)

    compute_config["worker_node_types"][0]["aws_advanced_configurations"][
        "BlockDeviceMappings"
    ][0]["Ebs"]["DeleteOnTermination"] = True

    assert not validate_cluster_compute(compute_config)


def test_validate_cluster_compute_new_schema_valid():
    """New schema: empty config is valid (all fields optional)."""
    assert not validate_cluster_compute({}, is_new_schema=True)


def test_validate_cluster_compute_new_schema_valid_with_fields():
    """New schema: config with new-schema keys is valid."""
    compute_config = {
        "cloud": "my_cloud",
        "head_node": {"instance_type": "m5.4xlarge"},
        "worker_nodes": [{"instance_type": "m5.xlarge", "min_nodes": 1}],
    }
    assert not validate_cluster_compute(compute_config, is_new_schema=True)


def test_validate_cluster_compute_new_schema_rejects_legacy_keys():
    """New schema: config with legacy keys is rejected."""
    compute_config = {
        "cloud_id": "cld_123",
        "head_node_type": {"instance_type": "m5.4xlarge"},
    }
    error = validate_cluster_compute(compute_config, is_new_schema=True)
    assert error is not None
    assert "legacy schema keys" in error
    assert "anyscale_sdk_2026=true" in error


def test_validate_cluster_compute_legacy_rejects_new_keys():
    """Legacy schema: config with new-schema keys is rejected."""
    compute_config = {
        "cloud_id": "cld_123",
        "head_node": {"instance_type": "m5.4xlarge"},
    }
    error = validate_cluster_compute(compute_config, is_new_schema=False)
    assert error is not None
    assert "new schema keys" in error
    assert "anyscale_sdk_2026=false" in error


def test_validate_cluster_compute_legacy_rejects_empty():
    """Legacy schema: empty config is rejected (no legacy keys)."""
    error = validate_cluster_compute({}, is_new_schema=False)
    assert error is not None
    assert "does not have legacy schema keys" in error


def test_validate_cluster_compute_new_schema_ebs_top_level():
    """New schema: EBS DeleteOnTermination is checked in top-level advanced_instance_config."""
    compute_config = {
        "advanced_instance_config": {
            "BlockDeviceMappings": [
                {
                    "DeviceName": "/dev/sda1",
                    "Ebs": {"VolumeSize": 1000},
                }
            ]
        },
    }
    # Missing DeleteOnTermination should fail
    assert validate_cluster_compute(compute_config, is_new_schema=True)

    # Set DeleteOnTermination to True should pass
    compute_config["advanced_instance_config"]["BlockDeviceMappings"][0]["Ebs"][
        "DeleteOnTermination"
    ] = True
    assert not validate_cluster_compute(compute_config, is_new_schema=True)


def test_validate_cluster_compute_new_schema_ebs_head_node():
    """New schema: EBS DeleteOnTermination is checked in head_node.advanced_instance_config."""
    compute_config = {
        "head_node": {
            "instance_type": "m5.4xlarge",
            "advanced_instance_config": {
                "BlockDeviceMappings": [
                    {
                        "DeviceName": "/dev/sda1",
                        "Ebs": {"VolumeSize": 1000},
                    }
                ]
            },
        },
    }
    # Missing DeleteOnTermination should fail
    assert validate_cluster_compute(compute_config, is_new_schema=True)

    # Set DeleteOnTermination to True should pass
    compute_config["head_node"]["advanced_instance_config"]["BlockDeviceMappings"][0][
        "Ebs"
    ]["DeleteOnTermination"] = True
    assert not validate_cluster_compute(compute_config, is_new_schema=True)


def test_validate_cluster_compute_new_schema_ebs_worker_nodes():
    """New schema: EBS checks in worker_nodes[*].advanced_instance_config."""
    compute_config = {
        "worker_nodes": [
            {
                "instance_type": "m5.xlarge",
                "advanced_instance_config": {
                    "BlockDeviceMappings": [
                        {
                            "DeviceName": "/dev/sda1",
                            "Ebs": {"VolumeSize": 500},
                        }
                    ]
                },
            }
        ],
    }
    assert validate_cluster_compute(compute_config, is_new_schema=True)

    compute_config["worker_nodes"][0]["advanced_instance_config"][
        "BlockDeviceMappings"
    ][0]["Ebs"]["DeleteOnTermination"] = True
    assert not validate_cluster_compute(compute_config, is_new_schema=True)


def test_get_test_cloud_name_from_cluster_cloud():
    """get_test_cloud_name() returns cluster.cloud when set."""
    test = Test(
        {
            "name": "test",
            "cluster": {"cluster_compute": "tpl.yaml", "cloud": "my_cloud"},
        }
    )
    assert get_test_cloud_name(test) == "my_cloud"


def test_get_test_cloud_name_from_cloud_id_mapping():
    """get_test_cloud_name() falls back to CLOUD_ID_TO_NAME mapping."""
    for cloud_id, expected_name in CLOUD_ID_TO_NAME.items():
        test = Test(
            {
                "name": "test",
                "cluster": {"cluster_compute": "tpl.yaml", "cloud_id": cloud_id},
            }
        )
        assert get_test_cloud_name(test) == expected_name


def test_get_test_cloud_name_unknown_cloud_id():
    """get_test_cloud_name() raises ReleaseTestConfigError for unknown cloud_id."""
    test = Test(
        {
            "name": "test",
            "cluster": {"cluster_compute": "tpl.yaml", "cloud_id": "cld_unknown"},
        }
    )
    with pytest.raises(ReleaseTestConfigError):
        get_test_cloud_name(test)


def test_load_and_validate_test_collection_file():
    tests = read_and_validate_release_test_collection(_TEST_COLLECTION_FILES)
    assert [test for test in tests if test.get_name() == "test_name"]


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
