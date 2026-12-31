import multiprocessing
import os
import re
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import ray._private.utils
import ray.util.spark.utils
from ray.util.spark import cluster_init, setup_ray_cluster
from ray.util.spark.cluster_init import (
    _append_default_spilling_dir_config,
    _convert_ray_node_options,
    _verify_node_options,
)
from ray.util.spark.utils import (
    _calc_mem_per_ray_worker_node,
    _get_avail_mem_per_ray_worker_node,
    _get_cpu_cores,
    _get_spark_worker_total_physical_memory,
    calc_mem_ray_head_node,
    get_spark_task_assigned_physical_gpus,
)

pytestmark = pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="Ray on spark only supports running on Linux.",
)


def test_get_spark_task_assigned_physical_gpus():
    with patch.dict(os.environ, {}, clear=True):
        assert get_spark_task_assigned_physical_gpus([2, 5]) == [2, 5]

    with patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": "2,3,6"}, clear=True):
        assert get_spark_task_assigned_physical_gpus([0, 1]) == [2, 3]
        assert get_spark_task_assigned_physical_gpus([0, 2]) == [2, 6]


@patch("ray._private.ray_constants.OBJECT_STORE_MINIMUM_MEMORY_BYTES", 1)
def test_calc_mem_per_ray_worker_node(monkeypatch):
    assert _calc_mem_per_ray_worker_node(4, 1000000, 400000, None, 100000) == (
        120000,
        80000,
        None,
    )
    assert _calc_mem_per_ray_worker_node(4, 1000000, 400000, None, 70000) == (
        130000,
        70000,
        None,
    )
    assert _calc_mem_per_ray_worker_node(4, 1000000, 400000, None, None) == (
        140000,
        60000,
        None,
    )
    assert _calc_mem_per_ray_worker_node(4, 1000000, 200000, None, None) == (
        160000,
        40000,
        None,
    )
    assert _calc_mem_per_ray_worker_node(4, 1000000, 400000, 150000, 70000) == (
        150000,
        70000,
        None,
    )
    monkeypatch.setenv("RAY_OBJECT_STORE_ALLOW_SLOW_STORAGE", "1")
    assert _calc_mem_per_ray_worker_node(4, 1000000, 400000, None, 100000) == (
        100000,
        100000,
        None,
    )


@patch("ray._private.ray_constants.OBJECT_STORE_MINIMUM_MEMORY_BYTES", 1)
def test_get_avail_mem_per_ray_worker_node(monkeypatch):
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_CPU_CORES", "4")
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_GPU_NUM", "8")
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_PHYSICAL_MEMORY_BYTES", "1000000")
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_SHARED_MEMORY_BYTES", "500000")

    assert _get_avail_mem_per_ray_worker_node(
        num_cpus_per_node=1,
        num_gpus_per_node=2,
        heap_memory_per_node=None,
        object_store_memory_per_node=None,
    ) == (140000, 60000, None, None)

    assert _get_avail_mem_per_ray_worker_node(
        num_cpus_per_node=1,
        num_gpus_per_node=2,
        heap_memory_per_node=None,
        object_store_memory_per_node=80000,
    ) == (120000, 80000, None, None)

    assert _get_avail_mem_per_ray_worker_node(
        num_cpus_per_node=1,
        num_gpus_per_node=2,
        heap_memory_per_node=None,
        object_store_memory_per_node=120000,
    ) == (100000, 100000, None, None)

    assert _get_avail_mem_per_ray_worker_node(
        num_cpus_per_node=2,
        num_gpus_per_node=2,
        heap_memory_per_node=None,
        object_store_memory_per_node=None,
    ) == (280000, 120000, None, None)

    assert _get_avail_mem_per_ray_worker_node(
        num_cpus_per_node=1,
        num_gpus_per_node=4,
        heap_memory_per_node=None,
        object_store_memory_per_node=None,
    ) == (280000, 120000, None, None)

    assert _get_avail_mem_per_ray_worker_node(
        num_cpus_per_node=1,
        num_gpus_per_node=2,
        heap_memory_per_node=150000,
        object_store_memory_per_node=70000,
    ) == (150000, 70000, None, None)


def test_convert_ray_node_options():
    assert _convert_ray_node_options(
        {
            "cluster_name": "aBc",
            "disable_usage_stats": None,
            "include_dashboard": False,
        }
    ) == ["--cluster-name=aBc", "--disable-usage-stats", "--include-dashboard=False"]


def test_verify_node_options():
    _verify_node_options(
        node_options={"permitted": "127.0.0.1"},
        block_keys={"not_permitted": None},
        node_type="head",
    )

    with pytest.raises(
        ValueError,
        match=re.compile(
            "Setting the option 'node_ip_address' for head nodes is not allowed.*"
            "This option is controlled by Ray on Spark"
        ),
    ):
        _verify_node_options(
            node_options={"node_ip_address": "127.0.0.1"},
            block_keys={"node_ip_address": None},
            node_type="head",
        )

    with pytest.raises(
        ValueError,
        match=re.compile(
            "Setting the option 'not_permitted' for worker nodes is not allowed.*"
            "You should set the 'permitted' option instead",
        ),
    ):
        _verify_node_options(
            node_options={"not_permitted": "bad"},
            block_keys={"not_permitted": "permitted"},
            node_type="worker",
        )


def test_append_default_spilling_dir_config():
    assert _append_default_spilling_dir_config({}, "/xx/yy") == {
        "system_config": {
            "object_spilling_config": '{"type": "filesystem", "params": {"directory_path": "/xx/yy"}}'  # noqa: E501
        }
    }
    assert _append_default_spilling_dir_config(
        {"system_config": {"a": 3}}, "/xx/yy"
    ) == {
        "system_config": {
            "a": 3,
            "object_spilling_config": '{"type": "filesystem", "params": {"directory_path": "/xx/yy"}}',  # noqa: E501
        }
    }
    assert _append_default_spilling_dir_config(
        {
            "system_config": {
                "a": 4,
                "object_spilling_config": '{"type": "filesystem", "params": {"directory_path": "/aa/bb"}}',  # noqa: E501
            },
        },
        "/xx/yy",
    ) == {
        "system_config": {
            "a": 4,
            "object_spilling_config": '{"type": "filesystem", "params": {"directory_path": "/aa/bb"}}',  # noqa: E501
        }
    }


def test_spark_node_resources_respect_container_limits(monkeypatch):
    for name in (
        "RAY_ON_SPARK_WORKER_CPU_CORES",
        "RAY_ON_SPARK_WORKER_PHYSICAL_MEMORY_BYTES",
        "RAY_ON_SPARK_DRIVER_PHYSICAL_MEMORY_BYTES",
        "RAY_USE_MULTIPROCESSING_CPU_COUNT",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("RAY_ON_SPARK_DRIVER_SHARED_MEMORY_BYTES", str(1024**4))
    # A host with 64 cores that runs the Spark node in a container limited to
    # 3 CPUs and 8 GiB of memory.
    monkeypatch.setattr(multiprocessing, "cpu_count", lambda: 64)
    monkeypatch.setattr(ray._private.utils, "_get_docker_cpus", lambda: 3.0)
    container_memory = 8 * 1024**3
    monkeypatch.setattr(
        ray.util.spark.utils, "get_system_memory", lambda: container_memory
    )

    assert _get_cpu_cores() == 3
    assert _get_spark_worker_total_physical_memory() == container_memory
    heap_memory, object_store_memory = calc_mem_ray_head_node(None, None)
    assert heap_memory + object_store_memory == int(container_memory * 0.8)

    # The Ray on Spark overrides still take precedence.
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_CPU_CORES", "5")
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_PHYSICAL_MEMORY_BYTES", "1000")
    assert _get_cpu_cores() == 5
    assert _get_spark_worker_total_physical_memory() == 1000


class _StopBeforeStartingRay(Exception):
    pass


class _FakeSparkConf(dict):
    """A dict of Spark configs that, like a JVM-backed SparkConf, rejects
    defaults that aren't strings."""

    def get(self, key, default=None):
        assert default is None or isinstance(default, str), default
        return super().get(key, default)


def _fake_spark_session(master, conf):
    """Return just enough of a SparkSession for `setup_ray_cluster` to size the
    Ray worker nodes, running Spark jobs in this process."""
    conf = _FakeSparkConf(conf)

    def parallelize(data, num_slices):
        return SimpleNamespace(
            map=lambda f: SimpleNamespace(collect=lambda: [f(x) for x in data])
        )

    return SimpleNamespace(
        conf=conf,
        sparkContext=SimpleNamespace(
            master=master, getConf=lambda: conf, parallelize=parallelize
        ),
    )


@pytest.fixture
def fake_spark(monkeypatch):
    """Run `setup_ray_cluster` on a fake Spark session whose worker nodes have
    16 CPUs and 4 GPUs, and stop it before it starts Ray."""
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_CPU_CORES", "16")
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_GPU_NUM", "4")
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_PHYSICAL_MEMORY_BYTES", str(64 * 1024**3))
    monkeypatch.setenv("RAY_ON_SPARK_WORKER_SHARED_MEMORY_BYTES", str(16 * 1024**3))
    monkeypatch.setattr(cluster_init, "_install_sigterm_signal", lambda: None)
    ray_cluster_args = {}

    def setup_fake_session(master, conf, spark_version="3.4.1"):
        import pyspark

        monkeypatch.setattr(pyspark, "__version__", spark_version)
        monkeypatch.setattr(
            cluster_init,
            "get_spark_session",
            lambda: _fake_spark_session(master, conf),
        )

        def record_args(**kwargs):
            ray_cluster_args.update(kwargs)
            raise _StopBeforeStartingRay()

        monkeypatch.setattr(cluster_init, "_setup_ray_cluster", record_args)
        return ray_cluster_args

    return setup_fake_session


@pytest.mark.parametrize(
    "master,spark_version,conf,expected",
    [
        # A standalone executor takes the whole Spark worker node unless
        # 'spark.executor.cores' or 'spark.executor.resource.gpu.amount' sizes it.
        ("spark://host:7077", "3.4.1", {}, (True, 16, 4)),
        (
            "spark://host:7077",
            "3.4.1",
            {"spark.executor.cores": "4", "spark.executor.resource.gpu.amount": "1"},
            (True, 4, 1),
        ),
        # On YARN and Kubernetes, executors default to 1 core and no GPU.
        ("yarn", "4.0.0", {}, (True, 1, 0)),
        (
            "k8s://https://host:6443",
            "4.0.0",
            {"spark.executor.cores": "8", "spark.executor.resource.gpu.amount": "2"},
            (True, 8, 2),
        ),
        # Before Spark 4.0, YARN and Kubernetes run task resource profiles only
        # with dynamic allocation. Otherwise a Ray worker node takes
        # 'spark.task.cpus'.
        (
            "yarn",
            "3.5.0",
            {"spark.executor.cores": "8", "spark.task.cpus": "8"},
            (False, 8, 0),
        ),
        (
            "k8s://https://host:6443",
            "3.5.0",
            {"spark.executor.cores": "8", "spark.dynamicAllocation.enabled": "true"},
            (True, 8, 0),
        ),
    ],
)
def test_default_worker_node_size(fake_spark, master, spark_version, conf, expected):
    ray_cluster_args = fake_spark(master, conf, spark_version)
    with pytest.raises(_StopBeforeStartingRay):
        setup_ray_cluster(max_worker_nodes=1)
    assert (
        ray_cluster_args["using_stage_scheduling"],
        ray_cluster_args["num_cpus_worker_node"],
        ray_cluster_args["num_gpus_worker_node"],
    ) == expected


def test_unsupported_spark_master(fake_spark):
    fake_spark("mesos://host:5050", {})
    with pytest.raises(RuntimeError, match="spark master is 'mesos://host:5050'"):
        setup_ray_cluster(max_worker_nodes=1)


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
