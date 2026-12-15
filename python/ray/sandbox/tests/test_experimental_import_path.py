"""ray.experimental.sandbox, the deprecated alias of ray.sandbox."""

import importlib
import pickle
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

import ray.sandbox
from ray._common.utils import import_attr
from ray.sandbox import ExecResult, SandboxStatus

OLD = "ray.experimental.sandbox"
NEW = "ray.sandbox"


def _new_module_names():
    root = Path(ray.sandbox.__file__).parent
    for path in sorted(root.rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        if "tests" in parts:
            continue
        if parts[-1] == "__init__":
            parts = parts[:-1]
        yield ".".join((NEW, *parts))


def _run(code: str) -> None:
    """Run code in a new interpreter, where neither path is imported yet."""
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        timeout=45,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("name", list(_new_module_names()))
def test_old_path_gives_the_module_of_the_new_path(name):
    try:
        new = importlib.import_module(name)
    except ImportError as e:
        pytest.skip(f"{name} needs an optional dependency: {e}")
    old = importlib.import_module(OLD + name[len(NEW) :])
    assert old is new
    assert new.__name__ == name
    assert new.__spec__.name == name


def test_top_level_sandbox_is_lazy():
    _run(
        """
        import sys
        import ray

        assert "sandbox" in ray.__all__
        assert "ray.sandbox" not in sys.modules
        public = ray.sandbox
        from ray import sandbox

        assert public is sandbox
        assert public.__name__ == "ray.sandbox"
        assert "ray.experimental.sandbox" not in sys.modules
        """
    )


def test_alias_without_executable_code():
    _run(
        """
        import importlib.util
        from types import SimpleNamespace
        from unittest.mock import patch

        import ray.experimental.sandbox

        name = "ray.experimental.sandbox.config"
        loader = importlib.util.find_spec(name).loader
        for spec in (None, SimpleNamespace(loader=None), SimpleNamespace(loader=object())):
            with patch.object(importlib.util, "find_spec", return_value=spec):
                assert loader.get_code(name) is None
        """
    )


def test_concurrent_first_imports_use_the_same_package():
    _run(
        """
        import importlib
        import threading
        from concurrent.futures import ThreadPoolExecutor
        import ray.experimental

        barrier = threading.Barrier(4)

        def load(name):
            barrier.wait(timeout=15)
            if name == "Sandbox":
                from ray.experimental.sandbox import Sandbox
                return Sandbox
            if name == "SandboxRuntime":
                from ray.experimental.sandbox import SandboxRuntime
                return SandboxRuntime
            return importlib.import_module("ray.experimental.sandbox." + name)

        with ThreadPoolExecutor(max_workers=4) as pool:
            loaded = list(pool.map(load, ["config", "exceptions", "Sandbox", "SandboxRuntime"]))

        import ray.sandbox as public
        assert loaded == [public.config, public.exceptions, public.Sandbox, public.SandboxRuntime]
        """
    )


def test_alias_preserves_package_specs_and_registers_only_once():
    _run(
        """
        import importlib.util
        import sys
        import ray.experimental

        old = "ray.experimental.sandbox"
        for suffix in ("", ".http", ".http._proto", ".backend"):
            alias = importlib.util.find_spec(old + suffix)
            real = importlib.util.find_spec("ray.sandbox" + suffix)
            assert alias.submodule_search_locations is not None
            assert alias.submodule_search_locations == real.submodule_search_locations

        before = sys.meta_path.copy()
        del sys.modules[old]
        assert importlib.import_module(old) is ray.sandbox
        assert sys.meta_path == before
        """
    )


@pytest.mark.parametrize("name", [OLD, OLD + ".http"])
def test_python_m_rejects_alias_packages(name):
    result = subprocess.run(
        [sys.executable, "-m", name],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "package and cannot be directly executed" in result.stderr


def test_old_path_first_warns_once_and_reloads():
    _run(
        """
        import warnings

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            import ray.experimental.sandbox
            import ray.experimental.sandbox.backend.gvisor as old_gvisor
            from ray.experimental.sandbox import Sandbox, SandboxRuntime
            from ray.experimental.sandbox.config import SandboxConfig
            import ray.sandbox as new
            import ray.sandbox.backend.gvisor as new_gvisor
            import ray.sandbox.config as new_config

        assert ray.experimental.sandbox is new
        assert old_gvisor is new_gvisor
        assert Sandbox is new.Sandbox
        assert SandboxRuntime is new.SandboxRuntime
        assert SandboxConfig is new_config.SandboxConfig

        moved = [w for w in caught if "ray.experimental.sandbox" in str(w.message)]
        assert len(moved) == 1, moved
        assert issubclass(moved[0].category, DeprecationWarning)
        assert "ray.sandbox" in str(moved[0].message)
        # Attributed to the import statement, not to the import system.
        assert moved[0].filename == "<string>", moved[0].filename

        # `serve run --reload` reloads the module behind an import path.
        from ray._common.utils import import_module_and_attr

        module, _ = import_module_and_attr(
            "ray.experimental.sandbox.config:SandboxConfig", reload_module=True
        )
        assert module is new_config
        assert module.__name__ == "ray.sandbox.config"
        """
    )


def test_new_path_does_not_warn():
    _run(
        """
        import warnings

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            import ray.sandbox
            import ray.sandbox.backend.gvisor

        assert not [w for w in caught if "ray.experimental" in str(w.message)]
        """
    )


@pytest.mark.parametrize(
    "path",
    [
        "http.app:build_app",
        "http.grpc_app:build_app",
        "http.grpc_facade.add_servicers_to_server",
        "backend.gvisor:GVisorSandboxBackend",
    ],
)
def test_import_paths_resolve_to_the_new_objects(path):
    try:
        new = import_attr(f"{NEW}.{path}")
    except ImportError as e:
        pytest.skip(f"{path} needs an optional dependency: {e}")
    assert import_attr(f"{OLD}.{path}") is new


def test_pickles_load_under_either_path():
    old = importlib.import_module(OLD)
    result = old.ExecResult(exit_code=0, stdout="out", stderr="", duration_seconds=1.0)
    assert pickle.loads(pickle.dumps(result)) == result
    assert type(pickle.loads(pickle.dumps(result))) is ExecResult

    # A pickle written while the classes lived under the old path. Protocol 0
    # names classes in plain text, so the path can be swapped in place.
    data = pickle.dumps([result, SandboxStatus.RUNNING], protocol=0)
    assert NEW.encode() in data
    data = data.replace(NEW.encode(), OLD.encode())
    _run(
        f"""
        import pickle

        result, status = pickle.loads({data!r})
        import ray.sandbox as new

        assert type(result) is new.ExecResult, type(result)
        assert result.stdout == "out"
        assert status is new.SandboxStatus.RUNNING
        """
    )


@pytest.mark.parametrize("package", [OLD, NEW])
def test_python_m_runs_the_new_module(package):
    pytest.importorskip("grpc")
    result = subprocess.run(
        [sys.executable, "-m", f"{package}.http.grpc_facade", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "--advertise-url" in result.stdout


def test_unknown_module_under_the_old_path():
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module(f"{OLD}.no_such_module")


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
