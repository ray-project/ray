import json
import os
import random
import signal
import subprocess
import sys
import time
from glob import glob
from itertools import chain
from unittest.mock import MagicMock, patch

import grpc
import pytest

import ray
import ray.core.generated.ray_client_pb2 as ray_client_pb2
import ray.util.client.server.proxier as proxier
from ray._common.network_utils import parse_address
from ray._common.test_utils import (
    run_string_as_driver,
    wait_for_condition,
)
from ray._private.ray_constants import REDIS_DEFAULT_PASSWORD
from ray._private.test_utils import wait_for_pid_to_exit
from ray.cloudpickle.compat import pickle
from ray.job_config import JobConfig

import psutil


def start_ray_and_proxy_manager(n_ports=2):
    ray_instance = ray.init(_redis_password=REDIS_DEFAULT_PASSWORD)
    node = ray._private.worker.global_worker.node
    runtime_env_agent_address = node.runtime_env_agent_address
    pm = proxier.ProxyManager(
        ray_instance["address"],
        session_dir=ray_instance["session_dir"],
        redis_password=REDIS_DEFAULT_PASSWORD,
        runtime_env_agent_address=runtime_env_agent_address,
        node_id=node.node_id,
    )
    free_ports = random.choices(pm._free_ports, k=n_ports)
    assert len(free_ports) == n_ports
    pm._free_ports = free_ports.copy()

    return pm, free_ports


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
def test_proxy_manager_lifecycle(shutdown_only):
    """
    Creates a ProxyManager and tests basic handling of the lifetime of a
    specific RayClient Server. It checks the following properties:
    1. The SpecificServer is created using the first port.
    2. The SpecificServer comes alive and has a log associated with it.
    3. The SpecificServer destructs itself when no client connects.
    4. The ProxyManager returns the port of the destructed SpecificServer.
    """
    proxier.CHECK_PROCESS_INTERVAL_S = 1
    os.environ["TIMEOUT_FOR_SPECIFIC_SERVER_S"] = "5"
    pm, free_ports = start_ray_and_proxy_manager(n_ports=2)
    client = "client1"

    pm.create_specific_server(client)
    assert pm.start_specific_server(client, JobConfig())
    # Channel should be ready and corresponding to an existing server
    grpc.channel_ready_future(pm.get_channel(client)).result(timeout=5)

    proc = pm._get_server_for_client(client)
    assert proc.port == free_ports[0], f"Free Ports are: {free_ports}"

    log_files_path = os.path.join(
        pm.node.get_session_dir_path(), "logs", "ray_client_server*"
    )
    files = glob(log_files_path)
    assert any(str(free_ports[0]) in f for f in files)

    proc.process_handle_future.result().process.wait(10)
    # Wait for reconcile loop
    time.sleep(2)

    assert len(pm._free_ports) == 2
    assert pm._get_unused_port() == free_ports[1]


@pytest.mark.skipif(sys.platform == "win32", reason="There is no fork on Windows.")
def test_specific_server_spawn_runs_no_python_in_child(shutdown_only):
    """
    Tests that the proxier spawns a specific server without running Python code
    in the forked child.
    """
    pm, _ = start_ray_and_proxy_manager(n_ports=1)
    client = "client1"
    pm.create_specific_server(client)

    # Python only runs at-fork hooks in the child of a Popen that is passed a
    # preexec_fn. This hook makes such a child exit before it starts the server.
    spawning = True
    os.register_at_fork(after_in_child=lambda: spawning and os._exit(1))
    try:
        assert pm.start_specific_server(client, JobConfig())
    finally:
        spawning = False

    process = pm._get_server_for_client(client).process_handle_future.result().process
    process.kill()
    process.wait(10)


@pytest.mark.skipif(sys.platform != "linux", reason="Reads the signal mask from /proc.")
def test_specific_server_blocks_sigint(shutdown_only):
    """
    Tests that a specific server is started with SIGINT blocked.
    """
    pm, _ = start_ray_and_proxy_manager(n_ports=1)
    client = "client1"

    pm.create_specific_server(client)
    assert pm.start_specific_server(client, JobConfig())
    grpc.channel_ready_future(pm.get_channel(client)).result(timeout=5)
    process = pm._get_server_for_client(client).process_handle_future.result().process

    with open(f"/proc/{process.pid}/status") as f:
        sig_blk = next(line for line in f if line.startswith("SigBlk:"))
    assert int(sig_blk.split()[1], 16) & (1 << (signal.SIGINT - 1))

    process.kill()
    process.wait(10)


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="The proxier does not pass its pid to specific servers on Windows.",
)
@pytest.mark.parametrize(
    "call_ray_start",
    ["ray start --head --ray-client-server-port 25051 --port 0"],
    indirect=True,
)
def test_specific_server_exits_when_proxier_dies(call_ray_start, tmp_path):
    """
    Tests that a specific server exits when the proxier dies, even if a
    launcher set through py_executable runs the server as a child process.
    """
    launcher = tmp_path / "launcher.sh"
    launcher.write_text(f'{sys.executable} "$@"\n')
    runtime_env = {"py_executable": f"bash {launcher}"}

    with ray.client("localhost:25051").env(runtime_env).connect():
        (proxier_process,) = [
            process
            for process in psutil.process_iter(["cmdline"])
            if "ray.util.client.server" in (process.info["cmdline"] or [])
            and "--port=25051" in process.info["cmdline"]
        ]
        launcher_and_server = proxier_process.children(recursive=True)
        assert len(launcher_and_server) == 2

        proxier_process.kill()
        for process in launcher_and_server:
            wait_for_pid_to_exit(process.pid)


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="The proxier does not pass its pid to specific servers on Windows.",
)
@pytest.mark.parametrize("reaped", [True, False])
def test_specific_server_exits_if_proxier_is_already_dead(shutdown_only, reaped):
    """
    Tests that a specific server exits if the proxier is already dead when the
    server starts, whether or not the proxier has been reaped.
    """
    address = ray.init().address_info["address"]
    # Stands in for the dead proxier. It is a zombie until it is waited for.
    proxier_process = subprocess.Popen([sys.executable, "-c", ""])
    if reaped:
        proxier_process.wait()

    server = subprocess.run(
        [
            sys.executable,
            "-m",
            "ray.util.client.server",
            f"--address={address}",
            "--port=0",
            "--mode=specific-server",
            f"--proxier-pid={proxier_process.pid}",
        ],
        stderr=subprocess.PIPE,
        text=True,
        timeout=30,
    )
    assert f"pid {proxier_process.pid} is not running, exiting" in server.stderr
    proxier_process.wait()


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
@patch("ray.util.client.server.proxier.CHECK_PROCESS_INTERVAL_S", 1)
@patch("ray.util.client.server.proxier.CHECK_CHANNEL_TIMEOUT_S", 1)
def test_proxy_manager_bad_startup(shutdown_only):
    """
    Test that when a SpecificServer fails to start (because of a bad JobConfig)
    that it is properly GC'd.
    """
    pm, free_ports = start_ray_and_proxy_manager(n_ports=2)
    client = "client1"
    ctx = ray.init(ignore_reinit_error=True)
    _, port_to_conflict = parse_address(ctx.dashboard_url)

    pm.create_specific_server(client)
    # Intentionally bind to the wrong port so that the
    # server will crash.
    pm._get_server_for_client(client).port = port_to_conflict
    pm.start_specific_server(
        client,
        JobConfig(),
    )

    def verify():
        assert pm.get_channel(client) is None
        assert len(pm._free_ports) == 2
        return True

    wait_for_condition(verify)


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
@pytest.mark.parametrize(
    "call_ray_start",
    ["ray start --head --ray-client-server-port 25001 --port 0"],
    indirect=True,
)
def test_multiple_clients_use_different_drivers(call_ray_start):
    """
    Test that each client uses a separate JobIDs and namespaces.
    """
    with ray.client("localhost:25001").connect():
        job_id_one = ray.get_runtime_context().get_job_id()
        namespace_one = ray.get_runtime_context().namespace
    with ray.client("localhost:25001").connect():
        job_id_two = ray.get_runtime_context().get_job_id()
        namespace_two = ray.get_runtime_context().namespace

    assert job_id_one != job_id_two
    assert namespace_one != namespace_two


check_we_are_second = """
import ray
info = ray.client('localhost:25005').connect()
assert info._num_clients == {num_clients}
"""


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
@pytest.mark.parametrize(
    "call_ray_start",
    [
        "ray start --head --ray-client-server-port 25005 "
        "--port 0 --redis-password=password"
    ],
    indirect=True,
)
def test_correct_num_clients(call_ray_start):
    """
    Checks that the returned value of `num_clients` correctly tracks clients
    connecting and disconnecting.
    """
    info = ray.client("localhost:25005").connect()
    assert info._num_clients == 1
    run_string_as_driver(check_we_are_second.format(num_clients=2))
    ray.util.disconnect()
    run_string_as_driver(check_we_are_second.format(num_clients=1))


check_connection = """
import ray
ray.client("localhost:25010").connect()
assert ray.util.client.ray.worker.log_client.log_thread.is_alive()
"""


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="PSUtil does not work the same on windows & MacOS if flaky.",
)
@patch("ray.util.client.server.proxier.LOGSTREAM_RETRIES", 3)
@patch("ray.util.client.server.proxier.LOGSTREAM_RETRY_INTERVAL_SEC", 1)
def test_delay_in_rewriting_environment(shutdown_only):
    """
    Check that a delay in `ray_client_server_env_prep` does not break
    a Client connecting.
    """
    ray_instance = ray.init()
    server = proxier.serve_proxier(
        "localhost",
        25010,
        ray_instance["address"],
        session_dir=ray_instance["session_dir"],
    )

    def delay_in_rewrite(_input: JobConfig):
        time.sleep(6)
        return _input

    with patch.object(proxier, "ray_client_server_env_prep", delay_in_rewrite):
        run_string_as_driver(check_connection)
    server.stop(0)


get_error = """
import ray
error = None
try:
    ray.client("localhost:25030").connect()
except Exception as e:
    error = e

assert error is not None, "Connect did not fail!"
assert "Initialization failure from server" in str(error), "Bad error msg"
assert "WEIRD_ERROR" in str(error), "Bad error msg"
"""


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
def test_startup_error_yields_clean_result(shutdown_only):
    """
    Check that an error while preparing the environment yields an actionable,
    clear error on the *client side*.
    """
    ray_instance = ray.init()
    server = proxier.serve_proxier(
        "localhost",
        25030,
        ray_instance["address"],
        session_dir=ray_instance["session_dir"],
    )

    def raise_not_rewrite(input: JobConfig):
        raise RuntimeError("WEIRD_ERROR")

    with patch.object(proxier, "ray_client_server_env_prep", raise_not_rewrite):
        run_string_as_driver(get_error)

    server.stop(0)


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
@pytest.mark.parametrize(
    "call_ray_start",
    [
        "ray start --head --ray-client-server-port 25031 "
        "--port 0 --redis-password=password"
    ],
    indirect=True,
)
def test_runtime_install_error_message(call_ray_start):
    """
    Check that an error while preparing the runtime environment for the client
    server yields an actionable, clear error on the *client side*.
    """
    with pytest.raises(ConnectionAbortedError) as excinfo:
        ray.client("localhost:25031").env({"pip": ["ray-this-doesnt-exist"]}).connect()
    assert "No matching distribution found for ray-this-doesnt-exist" in str(
        excinfo.value
    ), str(excinfo.value)

    ray.util.disconnect()


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
@pytest.mark.parametrize(
    "call_ray_start",
    [
        "ray start --head --ray-client-server-port 25041 "
        "--port 0 --redis-password=password"
    ],
    indirect=True,
)
def test_client_server_start_does_not_expose_redis_password_in_cmdline(call_ray_start):
    def find_client_server_cmdline():
        for proc in psutil.process_iter(attrs=["cmdline"]):
            try:
                cmdline = proc.info.get("cmdline") or []
                if "ray.util.client.server" in cmdline and "--port=25041" in cmdline:
                    return cmdline
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
        return None

    wait_for_condition(lambda: find_client_server_cmdline() is not None)
    cmdline = find_client_server_cmdline()
    assert not any(arg.startswith("--redis-password=") for arg in cmdline)
    assert "--redis-password" not in cmdline


def test_prepare_runtime_init_req_fails():
    """
    Check that a connection that is initiated with a non-Init request
    raises an error.
    """
    put_req = ray_client_pb2.DataRequest(put=ray_client_pb2.PutRequest())
    with pytest.raises(AssertionError):
        proxier.prepare_runtime_init_req(put_req)


def test_prepare_runtime_init_req_no_modification():
    """
    Check that `prepare_runtime_init_req` properly extracts the JobConfig.
    """
    job_config = JobConfig(
        runtime_env={"env_vars": {"KEY": "VALUE"}}, ray_namespace="abc"
    )
    init_req = ray_client_pb2.DataRequest(
        init=ray_client_pb2.InitRequest(
            job_config=pickle.dumps(job_config),
            ray_init_kwargs=json.dumps({"log_to_driver": False}),
        ),
    )
    req, new_config = proxier.prepare_runtime_init_req(init_req)
    assert new_config._serialize() == job_config._serialize()
    assert isinstance(req, ray_client_pb2.DataRequest)
    assert pickle.loads(req.init.job_config)._serialize() == new_config._serialize()
    assert json.loads(req.init.ray_init_kwargs) == {"log_to_driver": False}


def test_prepare_runtime_init_req_modified_job():
    """
    Check that `prepare_runtime_init_req` properly extracts the JobConfig and
    modifies it according to `ray_client_server_env_prep`.
    """
    job_config = JobConfig(
        runtime_env={"env_vars": {"KEY": "VALUE"}}, ray_namespace="abc"
    )
    init_req = ray_client_pb2.DataRequest(
        init=ray_client_pb2.InitRequest(
            job_config=pickle.dumps(job_config),
            ray_init_kwargs=json.dumps({"log_to_driver": False}),
        )
    )

    def modify_namespace(job_config: JobConfig):
        job_config.set_ray_namespace("test_value")
        return job_config

    with patch.object(proxier, "ray_client_server_env_prep", modify_namespace):
        req, new_config = proxier.prepare_runtime_init_req(init_req)

    assert new_config.ray_namespace == "test_value"
    assert pickle.loads(req.init.job_config)._serialize() == new_config._serialize()
    assert json.loads(req.init.ray_init_kwargs) == {"log_to_driver": False}


@pytest.mark.parametrize(
    "test_case",
    [  # no
        (["ipython", "-m", "ray.util.client.server"], True),
        (["ipython -m ray.util.client.server"], True),
        (["ipython -m", "ray.util.client.server"], True),
        (["bash", "-c", "ipython -m ray.util.client.server"], True),
        (["python", "-m", "bash", "ipython"], False),
        (
            [
                "python",
                "/path/to/ray/_private/workers/setup_worker.py",
                "-m",
                "ray.util.client.server",
            ],
            False,
        ),
        (["python", "setup_worker.py", "-m", "ray.util.client.server"], False),
        (
            [
                "bash",
                "-c",
                "python /path/to/setup_worker.py -m ray.util.client.server",
            ],
            False,
        ),
    ],
)
def test_match_running_client_server(test_case):
    command, result = test_case
    assert proxier._match_running_client_server(command) == result


@pytest.mark.parametrize("with_specific_server", [True, False])
@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
@patch("ray.util.client.server.proxier.CHECK_PROCESS_INTERVAL_S", 1)
@patch("ray.util.client.server.proxier.CHECK_CHANNEL_TIMEOUT_S", 5)
def test_proxy_manager_internal_kv(shutdown_only, with_specific_server, monkeypatch):
    """
    Test that proxy manager can use internal kv with and without a
    SpecificServer and that once a SpecificServer is started up, it
    goes through it.
    """
    monkeypatch.setenv("TIMEOUT_FOR_SPECIFIC_SERVER_S", "5")
    pm, free_ports = start_ray_and_proxy_manager(n_ports=2)
    client = "client1"

    task_servicer = proxier.RayletServicerProxy(None, pm)

    def make_internal_kv_calls():
        response = task_servicer.KVPut(
            ray_client_pb2.KVPutRequest(key=b"key", value=b"val")
        )
        assert isinstance(response, ray_client_pb2.KVPutResponse)
        assert not response.already_exists

        response = task_servicer.KVPut(
            ray_client_pb2.KVPutRequest(key=b"key", value=b"val2")
        )
        assert isinstance(response, ray_client_pb2.KVPutResponse)
        assert response.already_exists

        response = task_servicer.KVGet(ray_client_pb2.KVGetRequest(key=b"key"))
        assert isinstance(response, ray_client_pb2.KVGetResponse)
        assert response.value == b"val"

        response = task_servicer.KVPut(
            ray_client_pb2.KVPutRequest(key=b"key", value=b"val2", overwrite=True)
        )
        assert isinstance(response, ray_client_pb2.KVPutResponse)
        assert response.already_exists

        response = task_servicer.KVGet(ray_client_pb2.KVGetRequest(key=b"key"))
        assert isinstance(response, ray_client_pb2.KVGetResponse)
        assert response.value == b"val2"

    with patch(
        "ray.util.client.server.proxier._get_client_id_from_context"
    ) as mock_get_client_id:
        mock_get_client_id.return_value = client

        if with_specific_server:
            pm.create_specific_server(client)
            assert pm.start_specific_server(client, JobConfig())
            channel = pm.get_channel(client)
            assert channel is not None
            task_servicer.Init(
                ray_client_pb2.InitRequest(job_config=pickle.dumps(JobConfig()))
            )

            # Mock out the internal kv calls in this process to raise an
            # exception if they're called. This verifies that we are not
            # making any calls in the proxier if there is a SpecificServer
            # started up.
            with patch(
                "ray.experimental.internal_kv._internal_kv_put"
            ) as mock_put, patch(
                "ray.experimental.internal_kv._internal_kv_get"
            ) as mock_get, patch(
                "ray.experimental.internal_kv._internal_kv_initialized"
            ) as mock_initialized:
                mock_put.side_effect = Exception("This shouldn't be called!")
                mock_get.side_effect = Exception("This shouldn't be called!")
                mock_initialized.side_effect = Exception("This shouldn't be called!")
                make_internal_kv_calls()
        else:
            make_internal_kv_calls()


@pytest.mark.skipif(
    sys.platform == "win32", reason="PSUtil does not work the same on windows."
)
def test_proxy_cancelled_grpc_request_stream():
    """
    Test that DataServicerProxy and LogstreamServicerProxy should gracefully
    close grpc stream when the request stream is cancelled.
    """

    proxier.CHECK_PROCESS_INTERVAL_S = 1
    # The timeout has likely been set to 1 in an earlier test. Increase timeout
    # to wait for the channel to become ready.
    proxier.CHECK_CHANNEL_TIMEOUT_S = 5
    os.environ["TIMEOUT_FOR_SPECIFIC_SERVER_S"] = "5"
    pm, free_ports = start_ray_and_proxy_manager(n_ports=2)

    data_servicer = proxier.DataServicerProxy(pm)
    logstream_servicer = proxier.LogstreamServicerProxy(pm)

    # simulate cancelled grpc request stream
    # https://github.com/grpc/grpc/blob/v1.43.0/src/python/grpcio/grpc/_server.py#L353-L354
    class Cancelled:
        def __iter__(self):
            return self

        def __next__(self):
            raise grpc.RpcError()

    context = MagicMock()
    context.set_code = MagicMock()
    context.set_details = MagicMock()
    context.invocation_metadata = MagicMock(
        return_value=[
            ("client_id", "client1"),
            ("reconnecting", "False"),
        ]
    )

    init = ray_client_pb2.DataRequest(
        req_id=1,
        init=ray_client_pb2.InitRequest(job_config=pickle.dumps(JobConfig())),
    )

    for _ in data_servicer.Datapath(chain([init], Cancelled()), context):
        pass
    for _ in logstream_servicer.Logstream(Cancelled(), context):
        pass

    assert not context.set_code.called, "grpc error should not be set"
    assert not context.set_details.called, "grpc error should not be set"

    class Rendezvous:
        def __iter__(self):
            return self

        def __next__(self):
            raise grpc._Rendezvous()

    context.invocation_metadata = MagicMock(
        return_value=[
            ("client_id", "client2"),
            ("reconnecting", "False"),
        ]
    )

    for _ in data_servicer.Datapath(chain([init], Rendezvous()), context):
        pass
    for _ in logstream_servicer.Logstream(Rendezvous(), context):
        pass

    assert context.set_code.called, "grpc error should be set"
    assert context.set_details.called, "grpc error should be set"


@pytest.mark.skipif(
    sys.platform == "win32", reason="Uses bash launcher script and psutil."
)
@pytest.mark.parametrize(
    ("script_body", "expected_exit_code"),
    [
        ("#!/bin/bash\nexit 43\n", 43),
        ("#!/bin/bash\nsleep 0.4\necho 'uv error' >&2\nexit 44\n", 44),
    ],
)
@patch("ray.util.client.server.proxier.CHECK_CHANNEL_TIMEOUT_S", 10)
def test_datapath_surfaces_exit_code_and_log_filename(
    tmp_path, script_body, expected_exit_code
):
    """Verify Datapath surfaces the child exit code and actual per-client
    stderr log filename promptly when the SpecificServer launcher exits
    (including silent exits and delayed exits after setup_worker exec).
    """
    from ray._private.runtime_env.context import RuntimeEnvContext

    launcher = tmp_path / f"fail_{expected_exit_code}.sh"
    launcher.write_text(script_body)
    launcher.chmod(0o755)

    log_dir = tmp_path / "logs"
    log_dir.mkdir()

    pm = proxier.ProxyManager(
        address="127.0.0.1:6379",
        runtime_env_agent_address="http://127.0.0.1:12345",
    )
    opened_files = []
    expected_err_names = []

    def get_log_file_handles(name, unique=False):
        out_path = log_dir / f"{name}.1.out"
        err_path = log_dir / f"{name}.1.err"
        expected_err_names.append(err_path.name)
        out_f = open(out_path, "w")
        err_f = open(err_path, "w")
        opened_files.extend([out_f, err_f])
        return out_f, err_f

    mock_node = MagicMock()
    mock_node.get_log_file_handles.side_effect = get_log_file_handles
    pm._node = mock_node
    pm._create_runtime_env = MagicMock(
        return_value=RuntimeEnvContext(py_executable=f"bash {launcher}").serialize()
    )

    servicer = proxier.DataServicerProxy(pm)
    job_config = JobConfig(runtime_env={"py_executable": f"bash {launcher}"})
    init_req = ray_client_pb2.DataRequest(
        req_id=1,
        init=ray_client_pb2.InitRequest(
            job_config=pickle.dumps(job_config),
            ray_init_kwargs=json.dumps({}),
            reconnect_grace_period=0,
        ),
    )
    context = MagicMock()
    context.invocation_metadata.return_value = [
        ("client_id", f"client_{expected_exit_code}"),
        ("reconnecting", "False"),
    ]

    try:
        start = time.monotonic()
        responses = list(servicer.Datapath(iter([init_req]), context))
        elapsed = time.monotonic() - start
    finally:
        for f in opened_files:
            f.close()

    assert len(responses) == 1
    assert responses[0].init.ok is False
    assert "Starting Ray client server failed" in responses[0].init.msg
    assert f"exit code {expected_exit_code}" in responses[0].init.msg
    assert expected_err_names[0] in responses[0].init.msg
    assert elapsed < 5.0


@patch("ray.util.client.server.proxier.CHECK_CHANNEL_TIMEOUT_S", 0.2)
def test_datapath_timeout_when_process_still_alive(tmp_path):
    """Verify Datapath reports the connect-timeout error with the actual
    per-client stderr log filename when the backend process is still running.
    """
    pm = proxier.ProxyManager(
        address="127.0.0.1:6379",
        runtime_env_agent_address="http://127.0.0.1:12345",
    )
    servicer = proxier.DataServicerProxy(pm)

    fake_proc = MagicMock()
    fake_proc.process.poll.return_value = None

    def fake_start_specific_server(client_id, job_config):
        server = pm._get_server_for_client(client_id)
        server.stderr_log_path = str(
            tmp_path / f"ray_client_server_{server.port}.2.err"
        )
        server.set_result(fake_proc)
        return True

    pm.start_specific_server = fake_start_specific_server

    init_req = ray_client_pb2.DataRequest(
        req_id=1,
        init=ray_client_pb2.InitRequest(
            job_config=pickle.dumps(JobConfig()),
            ray_init_kwargs=json.dumps({}),
            reconnect_grace_period=0,
        ),
    )
    context = MagicMock()
    context.invocation_metadata.return_value = [
        ("client_id", "client_alive"),
        ("reconnecting", "False"),
    ]

    responses = list(servicer.Datapath(iter([init_req]), context))
    assert len(responses) == 1
    assert responses[0].init.ok is False
    assert "Proxy failed to Connect to backend!" in responses[0].init.msg
    assert ".2.err" in responses[0].init.msg


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
