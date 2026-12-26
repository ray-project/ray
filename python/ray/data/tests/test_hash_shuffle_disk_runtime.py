"""Unit / integration tests for the disk-shuffle runtime primitives.

Covers the Arrow Flight fetch transport, ``ShuffleFileServer`` actor lifecycle,
the shard codec, prefetch layout, and error classification.
"""

import contextlib
import os
import socket
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest

from ray._private.authentication_test_utils import (
    reset_auth_token_state,
    set_auth_mode,
    set_env_auth_token,
)
from ray.actor import ActorClass, ActorHandle
from ray.data._internal.execution.operators.shuffle_operators import (
    disk_shuffle_runtime as _runtime,
)
from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_runtime import (  # noqa: E501
    _ENDPOINT_CACHE,
    _ENDPOINT_CACHE_LOCK,
    _FLIGHT_CHUNK,
    _RECORD_HEADER,
    _RECORD_MAGIC,
    _SHUFFLE_FILE_SERVER_NAMESPACE,
    ShuffleDiskError,
    ShuffleFileServer,
    ShuffleFileServerAnomalyError,
    _append_record,
    _compute_prefetch_layout,
    _counts_to_array,
    _decode_records,
    _encode_shard,
    _Endpoint,
    _fetch_from_file_server,
    _fetch_members,
    _file_server_name,
    _FileRanges,
    _group_by_server,
    _make_flight_server,
    _NodeFile,
    _NodeGroup,
    _NodeTable,
    _order_by_map_id,
    _partition_input,
    _PartitionWriter,
    _PwriteSink,
    _read_ipc,
    _record_ends,
    _SourceRef,
    _stream_members_flight,
)
from ray.data.tests.conftest import *  # noqa: F401, F403
from ray.exceptions import AuthenticationError
from ray.tests.conftest import *  # noqa: F401, F403


# ---------------------------------------------------------------------- helpers
def _make_file_server(tmp_path, shuffle_id="shuffle-0", node_id="node-1"):
    """Create a named (not detached) ShuffleFileServer; return (actor, endpoint)."""
    import ray

    actor_cls = cast(ActorClass[Any], ShuffleFileServer)
    actor = cast(
        ActorHandle[Any],
        actor_cls.options(
            name=_file_server_name(shuffle_id, node_id),
            namespace=_SHUFFLE_FILE_SERVER_NAMESPACE,
        ).remote(str(tmp_path)),
    )
    endpoint = cast(_Endpoint, ray.get(actor.endpoint.remote()))
    return actor, endpoint


def _clear_endpoint_cache(shuffle_id, node_id):
    with _ENDPOINT_CACHE_LOCK:
        _ENDPOINT_CACHE.pop(_file_server_name(shuffle_id, node_id), None)


@contextlib.contextmanager
def _running_flight_server(base_dir):
    """Start a bare Flight server (no Ray) on loopback; yield its
    (host, port, incarnation) endpoint (incarnation is a fixed test sentinel).
    """
    srv = _make_flight_server("127.0.0.1", str(base_dir))
    endpoint = _Endpoint("127.0.0.1", srv.port, "test-incarnation")
    try:
        yield endpoint
    finally:
        srv.shutdown()


_BINARY = getattr(os, "O_BINARY", 0)


def _read_at(fd, size, offset):
    os.lseek(fd, offset, os.SEEK_SET)
    return os.read(fd, size)


def _open_sink(tmp_path, size=64):
    """Open a fresh pwrite sink over a ``size``-byte file at offset 0."""
    fd = os.open(str(tmp_path / "sink.bin"), os.O_RDWR | os.O_CREAT | _BINARY, 0o644)
    os.ftruncate(fd, size)
    return fd, _PwriteSink(fd, base_offset=0)


# --------------------------------------------------------- _PwriteSink testers
def test_pwrite_sink_write(tmp_path):
    path = tmp_path / "sink.bin"
    fd = os.open(str(path), os.O_RDWR | os.O_CREAT | _BINARY, 0o644)
    try:
        os.ftruncate(fd, 32)
        sink = _PwriteSink(fd, base_offset=8)
        n = sink.write(b"hello")
        assert n == 5
        assert _read_at(fd, 5, 8) == b"hello"
        assert _read_at(fd, 5, 0) == b"\x00" * 5
    finally:
        os.close(fd)


def test_pwrite_sink_reset(tmp_path):
    path = tmp_path / "sink.bin"
    fd = os.open(str(path), os.O_RDWR | os.O_CREAT | _BINARY, 0o644)
    try:
        os.ftruncate(fd, 32)
        sink = _PwriteSink(fd, base_offset=4)
        sink.write(b"first")
        sink.reset()
        sink.write(b"AGAIN")
        assert _read_at(fd, 5, 4) == b"AGAIN"
    finally:
        os.close(fd)


# ----------------------------------------------- ShuffleFileServer actor lifecycle
def test_shuffle_file_server_lifecycle(ray_start_regular_shared_2_cpus, tmp_path):
    # Creating a file server should (1) mkdir the base_dir on disk, (2) return a
    # well-formed endpoint, and (3) leave the Flight endpoint reachable via TCP.
    sub = tmp_path / "does-not-exist-yet"
    _actor, (host, port, incarnation) = _make_file_server(sub)

    assert sub.exists() and sub.is_dir()
    assert isinstance(host, str) and host
    assert isinstance(port, int) and 1024 < port < 65536
    assert isinstance(incarnation, str) and incarnation

    s = socket.create_connection((host, port), timeout=5)
    s.close()


def test_fetch_unregistered_name_is_anomaly(ray_start_regular_shared_2_cpus, tmp_path):
    # Cache miss + no named actor in the shuffle namespace → _resolve raises.
    shuffle_id, node_id = "unregistered", "node-1"
    _clear_endpoint_cache(shuffle_id, node_id)
    fd, sink = _open_sink(tmp_path)
    try:
        with pytest.raises(ShuffleFileServerAnomalyError, match="not found"):
            _fetch_from_file_server(
                sink,
                shuffle_id,
                node_id,
                [_FileRanges(path="x.bin", ranges=[(0, 4)])],
            )
    finally:
        os.close(fd)


def test_fetch_killed_actor_is_anomaly(ray_start_regular_shared_2_cpus, tmp_path):
    # After ray.kill(no_restart=True) the name is gone, so _resolve's get_actor
    # raises ValueError (same mapping as unregistered, not ActorDiedError).
    import ray
    from ray._common.test_utils import wait_for_condition

    shuffle_id, node_id = "killed", "node-1"
    key = _file_server_name(shuffle_id, node_id)
    actor, _endpoint = _make_file_server(tmp_path, shuffle_id, node_id)
    ray.kill(actor, no_restart=True)

    def _name_gone():
        try:
            ray.get_actor(key, namespace=_SHUFFLE_FILE_SERVER_NAMESPACE)
            return False
        except ValueError:
            return True

    wait_for_condition(_name_gone)
    _clear_endpoint_cache(shuffle_id, node_id)
    fd, sink = _open_sink(tmp_path)
    try:
        with pytest.raises(ShuffleFileServerAnomalyError):
            _fetch_from_file_server(
                sink,
                shuffle_id,
                node_id,
                [_FileRanges(path="x.bin", ranges=[(0, 4)])],
            )
    finally:
        os.close(fd)


def test_fetch_restart_retry(ray_start_regular_shared_2_cpus, tmp_path):
    # Seed cache with the live endpoint, kill the actor process (max_restarts=-1
    # restarts it), then fetch: first stream hits the dead port, _resolve sees a
    # new incarnation and retries.
    from ray._common.test_utils import wait_for_condition
    from ray._private.test_utils import wait_for_pid_to_exit
    from ray.util.state import list_actors

    import psutil

    shuffle_id, node_id = "restart", "node-1"
    payload = b"SHARD_" * 8
    (tmp_path / "s.bin").write_bytes(payload)
    _actor, endpoint = _make_file_server(tmp_path, shuffle_id, node_id)
    key = _file_server_name(shuffle_id, node_id)

    def _pid():
        actors = list_actors(filters=[("name", "=", key)])
        return actors[0].pid if actors and actors[0].pid else None

    wait_for_condition(lambda: _pid() is not None)
    pid = _pid()
    assert pid is not None
    psutil.Process(pid).kill()
    wait_for_pid_to_exit(pid)
    with _ENDPOINT_CACHE_LOCK:
        _ENDPOINT_CACHE[key] = endpoint

    fd, sink = _open_sink(tmp_path, size=64)
    try:
        _fetch_from_file_server(
            sink,
            shuffle_id,
            node_id,
            [_FileRanges(path="s.bin", ranges=[(0, 24), (24, 24)])],
        )
        assert _read_at(fd, 48, 0) == payload
    finally:
        _clear_endpoint_cache(shuffle_id, node_id)
        os.close(fd)


def test_fetch_same_incarnation_escalate(tmp_path):
    # Actor still reachable via Ray (same incarnation) but Flight keeps failing
    # → retry once, then ShuffleFileServerAnomalyError. Cannot SIGKILL this:
    # kill either drops the name or changes incarnation.
    import pyarrow.flight as flight

    shuffle_id, node_id = "mock-shuffle", "node-1"
    _clear_endpoint_cache(shuffle_id, node_id)
    stream_calls = {"n": 0}

    def fake_stream(endpoint, members, sink):
        stream_calls["n"] += 1
        raise flight.FlightUnavailableError("down")

    def fake_ray_get(_ref):
        return _Endpoint("127.0.0.1", 1, "A")

    fd, sink = _open_sink(tmp_path)
    members = [_FileRanges(path="x.bin", ranges=[(0, 4)])]
    try:
        with (
            patch.object(_runtime, "_stream_members_flight", fake_stream),
            patch.object(_runtime.ray, "get_actor", return_value=MagicMock()),
            patch.object(_runtime.ray, "get", side_effect=fake_ray_get),
            patch.object(_runtime.time, "sleep"),
        ):
            with pytest.raises(ShuffleFileServerAnomalyError):
                _fetch_from_file_server(sink, shuffle_id, node_id, members)
        assert stream_calls["n"] == 2
    finally:
        _clear_endpoint_cache(shuffle_id, node_id)
        os.close(fd)


# ------------------------------------------------ Arrow Flight fetch transport
@pytest.mark.parametrize(
    "members_spec",
    [
        [("s.bin", [(0, 12)])],
        [("s.bin", [(0, 12), (12, 12)])],
        [("s.bin", [(0, 0)])],
        [("s.bin", [(0, 0), (0, 8), (8, 0)])],
        [("a.bin", [(0, 10)]), ("b.bin", [(0, 20)])],
        # Over _FLIGHT_CHUNK: two full chunks sent as read, then the tail.
        [("big.bin", [(0, 2 * _FLIGHT_CHUNK + 12345)])],
    ],
)
def test_layout_vs_wire(tmp_path, members_spec):
    # _compute_prefetch_layout predicts the bytes written into a group's
    # region; stream the same group via Flight and assert bytes-written matches
    # (and that the wire bytes are the requested ranges verbatim, in request
    # order: the files' records are self-framed, so nothing is added).
    file_bytes = {}
    members = []
    for path, ranges in members_spec:
        need = max((off + length for off, length in ranges), default=0)
        payload = (bytes(range(256)) * (need // 256 + 1))[:need]
        (tmp_path / path).write_bytes(payload)
        file_bytes[path] = payload
        members.append(_FileRanges(path=path, ranges=list(ranges)))

    group = _NodeGroup("shuffle-0", "node-1", members=members)
    total, _base_offsets, sizes = _compute_prefetch_layout([group])
    expected = b"".join(
        file_bytes[path][off : off + length]
        for path, ranges in members_spec
        for off, length in ranges
    )
    assert len(expected) == sizes[0] == total

    fd, sink = _open_sink(tmp_path, size=max(total, 1))
    try:
        with _running_flight_server(tmp_path) as endpoint:
            _stream_members_flight(
                endpoint,
                members,
                sink=sink,
            )
        written = sink._pos - sink._base_offset
        assert written == sizes[0] == len(expected)
        assert _read_at(fd, written, sink._base_offset) == expected
    finally:
        os.close(fd)


def test_flight_unreachable_raises_transport_error(tmp_path):
    # Bind a port with nothing listening -> connect refused. _stream_members_flight
    # does NOT translate; it raises the raw pyarrow FlightError (a retryable
    # transport fault that _fetch_from_file_server classifies).
    import pyarrow.flight as flight

    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]  # bound but never listen()ed
        fd, sink = _open_sink(tmp_path)
        try:
            with pytest.raises(flight.FlightError):
                _stream_members_flight(
                    _Endpoint("127.0.0.1", port, "test-incarnation"),
                    [_FileRanges(path="x.bin", ranges=[(0, 4)])],
                    sink=sink,
                )
        finally:
            os.close(fd)
    finally:
        s.close()


def test_flight_short_read_fails(tmp_path):
    # File shorter than the requested range: the header already promised `length`
    # bytes, so the server MUST fail the stream rather than truncate. A short send
    # silently desyncs every later frame at the client. SPARK-34534: response and
    # request correspondence is lost and data is silently mis-associated.
    import pyarrow as pa

    (tmp_path / "s.bin").write_bytes(b"only8byt")  # 8 bytes
    fd, sink = _open_sink(tmp_path)
    try:
        with _running_flight_server(tmp_path) as endpoint:
            # Server-side short-read raises mid-stream; the client surfaces it as a
            # raw ArrowInvalid (no translation), with the message preserved.
            with pytest.raises(pa.ArrowInvalid, match="short read"):
                _stream_members_flight(
                    endpoint,
                    [_FileRanges(path="s.bin", ranges=[(0, 64)])],  # asks for 64
                    sink=sink,
                )
    finally:
        os.close(fd)


def test_fetch_from_file_server(tmp_path):
    # _fetch_from_file_server resolves the file-server endpoint and streams every
    # member's ranges into the sink over one Flight client. Seed the endpoint
    # cache so _resolve returns without a Ray RPC (no Ray needed here), then
    # assert the shard bytes land in the sink.
    payload = b"SHARD_" * 8  # 48 bytes
    (tmp_path / "s.bin").write_bytes(payload)
    fd, sink = _open_sink(tmp_path)
    shuffle_id, node_id = "shuffle-0", "node-1"
    key = _file_server_name(shuffle_id, node_id)
    try:
        with _running_flight_server(tmp_path) as (host, port, incarnation):
            with _ENDPOINT_CACHE_LOCK:
                _ENDPOINT_CACHE[key] = _Endpoint(host, port, incarnation)
            try:
                _fetch_from_file_server(
                    sink,
                    shuffle_id,
                    node_id,
                    [_FileRanges(path="s.bin", ranges=[(0, 24), (24, 24)])],
                )
            finally:
                with _ENDPOINT_CACHE_LOCK:
                    _ENDPOINT_CACHE.pop(key, None)
        # The two ranges land back to back, verbatim.
        assert _read_at(fd, 48, 0) == payload
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    "mapper_node_id, local_files, expected",
    [
        pytest.param("node-1", ["a.shf", "b.shf"], b"LA01LA02LB02", id="same_node"),
        pytest.param("node-2", ["a.shf", "b.shf"], b"SA01SA02SB02", id="other_node"),
        # b.shf is missing once a.shf is copied, so the file server has to
        # refill a partly written sink from its start.
        pytest.param("node-1", ["a.shf"], b"SA01SA02SB02", id="same_node_file_missing"),
    ],
)
def test_fetch_members(tmp_path, mapper_node_id, local_files, expected):
    # The reducer runs on node-1. The mappers' paths and the file server hold
    # different bytes, so the sink shows which of the two was read.
    local_dir, served_dir = tmp_path / "local", tmp_path / "served"
    local_dir.mkdir()
    served_dir.mkdir()
    for name in local_files:
        (local_dir / name).write_bytes(
            {"a.shf": b"LA01LA02", "b.shf": b"LB01LB02"}[name]
        )
    (served_dir / "a.shf").write_bytes(b"SA01SA02")
    (served_dir / "b.shf").write_bytes(b"SB01SB02")
    members = [
        _FileRanges(path=str(local_dir / "a.shf"), ranges=[(0, 4), (4, 4)]),
        _FileRanges(path=str(local_dir / "b.shf"), ranges=[(4, 4)]),
    ]
    fd, sink = _open_sink(tmp_path)
    key = _file_server_name("shuffle-0", mapper_node_id)
    try:
        with _running_flight_server(served_dir) as endpoint:
            with _ENDPOINT_CACHE_LOCK:
                _ENDPOINT_CACHE[key] = endpoint
            _fetch_members(
                sink, "shuffle-0", mapper_node_id, members, local_node_id="node-1"
            )
        assert _read_at(fd, len(expected), 0) == expected
    finally:
        _clear_endpoint_cache("shuffle-0", mapper_node_id)
        os.close(fd)


def test_fetch_server_error_is_terminal(tmp_path):
    # A server-side error (here a missing file) surfaces as FlightServerError, a
    # FlightError subclass. It must be terminal, not retried as a transport fault:
    # _fetch_from_file_server re-raises it.
    import pyarrow.flight as flight

    fd, sink = _open_sink(tmp_path)
    shuffle_id, node_id = "shuffle-0", "node-1"
    key = _file_server_name(shuffle_id, node_id)
    try:
        with _running_flight_server(tmp_path) as (host, port, incarnation):
            with _ENDPOINT_CACHE_LOCK:
                _ENDPOINT_CACHE[key] = _Endpoint(host, port, incarnation)
            try:
                with pytest.raises(flight.FlightServerError):
                    _fetch_from_file_server(
                        sink,
                        shuffle_id,
                        node_id,
                        [_FileRanges(path="missing.bin", ranges=[(0, 4)])],
                    )
            finally:
                with _ENDPOINT_CACHE_LOCK:
                    _ENDPOINT_CACHE.pop(key, None)
    finally:
        os.close(fd)


@pytest.fixture
def token_auth(cleanup_auth_token_env):
    """Turn on token auth in this process with the token ``"a" * 32``."""
    set_auth_mode("token")
    set_env_auth_token("a" * 32)
    reset_auth_token_state()


@pytest.fixture
def token_auth_disabled(cleanup_auth_token_env):
    """Turn token auth off in this process."""
    set_auth_mode("disabled")
    reset_auth_token_state()


@pytest.fixture
def shard_dir(tmp_path):
    """A directory holding ``s.bin``, 48 bytes of ``SHARD_`` for a fetch."""
    (tmp_path / "s.bin").write_bytes(b"SHARD_" * 8)
    return tmp_path


def _flight_fetch(ep, headers):
    """Send a raw ``fetch`` of ``s.bin`` with the given call headers."""
    import pyarrow.flight as flight

    body = b'{"s": [["s.bin", [[0, 48]]]]}'
    with flight.connect(f"grpc://{ep.host}:{ep.port}") as client:
        return b"".join(
            r.body.to_pybytes()
            for r in client.do_action(
                flight.Action("fetch", body),
                flight.FlightCallOptions(headers=headers),
            )
        )


def test_flight_token_auth_accepts_cluster_token(shard_dir, token_auth):
    # With token auth on, the server serves a fetch that carries the cluster
    # token.
    fd, sink = _open_sink(shard_dir)
    try:
        with _running_flight_server(shard_dir) as ep:
            _stream_members_flight(
                ep, [_FileRanges(path="s.bin", ranges=[(0, 48)])], sink=sink
            )
            assert _read_at(fd, 48, 0) == b"SHARD_" * 8
    finally:
        os.close(fd)


@pytest.mark.parametrize(
    "headers",
    [[], [(b"authorization", b"Bearer " + b"b" * 32)]],
    ids=["no_token", "wrong_token"],
)
def test_flight_token_auth_rejects_bad_token(shard_dir, token_auth, headers):
    # With token auth on, the server rejects a fetch with no token or a wrong
    # token.
    import pyarrow.flight as flight

    with _running_flight_server(shard_dir) as ep:
        with pytest.raises(flight.FlightUnauthenticatedError, match="token is invalid"):
            _flight_fetch(ep, headers)


def test_flight_auth_disabled_rejects_auth_header(shard_dir, token_auth_disabled):
    # With token auth off, the server rejects a fetch that carries an auth
    # header, like Ray's gRPC servers, so a token-mode client fails instead
    # of fetching from a server that doesn't check its token.
    import pyarrow.flight as flight

    with _running_flight_server(shard_dir) as ep:
        with pytest.raises(
            flight.FlightUnauthenticatedError, match="token authentication disabled"
        ):
            _flight_fetch(ep, [(b"authorization", b"Bearer " + b"a" * 32)])


def test_flight_auth_disabled_serves_without_header(shard_dir, token_auth_disabled):
    # With token auth off, a fetch without an auth header is served.
    with _running_flight_server(shard_dir) as ep:
        assert _flight_fetch(ep, []) == b"SHARD_" * 8


def test_fetch_auth_rejection_is_terminal(tmp_path, token_auth):
    # A rejected token raises AuthenticationError at once: no re-resolve and
    # no retry, since an auth rejection is final.
    fd, sink = _open_sink(tmp_path)
    shuffle_id, node_id = "shuffle-0", "node-1"
    key = _file_server_name(shuffle_id, node_id)
    get_actor = MagicMock()
    try:
        with _running_flight_server(tmp_path) as ep:
            with _ENDPOINT_CACHE_LOCK:
                _ENDPOINT_CACHE[key] = ep
            try:
                with (
                    patch.object(
                        _runtime,
                        "get_auth_headers_if_auth_enabled",
                        return_value={"authorization": "Bearer " + "b" * 32},
                    ),
                    patch.object(_runtime.ray, "get_actor", get_actor),
                ):
                    with pytest.raises(
                        AuthenticationError,
                        match="shuffle file server on node node-1 rejected",
                    ):
                        _fetch_from_file_server(
                            sink,
                            shuffle_id,
                            node_id,
                            [_FileRanges(path="s.bin", ranges=[(0, 4)])],
                        )
            finally:
                with _ENDPOINT_CACHE_LOCK:
                    _ENDPOINT_CACHE.pop(key, None)
        get_actor.assert_not_called()
    finally:
        os.close(fd)


# --------------------------- reducer helpers (no Ray and no sockets)
def test_group_by_server():
    # Same (shuffle_id, node_id) collapses; distinct pairs stay separate.
    s0 = _SourceRef("shuffle-0", "node-1", _FileRanges("a", [(0, 4)]))
    s1 = _SourceRef("shuffle-0", "node-2", _FileRanges("b", [(0, 8)]))
    s2 = _SourceRef("shuffle-0", "node-1", _FileRanges("c", [(0, 2)]))

    groups = _group_by_server([s0, s1, s2])
    by_node = {g.node_id: g for g in groups}
    assert set(by_node) == {"node-1", "node-2"}

    # Members within a group are in original input order.
    assert [m.path for m in by_node["node-1"].members] == ["a", "c"]
    assert [m.path for m in by_node["node-2"].members] == ["b"]


def test_order_by_map_id_undoes_node_grouping():
    import pyarrow as pa

    # Tasks 0 and 2 landed on node-1, task 1 on node-2: the fetch groups decode
    # as [t2, t0], [t1] (append order within a node file is arbitrary) but the
    # reducer must see map task order.
    t0, t1, t2 = [pa.table({"v": [i]}) for i in range(3)]

    ordered = _order_by_map_id([[(2, t2), (0, t0)], [(1, t1)]])

    assert ordered == [t0, t1, t2]


def test_compute_prefetch_layout():
    # Each range contributes its length to the group's size (records are
    # streamed verbatim). base_offsets are the running cumulative sum.
    g0 = _NodeGroup(
        "shuffle-0",
        "node-1",
        members=[
            _FileRanges(path="a", ranges=[(0, 10), (10, 10)]),  # 20
        ],
    )
    g1 = _NodeGroup(
        "shuffle-0",
        "node-2",
        members=[
            _FileRanges(path="b", ranges=[(0, 100)]),  # 100
        ],
    )
    total, base_offsets, sizes = _compute_prefetch_layout([g0, g1])
    assert sizes == [20, 100]
    assert base_offsets == [0, 20]
    assert total == 120

    # Empty layout.
    assert _compute_prefetch_layout([]) == (0, [], [])


# -------------------------------------------------------- shard codec roundtrip
def test_encode_read_ipc_roundtrip():
    import pyarrow as pa

    # Multi-chunk table to exercise combine_chunks in _encode_shard.
    t = pa.concat_tables(
        [
            pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]}),
            pa.table({"a": [4, 5], "b": ["p", "q"]}),
        ]
    )
    buf = _encode_shard(t)
    assert _read_ipc(buf).equals(t.combine_chunks())


def _read_record(prefix, partition_id, off, length, map_id=None):
    """Return the IPC frame of the record at ``off`` (``_RECORD_HEADER``)."""
    with open(f"{prefix}_p{partition_id}.shf", "rb") as f:
        f.seek(off)
        record = f.read(length)
    magic, frame_len, rec_map_id, _attempt_token = _RECORD_HEADER.unpack(
        record[: _RECORD_HEADER.size]
    )
    assert magic == _RECORD_MAGIC
    assert frame_len == length - _RECORD_HEADER.size
    if map_id is not None:
        assert rec_map_id == map_id
    return record[_RECORD_HEADER.size :]


def test_partition_writer_combine_path(tmp_path):
    # Writer decides combine path once per map from the schema: native (fast) for
    # plain columns, extension-safe (transform) when any column is an extension.
    import numpy as np
    import pyarrow as pa

    from ray.data.extensions.tensor_extension import ArrowTensorArray

    prefix = str(tmp_path / "node")
    # (1) non-extension -> native; frame round-trips to the combined table.
    w = _PartitionWriter(prefix, map_id=0, attempt_token=11, compression="lz4")
    w.add_shard(0, pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]}))
    w.add_shard(0, pa.table({"a": [4, 5], "b": ["p", "q"]}))
    w.flush_all()
    assert w._combine_native_ok is True
    off, length = w.index[0][0]
    expected = pa.concat_tables(
        [
            pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]}),
            pa.table({"a": [4, 5], "b": ["p", "q"]}),
        ]
    ).combine_chunks()
    assert _read_ipc(_read_record(prefix, 0, off, length)).equals(expected)

    # (2) extension (tensor) column -> transform-safe path, still writes a frame.
    ext = pa.table({"t": ArrowTensorArray.from_numpy(np.arange(12.0).reshape(3, 4))})
    w2 = _PartitionWriter(prefix, map_id=1, attempt_token=12, compression="zstd")
    w2.add_shard(0, ext)
    w2.add_shard(0, ext)
    w2.flush_all()
    assert w2._combine_native_ok is False
    assert w2.index[0][0][1] > 0


def test_decoded_stats_tracks_rows_when_nbytes_zero(tmp_path):
    """A null-typed table has rows with tbl.nbytes == 0. num_rows must
    record those rows; decoded_bytes stays nbytes-only.
    """
    import pyarrow as pa

    tbl = pa.table({"k": pa.nulls(10)})
    assert tbl.num_rows == 10
    assert tbl.nbytes == 0

    w = _PartitionWriter(
        str(tmp_path / "node"), map_id=0, attempt_token=0, compression="none"
    )
    w.add_shard(0, tbl)
    w.flush_all()

    rows = _counts_to_array(w.rows_per_partition, num_partitions=4)
    nbytes = _counts_to_array(w.decoded_bytes_per_partition, num_partitions=4)
    assert rows.shape == (4,)
    assert rows[0] == 10
    assert not rows[1:].any()
    assert nbytes.shape == (4,)
    assert nbytes[0] == 0
    assert not nbytes[1:].any()


def test_partition_writer_splits_oversized_partition(tmp_path):
    """A partition over the decoded-byte budget is written as several
    records, one writev each, that decode back to the same table in write
    order; the handle reports the end of the last one."""
    import pyarrow as pa

    prefix = str(tmp_path / "node")
    tbl = pa.table({"v": list(range(5000))})
    w = _PartitionWriter(
        prefix,
        map_id=3,
        attempt_token=7,
        compression="lz4",
        max_record_decoded_bytes=8 * 1024,
    )
    w.add_shard(0, tbl)
    w.flush_all()

    ranges = w.index[0]
    size = os.path.getsize(f"{prefix}_p0.shf")
    assert len(ranges) > 1
    assert all(
        off + length == nxt for (off, length), (nxt, _) in zip(ranges, ranges[1:])
    )
    assert sum(length for _, length in ranges) == size
    assert _record_ends(w.index, 2).tolist() == [size, 0]

    fd = os.open(f"{prefix}_p0.shf", os.O_RDONLY | _BINARY)
    try:
        records = _decode_records(fd, 0, size, {3: 7}, "lz4")
    finally:
        os.close(fd)
    assert len(records) == len(ranges)
    assert pa.concat_tables(_order_by_map_id([records])).equals(tbl)


@pytest.mark.parametrize(
    "portable", [pytest.param(False, id="native"), pytest.param(True, id="portable")]
)
def test_append_record_concurrent_writers_stay_contiguous(
    tmp_path, monkeypatch, portable
):
    """Map tasks on one node append to the same partition file concurrently.
    Every (offset, length) a writer gets back must cover exactly its own
    record: no interleaving, no two writers sharing bytes, and the records
    pack the file with no gaps."""
    from concurrent.futures import ThreadPoolExecutor

    import pyarrow as pa

    if portable:
        monkeypatch.delattr(os, "writev", raising=False)

    prefix = str(tmp_path / "node")
    n_writers, n_records = 8, 40

    def write_all(writer_id):
        out = []
        for i in range(n_records):
            w = _PartitionWriter(
                prefix, map_id=writer_id, attempt_token=i, compression="lz4"
            )
            # Varying sizes so records do not line up by accident.
            w.add_shard(0, pa.table({"w": [writer_id] * (i + 1), "i": [i] * (i + 1)}))
            w.flush_all()
            out.append((writer_id, i, w.index[0][0]))
        return out

    with ThreadPoolExecutor(n_writers) as ex:
        records = [r for rs in ex.map(write_all, range(n_writers)) for r in rs]

    size = os.path.getsize(f"{prefix}_p0.shf")
    ranges = sorted(rng for _, _, rng in records)
    assert ranges[0][0] == 0
    assert all(sum(a) == b[0] for a, b in zip(ranges, ranges[1:]))
    assert sum(ranges[-1]) == size
    for writer_id, i, (off, length) in records:
        tbl = _read_ipc(_read_record(prefix, 0, off, length, map_id=writer_id))
        assert tbl.column("w").to_pylist() == [writer_id] * (i + 1)
        assert tbl.column("i").to_pylist() == [i] * (i + 1)


def test_node_files_are_named_by_node_id(ray_start_regular_shared_2_cpus, tmp_path):
    """Raylets that share a temp dir share ``out_dir``; the node id in the
    file name keeps each node's file server serving only its own records."""
    import pyarrow as pa

    import ray
    from ray.data._internal.execution.operators.shuffle_operators.disk_shuffle_tasks import (  # noqa: E501
        _write_disk_shuffle_file,
    )

    handle = _write_disk_shuffle_file(
        [pa.table({"k": [1, 2]})],
        partition_fn=lambda table: {0: table},
        num_partitions=1,
        out_dir=str(tmp_path),
        map_id=0,
        shuffle_id="shuffle-0",
        compression="none",
        block_transformer=None,
    )
    node_id = ray.get_runtime_context().get_node_id()
    assert handle["node_id"] == node_id
    assert handle["path"] == str(tmp_path / f"node_{node_id}")
    assert os.path.getsize(f"{handle['path']}_p0.shf") == handle["record_ends"][0]


def test_shuffle_without_positional_io(tmp_path, monkeypatch):
    """Fetch two records out of order into one file, then decode in map order."""
    from concurrent.futures import ThreadPoolExecutor

    import pyarrow as pa

    for name in ("writev", "pread", "pwrite"):
        monkeypatch.delattr(os, name, raising=False)

    path = str(tmp_path / "map.shf")
    tables = [pa.table({"v": [b"\r\n\x1a"] * n}) for n in (1, 37)]
    ranges = [
        _append_record(path, i, 7, _encode_shard(table, "none"))
        for i, table in enumerate(tables)
    ]
    size = sum(length for _, length in ranges)
    fd, _ = _open_sink(tmp_path, size)
    try:

        def fetch(span):
            sink = _PwriteSink(fd, span[0])
            for chunk in _runtime._iter_range_chunks(path, [span]):
                sink.write(chunk)

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(fetch, reversed(ranges)))
        records = _decode_records(fd, 0, size, {0: 7, 1: 7}, "none")
        assert records == list(enumerate(tables))
    finally:
        os.close(fd)


def test_append_record_offsets_are_record_relative(tmp_path):
    path = str(tmp_path / "node_p3.shf")
    import pyarrow as pa

    r0 = _append_record(path, 4, 100, pa.py_buffer(b"abc"))
    r1 = _append_record(path, 9, 200, pa.py_buffer(b"defgh"))
    assert r0 == (0, _RECORD_HEADER.size + 3)
    assert r1 == (r0[1], _RECORD_HEADER.size + 5)
    with open(path, "rb") as f:
        assert f.read() == (
            _RECORD_HEADER.pack(_RECORD_MAGIC, 3, 4, 100)
            + b"abc"
            + _RECORD_HEADER.pack(_RECORD_MAGIC, 5, 9, 200)
            + b"defgh"
        )


def test_decode_records_keeps_committed_tokens_in_file_order(tmp_path):
    """A node file can hold records of a map task attempt that died after
    appending; only the attempt the regroup published is decoded."""
    import pyarrow as pa

    path = str(tmp_path / "node_p0.shf")
    frames = {
        (1, 10): pa.table({"v": [1]}),
        (0, 20): pa.table({"v": [0]}),  # dead attempt of map 0
        (0, 21): pa.table({"v": [100]}),  # its retry
    }
    for (map_id, attempt_token), tbl in frames.items():
        _append_record(path, map_id, attempt_token, _encode_shard(tbl, "lz4"))
    size = os.path.getsize(path)

    fd = os.open(path, os.O_RDONLY | _BINARY)
    try:
        records = _decode_records(fd, 0, size, {0: 21, 1: 10}, "lz4")
        assert [(m, t.column("v").to_pylist()) for m, t in records] == [
            (1, [1]),
            (0, [100]),
        ]
        # A region ending inside a record is a torn write: fail, never desync.
        with pytest.raises(RuntimeError, match="torn record"):
            _decode_records(fd, 0, size - 1, {0: 21, 1: 10}, "lz4")
        with pytest.raises(RuntimeError, match="torn record header"):
            _decode_records(fd, 0, _RECORD_HEADER.size - 1, {}, "lz4")
    finally:
        os.close(fd)


def test_decode_records_never_reads_partial_record_past_committed_end(tmp_path):
    """A map task killed mid-write leaves a partial record whose header still
    claims the full length. The regroup grows a file's size only to the ends
    of committed records, so a partial record after them is never read; a
    region that reaches into it raises instead of decoding on."""
    import pyarrow as pa

    path = str(tmp_path / "node_p0.shf")
    _, committed_end = _append_record(
        path, 0, 10, _encode_shard(pa.table({"v": [1]}), "lz4")
    )
    frame = _encode_shard(pa.table({"v": [2]}), "lz4")
    with open(path, "ab") as f:
        f.write(_RECORD_HEADER.pack(_RECORD_MAGIC, frame.size, 1, 11))
        f.write(frame.to_pybytes()[: frame.size // 2])

    fd = os.open(path, os.O_RDONLY | _BINARY)
    try:
        records = _decode_records(fd, 0, committed_end, {0: 10}, "lz4")
        assert [(m, t.column("v").to_pylist()) for m, t in records] == [(0, [1])]
        with pytest.raises(RuntimeError, match="torn record"):
            _decode_records(fd, 0, os.path.getsize(path), {0: 10}, "lz4")
    finally:
        os.close(fd)


@pytest.mark.parametrize("header_cut", [1, 7, 8, 20, 31])
def test_decode_records_skips_torn_record_in_the_middle(tmp_path, header_cut):
    """A writer killed mid-append leaves a prefix of its record, cut inside
    the payload or inside the 32-byte header itself, with later records
    appended after it. The reducer must not trust what it reads there: it
    scans for the next magic from the next byte on, passing over a magic
    that occurs inside a torn payload, and skips a dead attempt's whole
    record the same way. No committed record may be skipped."""
    import pyarrow as pa

    path = str(tmp_path / "node_p0.shf")

    def record(map_id, token, value):
        return _append_record(
            path, map_id, token, _encode_shard(pa.table({"v": [value]}), "none")
        )

    record(0, 10, "a")
    # Map 1, attempt 19: killed ``header_cut`` bytes into its header.
    frame = _encode_shard(
        pa.table({"v": [_RECORD_MAGIC.decode("latin-1") * 4]}), "none"
    )
    with open(path, "ab") as f:
        f.write(_RECORD_HEADER.pack(_RECORD_MAGIC, frame.size, 1, 19)[:header_cut])
    # Map 1, attempt 20: killed mid-payload. Uncompressed so the magic planted
    # in the payload lands in the file verbatim, as a false lead for the scan.
    with open(path, "ab") as f:
        f.write(_RECORD_HEADER.pack(_RECORD_MAGIC, frame.size, 1, 20))
        f.write(frame.to_pybytes()[: frame.size - 16])
    record(2, 30, "c")
    record(3, 40, "dead but whole")  # attempt that died after writing
    _, last = record(1, 21, "b")  # map 1's retry
    size = os.path.getsize(path)

    fd = os.open(path, os.O_RDONLY | _BINARY)
    try:
        records = _decode_records(fd, 0, size, {0: 10, 1: 21, 2: 30}, "none")
    finally:
        os.close(fd)
    assert [(m, t.column("v").to_pylist()) for m, t in records] == [
        (0, ["a"]),
        (2, ["c"]),
        (1, ["b"]),
    ]


def test_decode_records_does_not_trust_dead_record_length(tmp_path):
    """A cut dead record whose header claims a length that, by coincidence,
    ends exactly where a later record starts must not be skipped by that
    length: the committed record between would be lost. The reader scans
    from the next byte instead."""
    import pyarrow as pa

    path = str(tmp_path / "node_p0.shf")
    frame_b = _encode_shard(pa.table({"v": ["b"]}), "none")
    cut_payload = 100
    # Dead attempt of map 0: header + 100 payload bytes, claiming a length
    # that lands on the start of map 0's retry, right after map 1's record.
    claimed = cut_payload + _RECORD_HEADER.size + frame_b.size
    with open(path, "ab") as f:
        f.write(_RECORD_HEADER.pack(_RECORD_MAGIC, claimed, 0, 10))
        f.write(b"x" * cut_payload)
    _append_record(path, 1, 20, frame_b)
    _append_record(path, 0, 11, _encode_shard(pa.table({"v": ["a"]}), "none"))

    fd = os.open(path, os.O_RDONLY | _BINARY)
    try:
        records = _decode_records(fd, 0, os.path.getsize(path), {0: 11, 1: 20}, "none")
    finally:
        os.close(fd)
    assert [(m, t.column("v").to_pylist()) for m, t in records] == [
        (1, ["b"]),
        (0, ["a"]),
    ]


def test_partition_input():
    """One source per node with records for this partition, naming the node
    file of that partition and its whole size; empty files are skipped."""
    import numpy as np
    import pyarrow as pa

    sizes_a = np.zeros(8, dtype=np.int64)
    sizes_a[7] = 26
    schema = pa.schema([("v", pa.int64())])
    table = _NodeTable(
        sizes_by_node={
            _NodeFile("s", "node-1", "/a/node"): sizes_a,
            _NodeFile("s", "node-2", "/b/node"): np.zeros(8, dtype=np.int64),
        },
        committed_token_by_map_id={0: 5, 1: 6},
        schema=schema,
    )
    inp = _partition_input(table, partition_id=7)
    assert inp.schema == schema
    assert inp.committed_token_by_map_id == {0: 5, 1: 6}
    assert [(s.node_id, s.file.path, s.file.ranges) for s in inp.sources] == [
        ("node-1", "/a/node_p7.shf", [(0, 26)]),
    ]


# --------------------------------------------------- error class sanity checks
def test_shuffle_disk_error_is_runtime_error_subclass():
    assert issubclass(ShuffleDiskError, RuntimeError)
    assert not issubclass(ShuffleDiskError, ShuffleFileServerAnomalyError)


def test_shuffle_file_server_anomaly_error_is_runtime_error_subclass():
    assert issubclass(ShuffleFileServerAnomalyError, RuntimeError)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
