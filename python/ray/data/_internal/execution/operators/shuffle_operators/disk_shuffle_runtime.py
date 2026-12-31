"""Disk-shuffle file-transport runtime: Arrow Flight transport, per-node
ShuffleFileServer actor, prefetch layout, error hierarchy. Imported by the
map/reduce task bodies in ``disk_shuffle_tasks``."""

import errno
import json
import logging
import os
import pickle
import struct
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Tuple,
    TypedDict,
    Union,
    cast,
)

import numpy as np
import pyarrow as pa

import ray
from ray._private.authentication.authentication_constants import (
    AUTHORIZATION_HEADER_NAME,
    TOKEN_AUTH_ERROR_MESSAGE,
    TOKEN_AUTH_FIX_MESSAGE,
    TOKEN_INVALID_ERROR_MESSAGE,
)
from ray._private.authentication.authentication_utils import (
    is_token_auth_enabled,
    validate_request_token,
)
from ray._private.authentication.http_token_authentication import (
    get_auth_headers_if_auth_enabled,
)
from ray.data._internal.arrow_ops import transform_pyarrow
from ray.data._internal.util import GiB, MiB
from ray.data._internal.utils.transform_pyarrow import _is_pa_extension_type
from ray.exceptions import (
    ActorDiedError,
    ActorUnschedulableError,
    AuthenticationError,
)
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

if TYPE_CHECKING:
    from ray.data._internal.planner.exchange.sort_task_spec import SortKey

logger = logging.getLogger(__name__)

# ShuffleFileServer actor identity. Name is deterministic in (shuffle_id, node_id).
_SHUFFLE_FILE_SERVER_NAMESPACE = "ray_data_shuffle_disk"

# pyarrow-supported shard codecs (``"none"``/``None`` = uncompressed). Rides
# ``data_context.shuffle_compression``.
Compression = Optional[
    Literal[
        "none", "gzip", "bz2", "brotli", "lz4", "lz4_frame", "lz4_raw", "zstd", "snappy"
    ]
]


# =============================================================================
# SHARED: shard codec, ShuffleFileServer identity/lookup, the
# ShuffleHandle type, and the error hierarchy, which are used by both map and reduce.
# =============================================================================
# Largest record (header + frame) a mapper may append. Linux moves at most
# MAX_RW_COUNT bytes in one ``writev`` or ``pread``, and a record is written
# and read in one call each. Checked before the write (``_PartitionWriter``):
# past the cap every attempt would write short and leave its bytes dead in
# the shared file.
_MAX_RECORD_BYTES: int = 0x7FFFF000
# A partition whose decoded bytes exceed this is written as several records
# (``_PartitionWriter``), each a row slice encoded on its own. lz4 and zstd
# never grow input by more than a few percent, so every record stays well
# under ``_MAX_RECORD_BYTES``.
_MAX_RECORD_DECODED_BYTES: int = GiB


# ----------------------------------------------------------------- Arrow IPC
# Shard wire format: [u64 uncompressed_size][codec(whole IPC stream)]
_WF_HEADER = struct.Struct("<Q")


def _codec_for(compression: Optional[str]) -> Optional["pa.Codec"]:
    """Codec name -> pa.Codec; None/"none" -> None (pyarrow has no "none" codec)."""
    if not compression or compression.lower() == "none":
        return None
    return pa.Codec(compression)


def _encode_shard(
    table: pa.Table, compression: Optional[str] = "lz4", combine_native: bool = False
) -> pa.Buffer:
    """Encode a partition shard as a whole-frame blob (one codec frame per shard,
    vs Arrow's per-buffer IPC compression)."""
    if table.num_columns > 0:
        if combine_native:
            try:
                table = table.combine_chunks()
            except pa.ArrowInvalid:
                # >2 GiB string offsets overflow int32 during native combine
                # (esp. nested in struct/list); use the extension-safe path.
                table = transform_pyarrow.combine_chunks(table)
        else:
            table = transform_pyarrow.combine_chunks(table)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as w:  # uncompressed inner IPC
        for batch in table.to_batches():
            w.write_batch(batch)
    raw = sink.getvalue()
    codec = _codec_for(compression)
    out = pa.BufferOutputStream()
    out.write(_WF_HEADER.pack(raw.size))
    out.write(raw if codec is None else codec.compress(raw))
    return out.getvalue()


def _read_ipc(
    buf: Union[bytes, "pa.Buffer", memoryview], compression: Optional[str] = "lz4"
) -> pa.Table:
    """Decode a whole-frame shard: read the u64 size header, one decompress of
    the rest (per ``compression``, same value the map encoded with), then read
    the (uncompressed) inner IPC stream."""
    src = buf if isinstance(buf, pa.Buffer) else pa.py_buffer(buf)
    n = _WF_HEADER.unpack_from(memoryview(src))[0]
    body = src.slice(_WF_HEADER.size)
    codec = _codec_for(compression)
    raw = body if codec is None else codec.decompress(body, decompressed_size=n)
    with pa.ipc.open_stream(raw) as r:
        return r.read_all()


def _file_server_name(shuffle_id: str, node_id: str) -> str:
    return f"shuffle_file_server:{shuffle_id}:{node_id}"


class ShuffleHandle(TypedDict, total=False):
    """What a map task returns, read only by the driver's regroup operator.

    The regroup folds every handle of an input into one node table (file
    sizes, committed attempt tokens, schema) that its reducers receive;
    reducers never see a handle.
    """

    # Node-file prefix: this task's record for partition ``p`` is in
    # ``{path}_p{p}.shf``, shared by every map task on the node.
    path: str
    # Index of the map task; stamped into each record so the reducer can
    # restore map task order whatever the append order.
    map_id: int
    # Random 64-bit token of this task attempt, stamped into each record.
    # The regroup commits the token of the attempt that returned this
    # handle; the reducer skips records with any other token (a dead
    # attempt's).
    attempt_token: int
    # Dense per-partition record ends (see _record_ends): entry ``p`` is the
    # end offset of this task's last record in ``{path}_p{p}.shf``, 0 when
    # it wrote none. The regroup folds these into each node file's size.
    record_ends: "np.ndarray"  # shape [num_partitions], int64
    # Dense per-partition row counts (see _counts_to_array). Empty-partition
    # gating uses this, not ``decoded_bytes``: a ``null``-typed table can
    # have ``num_rows > 0`` with ``tbl.nbytes == 0``.
    num_rows: "np.ndarray"  # shape [num_partitions], int64
    # Dense per-partition decoded-byte counts (see _counts_to_array):
    # pre-compression ``tbl.nbytes``. Used for reduce memory estimates.
    decoded_bytes: "np.ndarray"  # shape [num_partitions], int64
    shuffle_id: str
    node_id: str
    # First schema the task saw; types an empty partition's output.
    schema: Optional["pa.Schema"]
    # Disk sort runs only: the key sample and the run's totals. The chunk
    # index stays on the mapper's node (``_write_run_index``).
    key_sample: "pa.Table"
    run_num_rows: int
    run_decoded_bytes: int


class _NodeFile(NamedTuple):
    """One node's partition files for one shuffle: ``{prefix}_p{p}.shf``,
    served by the ``ShuffleFileServer`` named by ``(shuffle_id, node_id)``."""

    shuffle_id: str
    node_id: str
    prefix: str


class _NodeTable(TypedDict):
    """One input's node files and committed attempts, folded from its map
    handles by the regroup. One object per input, shared by every reducer of
    the input; ``_partition_input`` picks one partition out of it."""

    # Node file -> [P] sizes of its partition files: the end of the last
    # committed record in ``{prefix}_p{p}.shf``, 0 when it has none.
    sizes_by_node: Dict[_NodeFile, "np.ndarray"]
    # map id -> attempt token of the attempt whose handle arrived; the
    # reducer keeps only records carrying it.
    committed_token_by_map_id: Dict[int, int]
    # Schema from the lowest map id that saw rows; types an empty
    # partition's output. None when no map task saw a row.
    schema: Optional["pa.Schema"]


class _Endpoint(NamedTuple):
    """A file server's Flight endpoint. ``host``/``port`` are where to connect;
    ``incarnation`` identifies the server process so a restart is detectable."""

    host: str
    port: int
    incarnation: str


class ShuffleDiskError(RuntimeError):
    """Terminal: reducer's local disk exhausted (ENOSPC / EDQUOT).
    Retrying doesn't reclaim space."""


# errno values that indicate the reducer's local disk is exhausted.
# EDQUOT is glibc's quota-exceeded error; not all platforms expose it.
_DISK_EXHAUSTED_ERRNOS = frozenset(
    e
    for e in (
        errno.ENOSPC,
        getattr(errno, "EDQUOT", None),
    )
    if e is not None
)


def _is_disk_exhausted(exc: BaseException) -> bool:
    return isinstance(exc, OSError) and exc.errno in _DISK_EXHAUSTED_ERRNOS


class ShuffleFileServerAnomalyError(RuntimeError):
    """Terminal shuffle file-server failure: a driver-level retry cannot fix it.

    The server is a named actor owned by the driver-side regroup operator,
    created with ``max_restarts=-1``, ``max_task_retries=-1`` and
    ``NodeAffinitySchedulingStrategy(node_id, soft=False)``. Ray auto-restarts
    it on any mid-life crash and holds ``endpoint()`` calls until the restart
    completes, so a transient ``ActorUnavailableError`` never reaches us. The
    anomalous states we key off of are:

    - ``ActorDiedError``          -> ``__init__`` raised, the owning driver
                                    exited, or ``ray.kill(actor, no_restart=True)``
                                    (the regroup operator's teardown).
    - ``ActorUnschedulableError`` -> pinned node is gone; ``soft=False`` blocks
                                    relocation. Terminal at the shuffle layer;
                                    an upstream lineage layer must re-execute
                                    the mapper on healthy capacity.
    - ``ValueError`` (from ``ray.get_actor``) -> actor name is not registered
                                                (never created or gc'd).
    - The Flight fetch failed but the server's incarnation is unchanged and Ray
      RPC still works, which is often a network-configuration problem
      (``NetworkPolicy``, firewall, routing).
    """


# =============================================================================
# MAP SIDE (map tasks): buffer per-partition shards, seal them to one file, and
# build the ShuffleHandle's dense range index plus per-partition row/byte
# counts. What this writes is exactly what the SERVER serves and the FETCH
# side reads.
# =============================================================================
def _record_ends(
    index: Dict[int, List[Tuple[int, int]]], num_partitions: int
) -> "np.ndarray":
    """Dense per-partition end offset of this task's last record, 0 for a
    partition it wrote nothing for."""
    ends = np.zeros(num_partitions, dtype=np.int64)
    for partition_id, ranges in index.items():
        ends[partition_id] = max(offset + length for offset, length in ranges)
    return ends


def _counts_to_array(counts: Dict[int, int], num_partitions: int) -> "np.ndarray":
    """Dense per-partition int64 counts, indexed by partition_id.

    Absent partitions stay 0. Used for both ``num_rows`` (``tbl.num_rows``)
    and ``decoded_bytes`` (``tbl.nbytes``).
    """
    arr = np.zeros(num_partitions, dtype=np.int64)
    for partition_id, n in counts.items():
        arr[partition_id] = n
    return arr


# Record header in a node partition file: a fixed magic, then (frame length
# excluding the header, map task id, attempt token) as big-endian u64. The
# map id orders records in the reducer; the token picks the committed
# attempt's. The magic lets the reducer find the next record after one a
# killed writer left half-written (``_decode_records``); its last two bytes
# are a format version.
_RECORD_MAGIC = b"RAYSHF\x01\x00"
_RECORD_HEADER = struct.Struct(">8sQQQ")
# Read size while scanning a torn record for the next magic.
_SCAN_CHUNK = MiB


# Fetch threads and the decoder share a file descriptor. On Windows a seek
# and its I/O must be one critical section, including across reads and writes.
_POSITION_LOCK = threading.Lock()


def _pread(fd: int, size: int, offset: int) -> bytes:
    if hasattr(os, "pread"):
        return os.pread(fd, size, offset)
    with _POSITION_LOCK:
        os.lseek(fd, offset, os.SEEK_SET)
        return os.read(fd, size)


def _pwrite(fd: int, data: memoryview, offset: int) -> int:
    if hasattr(os, "pwrite"):
        return os.pwrite(fd, data, offset)
    with _POSITION_LOCK:
        os.lseek(fd, offset, os.SEEK_SET)
        return os.write(fd, data)


def _append_record(
    path: str, map_id: int, attempt_token: int, buf: "pa.Buffer"
) -> Tuple[int, int]:
    """Append one ``[header][frame]`` record to ``path`` and return its
    ``(offset, length)``, header included.

    - On POSIX, ``O_APPEND`` makes the kernel place
      each ``writev`` at end-of-file under the inode lock, and the offset is
      the descriptor's position after the write minus the record length.
      This holds on a local filesystem (Ray's temp dir), not NFS.
    - A short write (disk full) raises, so the task fails instead of
      publishing a truncated record; nothing references the partial bytes.
      Records over ``_MAX_RECORD_BYTES`` are rejected before the write.
    """
    size = _RECORD_HEADER.size + buf.size
    header = _RECORD_HEADER.pack(_RECORD_MAGIC, buf.size, map_id, attempt_token)
    if hasattr(os, "writev"):
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            written = os.writev(fd, [header, memoryview(buf)])
            end = os.lseek(fd, 0, os.SEEK_CUR)
        finally:
            os.close(fd)
    else:
        # Windows append is not atomic across map processes. Lock only this
        # partition, including the offset lookup, without copying the frame.
        from filelock import FileLock

        with FileLock(f"{path}.lock"), open(path, "ab", buffering=0) as f:
            written = f.write(header)
            if written == len(header):
                written += f.write(buf)
            end = f.tell()
    if written != size:
        raise RuntimeError(
            f"short write to {path}: {written} of {size} bytes (disk full?)"
        )
    return end - size, size


def _decode_records(
    fd: int,
    base: int,
    size: int,
    committed_token_by_map_id: Mapping[int, int],
    compression: Optional[str],
) -> List[Tuple[int, pa.Table]]:
    """Return ``(map_id, table)`` for every committed record in
    ``[base, base + size)`` of the file behind ``fd``, in file order.

    - A record is kept iff ``committed_token_by_map_id[map_id]`` equals its
      attempt token. A committed record is whole: its writer's append
      returned in full before the handle reached the driver.
    - Everything else is a dead attempt's record, whole or cut at any byte
      by a kill, header included. Its header is never trusted (a cut
      record's claimed end can land on a later header by coincidence and
      hide a committed record behind it), so the next header is found by
      scanning for the magic from the next byte on; a dead record costs
      one scan of its bytes and nothing else.
    - A committed record running past the region, or bytes with no header
      after them, raise: the file is corrupt beyond what a dead attempt
      explains. Bytes that start no header are read as a cut record, so a
      committed record whose header was overwritten is skipped, not
      reported.
    """
    out: List[Tuple[int, pa.Table]] = []
    pos, end = base, base + size
    header_size = _RECORD_HEADER.size
    while pos < end:
        if pos + header_size > end:
            raise RuntimeError(f"torn record header at {pos} (region ends at {end})")
        magic, length, map_id, attempt_token = _RECORD_HEADER.unpack(
            _pread(fd, header_size, pos)
        )
        if (
            magic == _RECORD_MAGIC
            and committed_token_by_map_id.get(map_id) == attempt_token
        ):
            record_end = pos + header_size + length
            if record_end > end:
                raise RuntimeError(
                    f"torn record at {pos}: {length} bytes run past region end {end}"
                )
            ipc_buf = _pread(fd, length, pos + header_size)
            out.append((map_id, _read_ipc(ipc_buf, compression)))
            pos = record_end
            continue
        next_pos = _scan_for_header(fd, pos + 1, end)
        if next_pos is None:
            raise RuntimeError(
                f"torn record at {pos}: no record follows it before {end}"
            )
        pos = next_pos
    return out


def _scan_for_header(fd: int, start: int, end: int) -> Optional[int]:
    """Return the offset of the first magic in ``[start, end)`` with room
    for a whole header after it, or None.

    A magic inside a dead record's payload is returned too: the caller
    reads a garbage header there, finds it uncommitted, and scans on.
    """
    magic_len = len(_RECORD_MAGIC)
    header_size = _RECORD_HEADER.size
    pos = start
    while pos + header_size <= end:
        chunk = _pread(fd, min(_SCAN_CHUNK, end - pos), pos)
        hit = chunk.find(_RECORD_MAGIC)
        if hit >= 0:
            candidate = pos + hit
            return candidate if candidate + header_size <= end else None
        if len(chunk) < magic_len:
            break
        # Overlap so a magic straddling two reads is still found.
        pos += len(chunk) - (magic_len - 1)
    return None


class _PartitionWriter:
    """Buffer shards per partition and seal each partition to disk as one
    record, or several when it is too big for one.

    ``add_shard`` buffers; ``flush_all`` concatenates each partition's
    shards, encodes one IPC frame per row slice of at most
    ``max_record_decoded_bytes``, appends each to ``{node_prefix}_p{p}.shf``
    (``_append_record``) and stores the records' ``(offset, length)`` in
    ``index``. Each append is atomic, so other writers may land between
    two slices of one partition; the reducer's stable sort by map id puts
    them back together in write order. Frames are written as soon as
    encoded, so at most one is held in memory.
    """

    __slots__ = (
        "_node_prefix",
        "_map_id",
        "_attempt_token",
        "_compression",
        "_max_record_decoded_bytes",
        "_staging",
        "_index",
        "_rows_per_partition",
        "_decoded_bytes_per_partition",
        "_combine_native_ok",
    )

    def __init__(
        self,
        node_prefix: str,
        map_id: int,
        attempt_token: int,
        compression: Optional[str],
        *,
        max_record_decoded_bytes: int = _MAX_RECORD_DECODED_BYTES,
    ):
        self._node_prefix = node_prefix
        self._map_id = map_id
        self._attempt_token = attempt_token
        # Codec from data_context.shuffle_compression (same field the reduce reads).
        self._compression = compression
        self._max_record_decoded_bytes = max_record_decoded_bytes
        self._staging: Dict[int, List[pa.Table]] = {}
        self._index: Dict[int, List[Tuple[int, int]]] = {}
        self._rows_per_partition: Dict[int, int] = {}
        self._decoded_bytes_per_partition: Dict[int, int] = {}
        # Native combine is safe when there are no extension columns.
        self._combine_native_ok: Optional[bool] = None

    def _flush(self, partition_id: int) -> None:
        shards = self._staging.get(partition_id)
        if not shards:
            return
        # Promote compatible schemas (e.g. null vs int64 column) like the
        # object-store map task; plain ``pa.concat_tables`` would reject them.
        tbl = (
            transform_pyarrow.concat(shards, promote_types=True, preserve_order=True)
            if len(shards) > 1
            else shards[0]
        )
        if self._combine_native_ok is None:
            # Once per map: concat above guarantees a uniform schema, so native
            # combine is safe iff no column is an extension type. Avoids the
            # per-shard extension-safe combine (which re-scans + does per-column
            # dispatch + nbytes on every shard).
            self._combine_native_ok = not any(
                _is_pa_extension_type(f.type) for f in tbl.schema
            )
        self._rows_per_partition[partition_id] = tbl.num_rows
        self._decoded_bytes_per_partition[partition_id] = tbl.nbytes
        path = f"{self._node_prefix}_p{partition_id}.shf"
        self._index[partition_id] = [
            self._append(path, partition_id, piece)
            for piece in _row_slices(tbl, self._max_record_decoded_bytes)
        ]
        self._staging[partition_id] = []

    def _append(self, path: str, partition_id: int, tbl: pa.Table) -> Tuple[int, int]:
        buf = _encode_shard(tbl, self._compression, bool(self._combine_native_ok))
        record_size = _RECORD_HEADER.size + buf.size
        if record_size > _MAX_RECORD_BYTES:
            # Only a row slice of a handful of enormous rows gets here.
            raise RuntimeError(
                f"map task {self._map_id} partition {partition_id}: record is "
                f"{record_size} bytes, over the {_MAX_RECORD_BYTES} bytes one "
                "write or read syscall moves. Increase ``num_partitions`` or "
                "reduce the upstream block size."
            )
        return _append_record(path, self._map_id, self._attempt_token, buf)

    def add_shard(self, partition_id: int, shard: pa.Table) -> None:
        if not shard.num_rows:
            return
        self._staging.setdefault(partition_id, []).append(shard)

    def flush_all(self) -> None:
        for partition_id in list(self._staging.keys()):
            self._flush(partition_id)

    @property
    def index(self) -> Dict[int, List[Tuple[int, int]]]:
        return self._index

    @property
    def rows_per_partition(self) -> Dict[int, int]:
        return self._rows_per_partition

    @property
    def decoded_bytes_per_partition(self) -> Dict[int, int]:
        return self._decoded_bytes_per_partition


def _row_slices(tbl: pa.Table, max_bytes: int) -> Iterator[pa.Table]:
    """Yield ``tbl`` whole when its decoded size fits ``max_bytes``, else in
    equal row slices, as many as needed for each to fit on average."""
    pieces = max(1, -(-tbl.nbytes // max_bytes))
    if pieces == 1:
        yield tbl
        return
    rows = -(-tbl.num_rows // pieces)
    for start in range(0, tbl.num_rows, rows):
        yield tbl.slice(start, rows)


# =============================================================================
# SERVER SIDE (created by map tasks; serves reduce fetches). Arrow Flight over
# gRPC: DoAction streams opaque byte-ranges (the whole-frame shard blob).
# =============================================================================
# Per-Result body size. Each flight.Result buffer is materialized whole in RAM
# when sent, so chunking bounds the ShuffleFileServer actor's memory.
_FLIGHT_CHUNK = MiB


# Flight fetch request (Action body): JSON ``{"s": [[path, [[off, len], ...]], ...]}``.


def _grpc_location(host: str, port) -> str:
    """gRPC URI for host:port. IPv6 literals must be bracketed (grpc://[::1]:0);
    a bare ``:`` in the host is the IPv6 signal."""
    h = f"[{host}]" if ":" in host else host
    return f"grpc://{h}:{port}"


def _iter_range_chunks(path: str, ranges: Iterable[Tuple[int, int]]) -> Iterator[bytes]:
    """Yield the bytes of ``ranges`` of the file at ``path``, in order, in
    pieces of at most ``_FLIGHT_CHUNK``."""
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0))
    try:
        for off, length in ranges:
            pos, end = off, off + length
            while pos < end:
                buf = _pread(fd, min(end - pos, _FLIGHT_CHUNK), pos)
                if not buf:
                    # Never read short: the reader would desync on every
                    # later record.
                    raise ValueError(
                        f"short read: {path} @{off}+{length}, got {pos - off}"
                    )
                pos += len(buf)
                yield buf
    finally:
        os.close(fd)


def _make_flight_server(host: str, base_dir: str):
    """Build the Arrow Flight server that streams byte ranges of this node's
    partition files on ``DoAction("fetch")``.

    Ranges are served verbatim (records are self-framed, ``_RECORD_HEADER``)
    in ``Result``s of about ``_FLIGHT_CHUNK`` bytes: a full chunk goes out
    as read, short tails are coalesced. A range the file cannot fill raises
    instead of sending short: a short body would desync every later record
    at the client.
    """
    import pyarrow.flight as flight

    auth_enabled = is_token_auth_enabled()

    class _TokenAuthMiddlewareFactory(flight.ServerMiddlewareFactory):
        def start_call(self, info, headers):
            # ``headers`` maps each lowercase header name to a list of values.
            auth_values = headers.get(AUTHORIZATION_HEADER_NAME, [])
            if auth_enabled:
                token = auth_values[0] if auth_values else ""
                if not validate_request_token(token):
                    raise flight.FlightUnauthenticatedError(TOKEN_INVALID_ERROR_MESSAGE)
                return

            # Auth off: like Ray's gRPC servers, refuse a call that carries a
            # token so a token-mode client fails instead of fetching unchecked.
            if any(auth_values):
                raise flight.FlightUnauthenticatedError(TOKEN_AUTH_ERROR_MESSAGE)

    class _ShuffleFlightServer(flight.FlightServerBase):
        def do_action(self, context, action):
            req = json.loads(action.body.to_pybytes())
            out = bytearray()
            for path, ranges in req["s"]:
                fpath = os.path.join(base_dir, os.path.basename(path))
                for buf in _iter_range_chunks(fpath, ranges):
                    if not out and len(buf) >= _FLIGHT_CHUNK:
                        # Full chunk with nothing pending: send the
                        # read buffer itself, no copy.
                        yield flight.Result(pa.py_buffer(buf))
                        continue
                    out += buf
                    # Bound the server's per-Result memory.
                    if len(out) >= _FLIGHT_CHUNK:
                        yield flight.Result(pa.py_buffer(bytes(out)))
                        out.clear()
            if out:
                yield flight.Result(pa.py_buffer(bytes(out)))

    return _ShuffleFlightServer(
        _grpc_location(host, 0),
        middleware={"ray_token_auth": _TokenAuthMiddlewareFactory()},
    )


@ray.remote(num_cpus=0, max_restarts=-1, max_task_retries=-1)
class ShuffleFileServer:
    """Per-node file fetch service: owns an Arrow Flight server that serves
    byte-ranges of local shuffle files to remote reducers. For the disk sort
    it also cuts its node's runs to a reducer's key range (``run_ranges``).

    One per (shuffle, node), pinned with NodeAffinity. Created and owned by
    the driver-side ``DiskHashShuffleRegroupOp`` when the first mapper handle
    from that node arrives, and killed in its teardown; survives individual
    map/reduce workers but not the driver."""

    def __init__(
        self,
        base_dir: str,
    ):
        self.base_dir = os.path.realpath(base_dir)
        os.makedirs(self.base_dir, exist_ok=True)
        ip = ray.util.get_node_ip_address()
        self._server = _make_flight_server(ip, self.base_dir)
        self._host, self._port = ip, self._server.port
        # Unique per actor process; Ray re-runs __init__ on every restart, so
        # this changes on restart. Reducers compare it to detect a restart.
        self._incarnation = uuid.uuid4().hex
        # Run file name -> its chunk index, read from disk on first use.
        self._run_indexes: Dict[str, _RunIndex] = {}

    def endpoint(self) -> _Endpoint:
        return _Endpoint(self._host, self._port, self._incarnation)

    def run_ranges(
        self, paths: List[str], key_range: "_KeyRange"
    ) -> List[Tuple[int, int]]:
        """Return, for each sorted run file in ``paths``, the ``(offset,
        length)`` of the chunk records that can hold rows of ``key_range``;
        length 0 when none can."""
        ranges = []
        for path in paths:
            name = os.path.basename(path)
            index = self._run_indexes.get(name)
            if index is None:
                index = _read_run_index(os.path.join(self.base_dir, name))
                self._run_indexes[name] = index
            ranges.append(key_range.chunk_range(index))
        return ranges


_DISK_SHUFFLE_CLEANUP_WAIT_TIMEOUT_S = 60.0


@ray.remote(num_cpus=0)
def _cleanup_shuffle_dir(
    map_dir: str,
    reduce_dir: str,
    completion_refs: Tuple[ray.ObjectRef, ...],
) -> None:
    """Best-effort cleanup after in-flight shuffle tasks terminate.

    Pinned to the node with NodeAffinity(soft=False).
    """
    import shutil

    # Remove existing directories before waiting, since the cleanup task
    # may be terminated if the driver exits while the wait is pending.
    shutil.rmtree(map_dir, ignore_errors=True)
    shutil.rmtree(reduce_dir, ignore_errors=True)

    if completion_refs:
        # Completion refs may contain cancellation errors. Wait for readiness
        # instead of fetching their values. Bound the wait in case a task
        # cannot be cancelled.
        _, pending_refs = ray.wait(
            list(completion_refs),
            num_returns=len(completion_refs),
            timeout=_DISK_SHUFFLE_CLEANUP_WAIT_TIMEOUT_S,
            fetch_local=False,
        )

        if pending_refs:
            logger.warning(
                "Timed out waiting for %d disk shuffle task(s) to finish "
                "before cleanup.",
                len(pending_refs),
            )

        # Remove directories that may have been created after the initial
        # cleanup by tasks still completing cancellation.
        shutil.rmtree(map_dir, ignore_errors=True)
        shutil.rmtree(reduce_dir, ignore_errors=True)


def teardown_disk_shuffle(
    shuffle_nodes: Iterable[Tuple[str, str]],
    completion_refs: Tuple[ray.ObjectRef, ...] = (),
) -> None:
    """Remove the shuffle directories on their respective nodes.

    Cleanup tasks remove existing directories immediately and repeat the
    cleanup after in-flight shuffle tasks terminate. The driver uses a
    bounded ray.wait() so pending cleanup tasks can continue asynchronously
    after teardown returns.
    """
    cleanup_refs = []

    for shuffle_id, node_id in shuffle_nodes:
        try:
            map_dir, reduce_dir = disk_shuffle_dirs(shuffle_id)

            cleanup_refs.append(
                _cleanup_shuffle_dir.options(
                    scheduling_strategy=NodeAffinitySchedulingStrategy(
                        node_id, soft=False
                    ),
                ).remote(
                    map_dir,
                    reduce_dir,
                    completion_refs,
                )
            )
        except Exception:
            pass

    if cleanup_refs:
        ray.wait(
            cleanup_refs,
            num_returns=len(cleanup_refs),
            timeout=5.0,
        )


# =============================================================================
# FETCH SIDE (reduce tasks): resolve file-server endpoints, stream shards from each
# over a Flight client into the prefetch sink at disjoint offsets, then decode.
# =============================================================================
# Process-global endpoint cache, reused across reducers running on the same
# worker. Popped on fetch failure (re-resolved next call); the lock guards the
# concurrent fetch threads.
_ENDPOINT_CACHE: Dict[str, _Endpoint] = {}
_ENDPOINT_CACHE_LOCK = threading.Lock()


def _get_file_server(shuffle_id: str, node_id: str):
    """Look up a node's ``ShuffleFileServer`` by its actor name."""
    try:
        return ray.get_actor(
            _file_server_name(shuffle_id, node_id),
            namespace=_SHUFFLE_FILE_SERVER_NAMESPACE,
        )
    except ValueError as e:
        # Actor name isn't registered (never created or cleaned up)
        raise ShuffleFileServerAnomalyError(
            f"ShuffleFileServer on node {node_id} not found in namespace: {e}"
        ) from e


def _get_file_server_reply(ref: "ray.ObjectRef", node_id: str) -> Any:
    """``ray.get`` a ``ShuffleFileServer`` call's result."""
    try:
        return ray.get(ref)
    except ActorDiedError as e:
        # Ray restarts the actor on mid-life death, so an ActorDiedError
        # reaching us means init failure or external ray.kill.
        raise ShuffleFileServerAnomalyError(
            f"ShuffleFileServer on node {node_id} is dead: {e}"
        ) from e
    except ActorUnschedulableError as e:
        # Pinned node is gone; soft=False can't relocate the actor.
        raise ShuffleFileServerAnomalyError(
            f"ShuffleFileServer on node {node_id} is unschedulable "
            f"(node likely dead): {e}"
        ) from e


# --------------------------------------------------------- fetch routing types
# Named containers for reducer fetch orchestration. ``slots=True`` keeps
# per-instance memory small since we allocate one per source/group/member.


@dataclass(slots=True, frozen=True)
class _FileRanges:
    """A shuffle file and the byte ranges to read from it."""

    path: str
    ranges: List[Tuple[int, int]]


@dataclass(slots=True, frozen=True)
class _SourceRef:
    """A ``_FileRanges`` tagged with its ShuffleFileServer identity.

    Built once per input handle for a given partition_id at reducer start.
    The (shuffle_id, node_id) pair is the file server's named-actor identity.
    """

    shuffle_id: str
    node_id: str
    file: _FileRanges


@dataclass(slots=True)
class _NodeGroup:
    """All sources on one ShuffleFileServer, grouped so we open ONE Flight
    connection per file server. Sources collapse to the same group when their
    ``(shuffle_id, node_id)`` (i.e., the file server's named-actor identity) matches.
    """

    shuffle_id: str
    node_id: str
    members: List[_FileRanges] = field(default_factory=list)


class _PwriteSink:
    """Write sequentially from a fixed base offset on a shared fd.
    Each fetch thread owns a disjoint region. Writes are lock-free on POSIX.

    ``reset()`` rewinds ``_pos`` to the base offset so a fetch attempt that
    partially wrote can be retried in-place and subsequent writes
    overwrite the partial data (same offsets, idempotent write)."""

    __slots__ = ("_fd", "_base_offset", "_pos")

    def __init__(self, fd: int, base_offset: int):
        self._fd = fd
        self._base_offset = base_offset
        self._pos = base_offset

    def reset(self) -> None:
        self._pos = self._base_offset

    def write(self, data: Union[bytes, bytearray, memoryview, "pa.Buffer"]) -> int:
        mv = memoryview(data)
        bytes_written = 0
        nbytes = len(mv)
        while bytes_written < nbytes:
            n = _pwrite(self._fd, mv[bytes_written:], self._pos + bytes_written)
            if n <= 0:
                # POSIX pwrite of a nonzero buffer should return >0 or raise;
                # 0 can happen on some FUSE / network filesystems and would
                # spin this loop forever.
                raise OSError(
                    f"pwrite returned {n} on fd {self._fd} "
                    f"(offset={self._pos + bytes_written}, "
                    f"remaining={nbytes - bytes_written})"
                )
            bytes_written += n
        self._pos += bytes_written
        return bytes_written


def _stream_members_flight(
    endpoint: _Endpoint,
    members: List[_FileRanges],
    sink: _PwriteSink,
) -> None:
    """Fetch ``members`` from ``endpoint`` in one Flight ``DoAction``,
    writing the result bodies straight into ``sink``.

    Bodies are the files' self-framed records, so nothing is re-framed. The
    server streams them in ``_FLIGHT_CHUNK`` pieces, so request size does
    not bound memory on either side.
    """
    import pyarrow.flight as flight

    host, port, _incarnation = endpoint
    sources = [(m.path, m.ranges) for m in members]
    body = json.dumps({"s": sources}).encode("utf-8")
    headers = get_auth_headers_if_auth_enabled({})
    options = flight.FlightCallOptions(
        headers=[(k.encode(), v.encode()) for k, v in headers.items()]
    )
    with flight.connect(_grpc_location(host, port)) as client:
        for result in client.do_action(flight.Action("fetch", body), options):
            sink.write(result.body)


def _fetch_from_file_server(
    out_file_obj: "_PwriteSink",
    shuffle_id: str,
    node_id: str,
    members: List[_FileRanges],
) -> None:
    """Stream every member's records into ``out_file_obj`` over ONE Flight
    client in one DoAction request.

    Retry only transport faults; propagate everything else. The retriable errors
    are all FlightError and share the single ``except flight.FlightError`` (so
    ``FlightTimedOutError`` and friends need no clause of their own); the terminal
    ones are either split out ahead of it or are not a FlightError at all.

    Retried (transport faults, caught by ``except flight.FlightError``):
      * ``FlightUnavailableError`` -- server down / restarting.
      * ``FlightTimedOutError`` -- hung.
      * ``FlightCancelledError`` -- dropped mid-call.
      * ``FlightInternalError`` and any other transport ``FlightError``.

    Terminal (propagate without retry):
      * ``flight.FlightUnauthenticatedError`` -- the server rejected the token,
        or has token auth off and refused a call that carried one.
        Raised as ``AuthenticationError``; an auth rejection is final.
      * ``flight.FlightServerError`` -- server alive but refused the request
        (missing/unreadable file, server-side OSError, or bug). It IS a
        FlightError, so it is re-raised ahead of the broad catch.
      * ``pa.lib.ArrowInvalid`` / ``ArrowKeyError`` -- corrupt / short frame, or a
        server-side ValueError / KeyError. Not a FlightError; propagates as-is.
      * sink ``OSError`` (local write failed, e.g. disk full or I/O error) and
        ``_resolve``'s ``ShuffleFileServerAnomalyError`` (dead / unschedulable /
        unregistered actor). Propagate as-is.

    On a transport fault, re-resolve and compare incarnations (not host:port -- a
    restart can rebind the port). A changed incarnation means the server restarted:
    reset the sink and retry in place. An unchanged incarnation means the process
    stayed up but the fetch still failed: retry once (a blip ``_resolve`` may have
    waited through), then escalate to a terminal ``ShuffleFileServerAnomalyError``
    (likely a network block on the Flight port). Flight error classes / gRPC codes:
    https://arrow.apache.org/docs/python/api/flight.html
    https://grpc.io/docs/guides/status-codes/
    """
    import pyarrow.flight as flight

    key = _file_server_name(shuffle_id, node_id)

    def _resolve() -> _Endpoint:
        # Endpoint cache avoids a blocking Ray RPC per fetch. On miss, ask
        # Ray for actor state and route by outcome (see docstring above).
        with _ENDPOINT_CACHE_LOCK:
            ep = _ENDPOINT_CACHE.get(key)
        if ep is not None:
            return ep
        server = _get_file_server(shuffle_id, node_id)
        ep = cast(_Endpoint, _get_file_server_reply(server.endpoint.remote(), node_id))
        with _ENDPOINT_CACHE_LOCK:
            _ENDPOINT_CACHE[key] = ep
        return ep

    same_incarnation_retried = False
    while True:
        endpoint = _resolve()
        try:
            _stream_members_flight(endpoint, members, out_file_obj)
            return
        except flight.FlightUnauthenticatedError as e:
            raise AuthenticationError(
                f"The shuffle file server on node {node_id} rejected this "
                f"worker's auth token. {TOKEN_AUTH_FIX_MESSAGE}"
            ) from e
        except flight.FlightServerError:
            raise  # terminal: server alive, refused the request (see docstring)
        except flight.FlightError as e:
            # any other FlightError is a transport fault (see docstring)
            out_file_obj.reset()
            with _ENDPOINT_CACHE_LOCK:
                _ENDPOINT_CACHE.pop(key, None)
            fresh = _resolve()

            if fresh.incarnation != endpoint.incarnation:
                same_incarnation_retried = False
                logger.warning(f"node {node_id}: file server restarted, retrying")
                continue

            if not same_incarnation_retried:
                same_incarnation_retried = True
                logger.warning(
                    f"node {node_id}: Flight fetch failed, retrying once ({e})"
                )
                time.sleep(0.5)
                continue

            raise ShuffleFileServerAnomalyError(
                f"node {node_id}: Flight fetch still failing but file server "
                f"reachable via Ray; likely a network block on the Flight port "
                f"(NetworkPolicy/firewall/routing)."
            ) from e


def _copy_local_members(sink: "_PwriteSink", members: List[_FileRanges]) -> None:
    """Copy every member's byte ranges from this node's shuffle files into
    ``sink``, in the order a file server streams them."""
    for member in members:
        for buf in _iter_range_chunks(member.path, member.ranges):
            sink.write(buf)


def _fetch_members(
    sink: "_PwriteSink",
    shuffle_id: str,
    node_id: str,
    members: List[_FileRanges],
    local_node_id: str,
) -> None:
    """Fill ``sink`` with ``members`` of the mapper node ``node_id``: straight
    from disk when that is this reducer's node, else from the node's file
    server.

    A local read does not wait for the ``ShuffleFileServer`` actor, whose
    startup dominates a small shuffle.
    """
    if node_id == local_node_id:
        try:
            _copy_local_members(sink, members)
            return
        except FileNotFoundError:
            # Same node, but this worker does not see the mappers' files
            # (e.g. another filesystem view). The file server does.
            sink.reset()
    _fetch_from_file_server(sink, shuffle_id, node_id, members)


def disk_shuffle_dirs(shuffle_id: str) -> Tuple[str, str]:
    prefix = os.path.join(tempfile.gettempdir(), f"ray_shuffle_disk_{shuffle_id}")
    return f"{prefix}_map", f"{prefix}_reduce"


_HANDLE_COLUMN = "__disk_shuffle_handle__"


def handle_to_block(handle: "ShuffleHandle") -> pa.Table:
    """Wrap a ``ShuffleHandle`` in a one-row Arrow block."""
    return pa.table({_HANDLE_COLUMN: pa.array([pickle.dumps(handle)], pa.binary())})


def handle_from_block(block: pa.Table) -> "ShuffleHandle":
    """Inverse of ``handle_to_block``; raises if ``block`` isn't a handle block."""
    if not (
        isinstance(block, pa.Table)
        and block.column_names == [_HANDLE_COLUMN]
        and block.num_rows == 1
    ):
        raise ValueError(
            "Expected a one-row disk-shuffle handle block, got "
            f"{type(block).__name__} with columns "
            f"{getattr(block, 'column_names', None)}"
        )
    return pickle.loads(block.column(0)[0].as_py())


class _PartitionInput(NamedTuple):
    """One upstream input's share of a partition, from its node or run table."""

    # One source per node (its whole partition file) or, for a run table, per
    # sorted run (the chunks that can hold the partition's key range).
    sources: List[_SourceRef]
    # map_id -> attempt token the regroup committed; ``_decode_records``
    # keeps only records carrying it.
    committed_token_by_map_id: Mapping[int, int]
    schema: Optional[pa.Schema]
    # Run table only: trims the decoded chunks to the partition's key range.
    key_range: Optional["_KeyRange"] = None


def _partition_input(
    table: Union[_NodeTable, "_RunTable"], partition_id: int
) -> _PartitionInput:
    """Pick ``partition_id`` out of an input's node table: one source per
    node whose file for the partition is non-empty (read whole, up to the
    committed size), the committed attempt tokens and the schema. A run
    table (disk sort) gives one source per run instead, see
    ``_run_partition_input``."""
    if "runs" in table:
        return _run_partition_input(cast(_RunTable, table), partition_id)
    table = cast(_NodeTable, table)
    sources: List[_SourceRef] = []
    for node, sizes in table["sizes_by_node"].items():
        size = int(sizes[partition_id])
        if size == 0:
            continue
        sources.append(
            _SourceRef(
                shuffle_id=node.shuffle_id,
                node_id=node.node_id,
                file=_FileRanges(
                    path=f"{node.prefix}_p{partition_id}.shf", ranges=[(0, size)]
                ),
            )
        )
    return _PartitionInput(sources, table["committed_token_by_map_id"], table["schema"])


# ------------------------------------------------------------- disk sort runs
# A sort map task writes its sorted input whole, as chunk records, since the
# boundaries come later. The chunk index stays next to the run, and each
# reducer has the run's file server cut it to the reducer's key range.

_RUN_INDEX_SUFFIX = ".idx"


def _write_run_index(
    run_path: str, chunk_index: "np.ndarray", chunk_first_keys: pa.Table
) -> None:
    """Write a run's chunk index next to the run file: one row per chunk
    record with its first key and, as the last two columns, its ``(offset,
    length)`` in the file."""
    index = chunk_first_keys.append_column(
        "__chunk_offset__", pa.array(chunk_index[:, 0])
    ).append_column("__chunk_length__", pa.array(chunk_index[:, 1]))
    with open(run_path + _RUN_INDEX_SUFFIX, "wb") as f:
        f.write(_encode_shard(index, None))


class _RunIndex(NamedTuple):
    """A sorted run's chunk index, in the form ``_KeyRange.chunk_range``
    searches: the ``(offset, length)`` of each chunk record in file order,
    and each chunk's first key, one array per key column.

    A key column is a NumPy array when Arrow converts it to a native dtype,
    else (strings, for one) the Arrow array itself, since a NumPy array of
    Python objects takes several times the memory.
    """

    offsets: "np.ndarray"
    lengths: "np.ndarray"
    key_columns: Dict[str, Union["np.ndarray", pa.Array]]
    has_nulls: Dict[str, bool]


def _read_run_index(run_path: str) -> _RunIndex:
    """Read back ``_write_run_index``."""
    from ray.data.block import BlockColumnAccessor

    with open(run_path + _RUN_INDEX_SUFFIX, "rb") as f:
        index = _read_ipc(f.read(), None)
    num_key_columns = index.num_columns - 2
    key_columns, has_nulls = {}, {}
    for name in index.column_names[:num_key_columns]:
        column = index.column(name)
        column = column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
        values = BlockColumnAccessor.for_column(column).to_numpy()
        key_columns[name] = column if values.dtype == object else values
        has_nulls[name] = column.null_count > 0 or (
            values.dtype.kind == "f" and bool(np.isnan(values).any())
        )
    return _RunIndex(
        offsets=index.column(num_key_columns).to_numpy(),
        lengths=index.column(num_key_columns + 1).to_numpy(),
        key_columns=key_columns,
        has_nulls=has_nulls,
    )


def _first_index(start: int, end: int, predicate: Callable[[int], bool]) -> int:
    """The first index in ``[start, end)`` where ``predicate`` holds, or
    ``end``; ``predicate`` must hold from that index on."""
    while start < end:
        mid = (start + end) // 2
        if predicate(mid):
            end = mid
        else:
            start = mid + 1
    return start


def _first_keys_before(
    key_columns: List[Union["np.ndarray", pa.Array]],
    has_nulls: List[bool],
    bound: Tuple,
    descending: List[bool],
) -> int:
    """How many of a run's chunk first keys sort before ``bound``.

    The same answer as ``find_insertion_index``, which ``_KeyRange.trim``
    splits by, but an Arrow key column is read one value per binary search
    step instead of being converted whole on every call.
    """
    import pandas as pd

    from ray.data._internal.util import find_insertion_index

    if all(isinstance(column, np.ndarray) for column in key_columns):
        return find_insertion_index(key_columns, bound, descending, has_nulls=has_nulls)
    left, right = 0, len(key_columns[0])
    for column, has_null, value, desc in zip(key_columns, has_nulls, bound, descending):
        if left == right:
            return right
        if isinstance(column, np.ndarray):
            # The steps of ``find_insertion_index`` for one column.
            view = column[left:right]
            if has_null:
                view = view[~pd.isna(view)]
            if value is None:
                return left + len(view)
            if desc:
                first = len(view) - np.searchsorted(view[::-1], value, side="right")
                last = len(view) - np.searchsorted(view[::-1], value, side="left")
            else:
                first = np.searchsorted(view, value, side="left")
                last = np.searchsorted(view, value, side="right")
            left, right = left + int(first), left + int(last)
            continue
        # Nulls sort last within the keys that tie on the columns before.
        end = right
        if has_null:
            end = _first_index(left, right, lambda i: not column[i].is_valid)
        if value is None:
            return end
        if desc:
            left = _first_index(left, end, lambda i: column[i].as_py() <= value)
            right = _first_index(left, end, lambda i: column[i].as_py() < value)
        else:
            left = _first_index(left, end, lambda i: column[i].as_py() >= value)
            right = _first_index(left, end, lambda i: column[i].as_py() > value)
    return right if descending[0] else left


class _RunFile(NamedTuple):
    """One sorted run file, written whole by one disk sort map task and served
    by the ``ShuffleFileServer`` named by ``(shuffle_id, node_id)``."""

    shuffle_id: str
    node_id: str
    path: str
    map_id: int


class _RunTable(TypedDict):
    """The disk sort's counterpart of ``_NodeTable``: one object per sort,
    shared by every reducer; ``_run_partition_input`` picks one partition
    out of it."""

    # The runs holding rows. A reducer asks each run's file server for the
    # chunk records of its key range (``ShuffleFileServer.run_ranges``).
    runs: List[_RunFile]
    committed_token_by_map_id: Dict[int, int]
    schema: Optional["pa.Schema"]
    sort_key: "SortKey"
    # The P - 1 range boundaries; partition ``p`` holds the keys in
    # ``[boundaries[p - 1], boundaries[p])``.
    boundaries: List[Tuple]


def _run_partition_input(table: _RunTable, partition_id: int) -> _PartitionInput:
    boundaries = table["boundaries"]
    lower = boundaries[partition_id - 1] if partition_id > 0 else None
    upper = boundaries[partition_id] if partition_id < len(boundaries) else None
    key_range = _KeyRange(table["sort_key"], lower, upper)
    sources: List[_SourceRef] = []
    # A repeated boundary makes an empty partition, which reads nothing.
    if lower is None or lower != upper:
        runs_by_node: Dict[Tuple[str, str], List[_RunFile]] = {}
        for run in table["runs"]:
            runs_by_node.setdefault((run.shuffle_id, run.node_id), []).append(run)
        # Ask every node at once; each cuts its own runs' chunk indexes.
        replies = [
            (
                runs,
                _get_file_server(shuffle_id, node_id).run_ranges.remote(
                    [run.path for run in runs], key_range
                ),
            )
            for (shuffle_id, node_id), runs in runs_by_node.items()
        ]
        for runs, ref in replies:
            ranges = _get_file_server_reply(ref, runs[0].node_id)
            for run, (offset, length) in zip(runs, ranges):
                if length == 0:
                    continue
                sources.append(
                    _SourceRef(
                        shuffle_id=run.shuffle_id,
                        node_id=run.node_id,
                        file=_FileRanges(path=run.path, ranges=[(offset, length)]),
                    )
                )
    return _PartitionInput(
        sources, table["committed_token_by_map_id"], table["schema"], key_range
    )


class _KeyRange:
    """Trims decoded chunks of sorted runs to ``[lower, upper)`` (either end
    ``None`` for an open range) with the same key comparison the mapper
    sorted by. Of the chunks a reducer fetches from one run only the first
    can hold rows below ``lower`` and only the last rows at or above
    ``upper``."""

    __slots__ = ("_sort_key", "_lower", "_upper")

    def __init__(
        self, sort_key: "SortKey", lower: Optional[Tuple], upper: Optional[Tuple]
    ):
        self._sort_key = sort_key
        self._lower = lower
        self._upper = upper

    def chunk_range(self, index: _RunIndex) -> Tuple[int, int]:
        """The ``(offset, length)`` of the chunk records of one run that can
        hold rows of the range; length 0 when none can.

        Those are the chunks whose first key is below ``upper``, from the last
        chunk whose first key is below ``lower`` on (``lower`` falls inside
        it). The first and last of them straddle a bound and are trimmed by
        the reducer (``trim``). ``lower == upper`` is an empty range.
        """
        num_chunks = len(index.offsets)
        if num_chunks == 0 or (self._lower is not None and self._lower == self._upper):
            return 0, 0
        columns = self._sort_key.get_columns()
        key_columns = [index.key_columns[column] for column in columns]
        has_nulls = [index.has_nulls[column] for column in columns]

        def chunks_before(bound: Tuple) -> int:
            return _first_keys_before(
                key_columns, has_nulls, bound, self._sort_key.get_descending()
            )

        start = 0 if self._lower is None else max(0, chunks_before(self._lower) - 1)
        end = num_chunks if self._upper is None else chunks_before(self._upper)
        if start >= end:
            return 0, 0
        offset = int(index.offsets[start])
        return offset, int(index.offsets[end - 1] + index.lengths[end - 1]) - offset

    def trim(self, tables: List[pa.Table]) -> List[pa.Table]:
        """Drop the rows outside the range from one run's consecutive chunks."""
        if not tables:
            return tables
        tables = list(tables)
        if self._lower is not None:
            tables[0] = _split_sorted(tables[0], self._lower, self._sort_key)[1]
        if self._upper is not None:
            tables[-1] = _split_sorted(tables[-1], self._upper, self._sort_key)[0]
        return [t for t in tables if t.num_rows > 0]

    def trim_records(self, records: List[Tuple[int, pa.Table]]) -> List[pa.Table]:
        """Trim decoded ``(map_id, chunk)`` records sorted by map id, run by
        run, into one sorted table per run (a zero-copy concatenation)."""
        out: List[pa.Table] = []
        run: List[pa.Table] = []
        run_id: Optional[int] = None

        def flush() -> None:
            trimmed = self.trim(run)
            if trimmed:
                out.append(pa.concat_tables(trimmed))

        for map_id, table in records:
            if map_id != run_id and run:
                flush()
                run = []
            run_id = map_id
            run.append(table)
        flush()
        return out


def _split_sorted(
    table: pa.Table, boundary: Tuple, sort_key: "SortKey"
) -> Tuple[pa.Table, pa.Table]:
    """Split a table sorted by ``sort_key`` into the rows before ``boundary``
    and the rows from it, with the range partitioner's own key comparison."""
    from ray.data.block import BlockAccessor

    if table.num_rows == 0:
        return table, table
    before, after = BlockAccessor.for_block(table)._find_partitions_sorted(
        [boundary], sort_key
    )
    return before, after


def _group_by_server(sources: List[_SourceRef]) -> List[_NodeGroup]:
    """Collapse sources by file server so each file server gets ONE Flight connection."""
    by_key: Dict[Tuple[str, str], _NodeGroup] = {}
    for source in sources:
        key = (source.shuffle_id, source.node_id)
        group = by_key.get(key)
        if group is None:
            group = _NodeGroup(
                shuffle_id=source.shuffle_id,
                node_id=source.node_id,
                members=[],
            )
            by_key[key] = group
        group.members.append(source.file)
    return list(by_key.values())


def _order_by_map_id(
    records_by_group: Iterable[List[Tuple[int, pa.Table]]],
) -> List[pa.Table]:
    """Return every group's decoded tables sorted by map id.

    Fetch groups follow scheduler placement and records within a file follow
    append order, so without this sort the reduce input would differ run to
    run. The sort is stable, so the several records of one map task (a
    partition split by ``_PartitionWriter``) keep their write order.
    """
    records = [rec for group in records_by_group for rec in group]
    records.sort(key=lambda rec: rec[0])
    return [table for _, table in records]


def _compute_prefetch_layout(
    groups: List[_NodeGroup],
) -> Tuple[int, List[int], List[int]]:
    """Assign each group a contiguous byte region in the reducer's prefetch file.

    Returns ``(total_size, base_offsets, per_group_sizes)``: a group's size
    is the byte total of its ranges, and base offsets are the running sum,
    so fetch threads write at disjoint offsets.
    """
    sizes = [
        sum(length for m in g.members for (_off, length) in m.ranges) for g in groups
    ]
    base_offsets: List[int] = []
    acc = 0
    for sz in sizes:
        base_offsets.append(acc)
        acc += sz
    return acc, base_offsets, sizes
