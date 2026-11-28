"""Connections to a guest's vsock ports through Cloud Hypervisor's Unix socket.

Cloud Hypervisor's ``--vsock cid=..,socket=PATH`` exposes the guest's vsock to
the host as the Unix socket PATH, with the "hybrid vsock" handshake that
Firecracker introduced: the host connects, writes ``CONNECT <port>\\n``, and
gets ``OK <host port>\\n`` once the guest accepted on ``<port>``. From then on
the socket is a byte stream to that guest connection.
"""

import socket
import time
from typing import Callable, Optional

# The handshake reply is "OK <u32>\n"; anything longer isn't one.
_MAX_REPLY = 64


def connect(socket_path: str, port: int, timeout: float = 5.0) -> socket.socket:
    """Connect to ``port`` in the guest.

    Args:
        socket_path: Cloud Hypervisor's vsock Unix socket.
        port: The guest's vsock port.
        timeout: Seconds for the connect and the handshake.

    Returns:
        A connected, blocking socket.

    Raises:
        ConnectionRefusedError: Nothing in the guest accepted on ``port``
            (yet), so Cloud Hypervisor closed the connection.
        OSError: The Unix socket can't be reached.
    """
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(timeout)
        sock.connect(socket_path)
        sock.sendall(f"CONNECT {port}\n".encode())
        reply = bytearray()
        # Byte by byte, so no data after the reply is read here.
        while not reply.endswith(b"\n"):
            byte = sock.recv(1)
            if not byte:
                raise ConnectionRefusedError(
                    f"Nothing accepted on guest vsock port {port}"
                )
            reply += byte
            if len(reply) > _MAX_REPLY:
                raise ConnectionError(f"Bad hybrid vsock reply: {bytes(reply)!r}")
        if not reply.startswith(b"OK "):
            raise ConnectionError(f"Bad hybrid vsock reply: {bytes(reply)!r}")
        sock.settimeout(None)
        return sock
    except BaseException:
        sock.close()
        raise


def connect_retrying(
    socket_path: str,
    port: int,
    deadline: float,
    alive: Optional[Callable[[], bool]] = None,
    poll_seconds: float = 0.01,
) -> socket.socket:
    """Connect to ``port`` in the guest, retrying until something accepts.

    Args:
        socket_path: Cloud Hypervisor's vsock Unix socket.
        port: The guest's vsock port.
        deadline: ``time.monotonic()`` value to give up at.
        alive: Optional callable; retrying stops once it returns False, such
            as when the VM's process has exited.
        poll_seconds: Seconds between attempts.

    Returns:
        A connected, blocking socket.

    Raises:
        TimeoutError: Nothing accepted before ``deadline``.
        ConnectionError: ``alive`` returned False.
    """
    last: Optional[BaseException] = None
    while True:
        if alive is not None and not alive():
            raise ConnectionError(f"The VM stopped before vsock port {port} opened")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Guest vsock port {port} didn't open in time: {last}")
        try:
            # Short: before the guest listens, Cloud Hypervisor may hold a
            # CONNECT open instead of refusing it.
            return connect(socket_path, port, timeout=min(remaining, 0.25))
        except (OSError, ConnectionError) as err:
            last = err
        time.sleep(poll_seconds)
