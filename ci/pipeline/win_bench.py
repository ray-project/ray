"""TEMPORARY (experimental-queue test): host micro-benchmarks, Server 2019 vs 2022."""
import os
import platform
import socket
import subprocess
import sys
import tempfile
import threading
import time


def timed(name, fn, repeat=3):
    best = None
    for _ in range(repeat):
        t = time.perf_counter()
        fn()
        d = time.perf_counter() - t
        best = d if best is None else min(best, d)
    print("BENCH %-28s %8.3f s" % (name, best), flush=True)


def spawn_python():
    for _ in range(20):
        subprocess.run([sys.executable, "-c", "pass"], check=True)


def spawn_python_imports():
    for _ in range(10):
        subprocess.run(
            [sys.executable, "-c", "import asyncio, ssl, json, sqlite3, ctypes"],
            check=True,
        )


def spawn_cmd():
    for _ in range(100):
        subprocess.run(["cmd", "/c", "exit"], check=True)


def small_files():
    with tempfile.TemporaryDirectory() as d:
        for i in range(2000):
            with open(os.path.join(d, "f%d" % i), "wb") as f:
                f.write(b"x" * 4096)
        for i in range(2000):
            with open(os.path.join(d, "f%d" % i), "rb") as f:
                f.read()


def big_file():
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "big")
        with open(p, "wb") as f:
            for _ in range(256):
                f.write(os.urandom(1 << 20))
            f.flush()
            os.fsync(f.fileno())


def cpu_loop():
    x = 0
    for i in range(20_000_000):
        x += i * i
    return x


def loopback(host):
    def run():
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen()
        port = srv.getsockname()[1]

        def serve():
            for _ in range(300):
                c, _a = srv.accept()
                c.sendall(c.recv(16))
                c.close()

        th = threading.Thread(target=serve)
        th.start()
        for _ in range(300):
            c = socket.create_connection((host, port))
            c.sendall(b"ping")
            c.recv(16)
            c.close()
        th.join()
        srv.close()

    return run


def resolve():
    for _ in range(20):
        socket.getaddrinfo(socket.gethostname(), None)
        socket.getfqdn()
        socket.gethostbyname(socket.gethostname())


def open_stdlib_files():
    # Read-only opens of files that already exist, as a Python start does.
    root = os.path.dirname(os.__file__)
    n = 0
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            if name.endswith((".py", ".pyc", ".pyd", ".dll")):
                with open(os.path.join(dirpath, name), "rb") as f:
                    f.read(4096)
                n += 1
                if n >= 3000:
                    return


def spawn_python_site():
    for _ in range(10):
        subprocess.run(
            [sys.executable, "-c", "import numpy, grpc, yaml, aiohttp"], check=False
        )


print("BENCH host", platform.platform(), platform.python_version(), flush=True)
timed("cpu_loop", cpu_loop)
timed("spawn_python_x20", spawn_python)
timed("spawn_python_imports_x10", spawn_python_imports)
timed("spawn_cmd_x100", spawn_cmd)
timed("small_files_2000", small_files)
timed("big_file_256MB_fsync", big_file)
timed("loopback_127.0.0.1_x300", loopback("127.0.0.1"))
if os.environ.get("WIN_BENCH_SKIP_LOCALHOST") != "1":
    timed("loopback_localhost_x300", loopback("localhost"), repeat=1)
timed("resolve_hostname_x20", resolve)
timed("open_stdlib_files_3000", open_stdlib_files)
timed("spawn_python_site_x10", spawn_python_site)
