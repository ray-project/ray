"""A fake ate-env-api client for test_substrate_backend.py.

Not a test module. The tests and the processes they start load it by path,
through ``_RAY_SUBSTRATE_CLIENT_FACTORY=<this file>:fake_client_factory``.

``FakeClient`` keeps each environment as a directory under
``SUBSTRATE_FAKE_ROOT``, so threads and processes share one view the way they
share one ate-env-api, and logs every call to ``ops.log`` there. Commands run
with the host's /bin/sh, with ``/tmp/`` rewritten to the environment's own
directory, so copies don't see each other's writes. A fork holds an operation
lock on its source, so a concurrent fork of it fails with ABORTED, as on
Substrate (the backend retries). ``SUBSTRATE_FAKE_LATENCY_S`` adds a sleep to every fork, and
``SUBSTRATE_FAKE_CREATE_LATENCY_S`` one to every create (which, as on Substrate,
still finishes when the client gives up).

As on Substrate, an environment starts SUSPENDED and any guest call wakes it;
a guest call on a deleted one fails with UNIMPLEMENTED ("actor ... not
found", what the router answers), and a missing file with NotFound. With
``SUBSTRATE_FAKE_NO_GOLDEN`` set, a fork of an environment that never woke
fails with FailedPrecondition ("holds no external snapshot"), as on a
template without a ready golden snapshot.

The server lists ``fork_environment`` and ``egress_policy`` in its features
(``SUBSTRATE_FAKE_FEATURES``, comma-separated, replaces them), and
``create`` records the egress policy it gets. ``SUBSTRATE_FAKE_IMAGE_WORKDIR``
is the image's WORKDIR: the guest's working directory, against which it
resolves relative file paths and runs a command without ``cwd``.
``SUBSTRATE_FAKE_STUCK_STREAM`` keeps a command's output stream open past its
timeout, and ``kill`` is logged.
"""

import asyncio
import json
import os
import shutil
import threading
import time
from types import SimpleNamespace

RUNNING, SUSPENDED = 2, 4


class NotFoundError(Exception):
    """Named like ate_env_rl.NotFoundError, which the backend matches by name."""


class FailedPreconditionError(Exception):
    """Named like ate_env_rl.FailedPreconditionError."""


class EgressPolicy:
    """Like ate_env_rl.EgressPolicy; no rules denies all egress."""

    def __init__(self, rules=()):
        self.rules = tuple(rules)


class RpcError(Exception):
    def __init__(self, message, code):
        super().__init__(message)
        self.code = SimpleNamespace(name=code)


def _write_json(path, data):
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


class FakeProcess:
    """A process started by FakeEnv.start_process, like ate_env_rl.Process."""

    def __init__(self, proc, timeout, client=None, env_id=None):
        self._proc = proc
        self._timeout = timeout
        self._client = client
        self._env_id = env_id

    async def kill(self):
        if self._client is not None:
            self._client._log("kill", id=self._env_id, pid=self._proc.pid)
        try:
            self._proc.kill()
        except ProcessLookupError:
            pass

    async def output(self, *, follow=False):
        assert follow, "the backend follows the output to the end"
        queue = asyncio.Queue()

        async def pump(name, stream):
            while True:
                data = await stream.read(65536)
                if not data:
                    break
                await queue.put(SimpleNamespace(**{name: data}))
            await queue.put(None)

        pumps = [
            asyncio.ensure_future(pump("stdout", self._proc.stdout)),
            asyncio.ensure_future(pump("stderr", self._proc.stderr)),
        ]
        loop = asyncio.get_running_loop()
        # SUBSTRATE_FAKE_STUCK_STREAM: the stream outlives the timeout, as
        # when a descendant that left the session holds it open.
        stuck = os.environ.get("SUBSTRATE_FAKE_STUCK_STREAM")
        deadline = loop.time() + self._timeout if self._timeout and not stuck else None
        timed_out, open_streams = False, 2
        try:
            while open_streams:
                left = None if deadline is None else max(deadline - loop.time(), 0)
                try:
                    item = await asyncio.wait_for(queue.get(), left)
                except asyncio.TimeoutError:
                    timed_out = True
                    self._proc.kill()
                    break
                if item is None:
                    open_streams -= 1
                    continue
                yield SimpleNamespace(
                    stdout=getattr(item, "stdout", None),
                    stderr=getattr(item, "stderr", None),
                    exit=None,
                )
            await self._proc.wait()
        finally:
            for p in pumps:
                p.cancel()
        code = 137 if timed_out else self._proc.returncode
        yield SimpleNamespace(
            stdout=None,
            stderr=None,
            exit=SimpleNamespace(exit_code=code, timed_out=timed_out),
        )


class FakeEnv:
    def __init__(self, client, env_id, atespace):
        self._client = client
        self.id = env_id
        self.atespace = atespace

    def _fs(self):
        try:
            meta = self._client._meta(self.atespace, self.id)
        except NotFoundError:
            # What the router answers for a deleted environment.
            raise RpcError(
                f"actor {self.atespace}/{self.id} not found", "UNIMPLEMENTED"
            ) from None
        if meta["status"] != RUNNING:  # any guest call wakes it, as on Substrate
            meta.update(status=RUNNING, snapshot=True)
            _write_json(
                os.path.join(self._client._dir(self.atespace, self.id), "meta.json"),
                meta,
            )
        return os.path.join(self._client._dir(self.atespace, self.id), "fs")

    def _host(self, fs, path):
        """The host path of a guest path; relative ones are the guest's."""
        workdir = os.environ.get("SUBSTRATE_FAKE_IMAGE_WORKDIR", "/")
        return os.path.join(fs, os.path.join(workdir, path).lstrip("/"))

    async def start_process(self, command, *, cwd="", env=None, timeout=None):
        self._client._log("start_process", id=self.id, argv=list(command))
        fs = self._fs()
        argv = [str(a).replace("/tmp/", f"{fs}/tmp/") for a in command]
        host_cwd = self._host(fs, cwd or ".")
        if not os.path.isdir(host_cwd):
            raise RpcError(f"chdir {cwd}: no such file or directory", "UNKNOWN")
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                cwd=host_cwd,
                env={**os.environ, **dict(env or {})},
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except (FileNotFoundError, PermissionError) as err:
            raise RpcError(f"fork/exec {argv[0]}: {err.strerror.lower()}", "UNKNOWN")
        return FakeProcess(proc, timeout, self._client, self.id)

    async def read_file_bytes(self, path):
        try:
            with open(self._host(self._fs(), path), "rb") as f:
                return f.read()
        except FileNotFoundError:
            raise NotFoundError(f'file "{path}" not found') from None

    async def write_file(self, path, data, *, mode=0o644, seek_offset=0):
        self._client._log("write_file", id=self.id, path=path, offset=seek_offset)
        host = self._host(self._fs(), path)
        os.makedirs(os.path.dirname(host), exist_ok=True)
        with open(host, "r+b" if seek_offset and os.path.exists(host) else "wb") as f:
            f.seek(seek_offset)
            f.write(data)
        return len(data)


class FakeClient:
    def __init__(self, root, latency_s=0.0):
        self.root = str(root)
        self.latency_s = latency_s
        self.closed = False
        os.makedirs(self.root, exist_ok=True)

    def _dir(self, atespace, env_id):
        return os.path.join(self.root, atespace, env_id)

    def _log(self, op, **kw):
        line = json.dumps({"op": op, "pid": os.getpid(), **kw}) + "\n"
        with open(os.path.join(self.root, "ops.log"), "a") as f:
            f.write(line)

    def ops(self, op=None):
        try:
            with open(os.path.join(self.root, "ops.log")) as f:
                rows = [json.loads(line) for line in f]
        except FileNotFoundError:
            return []
        return [r for r in rows if op is None or r["op"] == op]

    def live(self):
        d = os.path.join(self.root, "ate-env")
        if not os.path.isdir(d):
            return set()
        return {n for n in os.listdir(d) if "." not in n}

    def status(self, env_id, atespace="ate-env"):
        return self._meta(atespace, env_id)["status"]

    def _meta(self, atespace, env_id):
        try:
            with open(os.path.join(self._dir(atespace, env_id), "meta.json")) as f:
                return json.load(f)
        except FileNotFoundError:
            raise NotFoundError(f'environment "{env_id}" not found') from None

    def _set_status(self, atespace, env_id, status):
        meta = self._meta(atespace, env_id)
        meta["status"] = status
        _write_json(os.path.join(self._dir(atespace, env_id), "meta.json"), meta)

    def env(self, env_id, *, atespace="ate-env"):
        return FakeEnv(self, env_id, atespace)

    async def close(self):
        self.closed = True

    async def server_info(self):
        self._log("server_info")
        features = os.environ.get(
            "SUBSTRATE_FAKE_FEATURES", "fork_environment,egress_policy"
        )
        features = tuple(f for f in features.split(",") if f)
        if os.environ.get("SUBSTRATE_FAKE_NO_FORK_FEATURE"):
            features = tuple(f for f in features if f != "fork_environment")
        return SimpleNamespace(server="fake", version="0", features=features)

    async def create(
        self,
        env_id,
        *,
        atespace,
        template_name,
        rootfs_image,
        worker_selector,
        egress_policy=None,
    ):
        self._log(
            "create",
            id=env_id,
            template=template_name,
            image=rootfs_image,
            selector=dict(worker_selector or {}),
            egress=None if egress_policy is None else list(egress_policy.rules),
        )
        if "@sha256:" not in rootfs_image:
            raise RpcError("image is not pinned by digest", "INVALID_ARGUMENT")
        d = self._dir(atespace, env_id)

        def _make():
            os.makedirs(os.path.join(d, "fs", "tmp"))
            # Born suspended, with no snapshot of its own until it first wakes.
            _write_json(os.path.join(d, "meta.json"), {"status": SUSPENDED})

        delay = float(os.environ.get("SUBSTRATE_FAKE_CREATE_LATENCY_S", "0"))
        if not delay:
            _make()
            return self.env(env_id, atespace=atespace)
        # As on Substrate, a create the client gives up on still finishes,
        # also once the client's process has stopped its event loop: on a
        # thread of the "server".
        loop = asyncio.get_running_loop()
        done = loop.create_future()

        def _later():
            time.sleep(delay)
            _make()
            try:
                loop.call_soon_threadsafe(lambda: done.done() or done.set_result(None))
            except RuntimeError:  # the loop is closed
                pass

        threading.Thread(target=_later, daemon=True).start()
        await asyncio.shield(done)
        return self.env(env_id, atespace=atespace)

    async def get(self, env_id, *, atespace):
        return SimpleNamespace(status=self._meta(atespace, env_id)["status"])

    async def suspend(self, env_id, *, atespace, mode):
        self._log("suspend", id=env_id, mode=mode)
        self._set_status(atespace, env_id, SUSPENDED)

    async def delete(self, env_id, *, atespace):
        d = self._dir(atespace, env_id)
        if os.path.exists(d + ".op"):  # busy with a fork, as on Substrate
            self._log("delete_aborted", id=env_id)
            raise RpcError(
                f'ate: deleting "{env_id}": another operation is in progress',
                "ABORTED",
            )
        self._log("delete", id=env_id)
        gone = f"{d}.deleting.{os.getpid()}.{threading.get_ident()}"
        try:
            os.rename(d, gone)
        except FileNotFoundError:
            raise NotFoundError(f'environment "{env_id}" not found') from None
        shutil.rmtree(gone, ignore_errors=True)

    async def fork(self, env_id, count, *, atespace, ids, worker_selector=None):
        meta = self._meta(atespace, env_id)
        if os.environ.get("SUBSTRATE_FAKE_NO_GOLDEN") and not meta.get("snapshot"):
            self._log("fork_no_snapshot", id=env_id)
            raise FailedPreconditionError(
                f'ate: tagging "{env_id}" as "fork-x": rpc error: code = '
                f"FailedPrecondition desc = Actor {atespace}/{env_id} holds no "
                "external snapshot to tag"
            )
        op = self._dir(atespace, env_id) + ".op"
        try:
            os.close(os.open(op, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        except FileExistsError:
            self._log("fork_aborted", id=env_id)
            raise RpcError(
                f'ate: suspending "{env_id}": another operation is in progress',
                "ABORTED",
            ) from None
        try:
            self._log(
                "fork",
                id=env_id,
                count=count,
                ids=list(ids),
                selector=dict(worker_selector or {}),
            )
            if self.latency_s:
                await asyncio.sleep(self.latency_s)
            src = os.path.join(self._dir(atespace, env_id), "fs")
            if not os.path.isdir(src):  # deleted during the fork
                raise NotFoundError(f'environment "{env_id}" not found')
            for i in ids:
                shutil.copytree(src, os.path.join(self._dir(atespace, i), "fs"))
                _write_json(
                    os.path.join(self._dir(atespace, i), "meta.json"),
                    {"status": SUSPENDED, "snapshot": True},
                )
            return [self.env(i, atespace=atespace) for i in ids]
        finally:
            os.unlink(op)


class ForklessClient(FakeClient):
    """A client of an SDK without ForkEnvironment."""

    def __getattribute__(self, name):
        if name == "fork":
            raise AttributeError(name)
        return super().__getattribute__(name)


def fake_client_factory(settings):
    """``_RAY_SUBSTRATE_CLIENT_FACTORY`` entry point."""
    cls = ForklessClient if os.environ.get("SUBSTRATE_FAKE_FORKLESS") else FakeClient
    return cls(
        os.environ["SUBSTRATE_FAKE_ROOT"],
        float(os.environ.get("SUBSTRATE_FAKE_LATENCY_S", "0")),
    )
