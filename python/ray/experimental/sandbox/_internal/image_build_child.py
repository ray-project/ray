"""Build one image's root filesystem in a child interpreter, for
``image_utils._build_rootfs_image_in_a_child``.

Run this file directly. The interpreter starts as a Ray worker's does, with
the parent's environment, working directory, umask and site hooks, so a build
here pulls and builds what a build in the parent would. State patched into the
parent at run time, such as an opener installed with
``urllib.request.install_opener``, doesn't reach it.

It loads image_utils without importing Ray: empty packages stand in for
``ray``, ``ray.util`` and the sandbox's packages, so only image_utils, the few
modules it imports and the standard library load, from the directories the
parent loaded them from.
"""

import json
import logging
import os
import signal
import sys
import traceback
import types
from typing import Dict, List, Tuple

# The format of a Ray worker's log records. This process's records go to the
# parent's stderr, among the worker's own.
_LOG_FORMAT = "%(asctime)s\t%(levelname)s %(filename)s:%(lineno)s -- %(message)s"


def _load_image_utils(packages: Dict[str, List[str]]) -> types.ModuleType:
    """Import image_utils with an empty stand-in for each of ``packages``,
    whose paths are the directories the parent loaded them from."""
    for name, path in packages.items():
        # A site hook may have imported the package itself, and goes on
        # using it.
        if name not in sys.modules:
            package = types.ModuleType(name)
            package.__path__ = path
            sys.modules[name] = package
    from ray.experimental.sandbox._internal import image_utils

    return image_utils


def _die_with_parent(parent: int) -> None:
    """Have the kernel kill this process when the process that started it dies.

    A build would otherwise go on downloading and writing to the image cache
    for a pull that nobody waits for anymore. Linux only: elsewhere the build
    finishes.
    """
    if not sys.platform.startswith("linux"):
        return
    try:
        import ctypes

        ctypes.CDLL(None).prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG
    except Exception:
        return
    if os.getppid() != parent:
        sys.exit(1)  # The parent died before the request took effect.


def main() -> None:
    # A Ctrl-C in a driver's terminal, or a Jupyter kernel interrupt, signals
    # this process too, like a sandbox's launch process (see
    # gvisor._IGNORE_INTERRUPTS). Whether it ends the pull is up to the
    # parent, which kills this process if the interrupt reaches the thread
    # that waits for it.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    request = json.loads(sys.argv[1])
    _die_with_parent(request["parent"])
    logging.basicConfig(level=request["log_level"], format=_LOG_FORMAT)
    expected: Tuple[type, ...] = ()
    try:
        # Inside, so that a failed import comes back as an error too.
        image_utils = _load_image_utils(request["packages"])
        expected = (image_utils.SandboxCreationError,)
        image_utils._build_rootfs_image(**request["build"])
    except BaseException as err:
        # A SandboxCreationError's message says what went wrong. Anything
        # else is unexpected, and its traceback says where.
        if not isinstance(err, expected):
            traceback.print_exc()
        # MemoryError and KeyboardInterrupt, among others, have no message.
        message = str(err) or type(err).__name__
        # The parent takes the last line that this process prints for the
        # error, and nothing prints after it.
        print(json.dumps({"error": message}), flush=True)
        sys.stderr.flush()
        # Not sys.exit, which waits for the layer downloads that still run: a
        # stalled one would hold this error back until its request times out.
        os._exit(1)


if __name__ == "__main__":
    main()
