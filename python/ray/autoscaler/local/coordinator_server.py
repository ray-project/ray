"""Web server that runs on local/private clusters to coordinate and manage
different clusters for multiple users. It receives node provider function calls
through HTTP requests from remote CoordinatorSenderNodeProvider and runs them
locally in LocalNodeProvider. To start the webserver the user runs:
`python coordinator_server.py --ips <comma separated ips> --host <HOST> --port <PORT>`."""
import argparse
import json
import logging
import socket
import threading
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from typing import List, Optional, Tuple

from ray._common.network_utils import build_address
from ray._private.authentication.authentication_constants import (
    AUTHORIZATION_HEADER_NAME,
)
from ray._private.authentication.authentication_token_setup import (
    ensure_token_if_auth_enabled,
)
from ray._private.authentication.authentication_utils import (
    is_token_auth_enabled,
    validate_request_token,
)
from ray.autoscaler._private.local.node_provider import LocalNodeProvider

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

_CONNECTION_TIMEOUT_S = 60

# The calls CoordinatorSenderNodeProvider sends.
_NODE_PROVIDER_METHODS = frozenset(
    {
        "non_terminated_nodes",
        "is_running",
        "is_terminated",
        "node_tags",
        "external_ip",
        "internal_ip",
        "create_node",
        "set_node_tags",
        "terminate_node",
        "terminate_nodes",
    }
)


def _parse_call(raw_data: str) -> Optional[Tuple[str, list]]:
    try:
        request = json.loads(raw_data)
    except ValueError:
        return None
    if not isinstance(request, dict):
        return None
    method, args = request.get("type"), request.get("args")
    if (
        not isinstance(method, str)
        or method not in _NODE_PROVIDER_METHODS
        or not isinstance(args, list)
    ):
        return None
    return method, args


def runner_handler(node_provider):
    lock = threading.Lock()
    warned_of_ignored_token = threading.Event()

    class Handler(SimpleHTTPRequestHandler):
        """A custom handler for OnPremCoordinatorServer.

        Handles all requests and responses coming into and from the
        remote CoordinatorSenderNodeProvider.
        """

        timeout = _CONNECTION_TIMEOUT_S

        def _do_header(
            self,
            response_code: int = 200,
            headers: Optional[List[Tuple[str, str]]] = None,
        ):
            """Sends the header portion of the HTTP response.

            Args:
                response_code: Standard HTTP response code
                headers: Standard HTTP response headers
            """
            if headers is None:
                headers = [("Content-type", "application/json")]

            self.send_response(response_code)
            for key, value in headers:
                self.send_header(key, value)
            self.end_headers()

        def _authorize(self) -> bool:
            if is_token_auth_enabled():
                auth_header = self.headers.get(AUTHORIZATION_HEADER_NAME)
                if not auth_header:
                    self.send_error(401, "Missing authentication token")
                    return False
                if not validate_request_token(auth_header):
                    self.send_error(403, "Invalid authentication token")
                    return False
            elif (
                self.headers.get(AUTHORIZATION_HEADER_NAME)
                and not warned_of_ignored_token.is_set()
            ):
                warned_of_ignored_token.set()
                logger.warning(
                    "A client sent an auth token, but this coordinator has token "
                    "authentication disabled and accepts every request. If its "
                    "clusters use token authentication, restart it without "
                    "RAY_AUTH_MODE=disabled."
                )
            return True

        def do_HEAD(self):
            """HTTP HEAD handler method."""
            if self._authorize():
                self._do_header()

        def do_GET(self):
            """Processes requests from remote CoordinatorSenderNodeProvider."""
            if not self._authorize():
                return
            if self.headers["content-length"]:
                raw_data = (
                    self.rfile.read(int(self.headers["content-length"]))
                ).decode("utf-8")
                logger.info(
                    "OnPremCoordinatorServer received request: " + str(raw_data)
                )
                call = _parse_call(raw_data)
                if call is None:
                    self.send_error(400, "Not a node provider call")
                    return
                method, args = call
                with lock:
                    response = getattr(node_provider, method)(*args)
                logger.info(
                    "OnPremCoordinatorServer response content: " + str(raw_data)
                )
                response_code = 200
                message = json.dumps(response)
                self._do_header(response_code=response_code)
                self.wfile.write(message.encode())

    return Handler


class OnPremCoordinatorServer(threading.Thread):
    """Initializes HTTPServer and serves CoordinatorSenderNodeProvider forever.

    It handles requests from the remote CoordinatorSenderNodeProvider. The
    requests are forwarded to LocalNodeProvider function calls.
    """

    def __init__(self, list_of_node_ips, host, port):
        """Initialize HTTPServer and serve forever by invoking self.run()."""

        ensure_token_if_auth_enabled(create_token_if_missing=False)
        logger.info(
            "Running on prem coordinator server on address " + build_address(host, port)
        )
        threading.Thread.__init__(self)
        self._port = port
        self._list_of_node_ips = list_of_node_ips
        address = (host, self._port)
        config = {"list_of_node_ips": list_of_node_ips}
        self._server = ThreadingHTTPServer(
            address,
            runner_handler(LocalNodeProvider(config, cluster_name=None)),
        )
        self.start()

    def run(self):
        self._server.serve_forever()

    def shutdown(self):
        """Shutdown the underlying server."""
        self._server.shutdown()
        self._server.server_close()


def main():
    parser = argparse.ArgumentParser(
        description="Please provide a list of node ips and port."
    )
    parser.add_argument(
        "--ips", required=True, help="Comma separated list of node ips."
    )
    parser.add_argument(
        "--host",
        type=str,
        required=False,
        help="The Host on which the coordinator listens.",
    )
    parser.add_argument(
        "--port",
        type=int,
        required=True,
        help="The port on which the coordinator listens.",
    )
    args = parser.parse_args()
    host = args.host or socket.gethostbyname(socket.gethostname())
    list_of_node_ips = args.ips.split(",")
    OnPremCoordinatorServer(
        list_of_node_ips=list_of_node_ips,
        host=host,
        port=args.port,
    )


if __name__ == "__main__":
    main()
