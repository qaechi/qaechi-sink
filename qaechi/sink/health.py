"""Optional health port for `qaechi-sink run`, which has no HTTP API of its own.

    QAECHI_HEALTH_PORT=8081     off when unset
    QAECHI_HEALTH_HOST=0.0.0.0  the address to listen on (default 0.0.0.0, for containers)

    GET /health  200 {"status": "ok", "target": "postgres"}   subscribed and consuming
                 503 {"status": "unavailable", ...}         starting (target not ready) or stopping

For Kubernetes probes and container health checks. The response has counts only, no settings.
"""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

log = logging.getLogger(__name__)

Check = Callable[[], tuple[bool, dict[str, Any]]]


def serve(port: int, check: Check, host: str = "0.0.0.0") -> ThreadingHTTPServer:
    """Answer GET /health on a background thread until the process ends (or server.shutdown())."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - the http.server API
            if self.path.split("?", 1)[0] != "/health":
                self.send_error(404)
                return
            try:
                ok, body = check()
            except Exception as exc:  # noqa: BLE001 - a broken check means not healthy
                ok, body = False, {"error": type(exc).__name__}
            data = json.dumps({"status": "ok" if ok else "unavailable", **body}).encode()
            self.send_response(200 if ok else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_args: Any) -> None:
            pass  # probes every few seconds would drown the log

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, name="qaechi-health", daemon=True).start()
    log.info("health on http://%s:%d/health", host, server.server_address[1])
    return server
