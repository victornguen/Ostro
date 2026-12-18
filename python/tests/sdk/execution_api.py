"""Minimal Execution API server that records what the real Task SDK sends and what it accepts
back. Every call gets an answer: a status, a JSON body and headers."""

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

# Every date of the run that the server describes.
WHEN = "2026-01-01T00:00:00Z"

NOT_FOUND = (404, {"detail": {"reason": "not_found", "message": "not found"}}, {})
NO_CONTENT = (204, None, {})
# The previous successful run: the server never has one, so all of its dates are empty.
NO_PREVIOUS_RUN = dict.fromkeys(
    ("data_interval_start", "data_interval_end", "start_date", "end_date")
)

# Calls that always get the same answer, whatever the task: (method, route, answer). The route is a
# regular expression that has to match all of it. The first line that matches answers.
FIXED_ANSWERS = [
    ("PUT", r".*/heartbeat", NO_CONTENT),
    ("PATCH", r"task-instances/[^/]+/(state|skip-downstream)", NO_CONTENT),
    ("PATCH", r".*/rendered-map-index", NO_CONTENT),
    ("PUT", r".*/rtif", (201, {"message": "Rendered task instance fields successfully set"}, {})),
    ("GET", r".*/previous-successful-dagrun", (200, NO_PREVIOUS_RUN, {})),
    ("GET", r"task-reschedules/.*", (200, None, {})),
    ("POST", r"dag-runs/.*", NO_CONTENT),
]


class Handler(BaseHTTPRequestHandler):
    """Hands every request to the `ExecutionApi` of its server and writes down the exchange."""

    protocol_version = "HTTP/1.1"

    def handle_any(self):
        api = self.server.api
        url = urlsplit(self.path)
        raw = self.rfile.read(int(self.headers.get("content-length") or 0))
        body = json.loads(raw) if raw else None
        query = parse_qsl(url.query, keep_blank_values=True)
        with api.lock:
            status, reply, headers = api.answer(self.command, url.path, query, body)
            api.exchanges.append(
                {
                    "request": {
                        "method": self.command,
                        "path": url.path,
                        "query": query,
                        "body": body,
                        "api_version": self.headers.get("airflow-api-version"),
                    },
                    "response": {"status": status, "headers": headers, "body": reply},
                }
            )
        self.send_answer(status, reply, headers)

    def send_answer(self, status, reply, headers):
        has_no_body = reply is None and status == 204
        data = b"" if has_no_body else json.dumps(reply).encode()
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        if status != 204:
            self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    # BaseHTTPRequestHandler looks for `do_<METHOD>`: every method is handled the same way.
    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = handle_any  # noqa: N815

    def log_message(self, *args):
        """No line on stderr for every request."""


class ExecutionApi:
    def __init__(self):
        self.exchanges = []  # what the SDK sent and what it got, in the order of the calls
        self.xcoms = {}  # (dag_id, run_id, task_id, key, map_index) -> value
        self.lengths = {}  # task_id -> how many instances a mapped task has
        self.max_tries = 0  # what the run context tells the task
        self.variables = {"region": "north"}
        self.connections = {
            "crm": {
                "conn_id": "crm",
                "conn_type": "http",
                "host": "crm.test",
                "schema": None,
                "login": "robot",
                "password": "not-a-secret",
                "port": 443,
                "extra": None,
            }
        }
        self.lock = threading.Lock()
        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.api = self  # how the handler finds this object
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.http.server_port}/execution/"

    def close(self):
        self.http.shutdown()
        self.http.server_close()

    def answer(self, method, path, query, body):
        route = path.removeprefix("/execution/").strip("/")
        if method == "PATCH" and re.fullmatch(r"task-instances/[^/]+/run", route):
            return 200, self.run_context(), {}
        for fixed_method, pattern, answer in FIXED_ANSWERS:
            if method == fixed_method and re.fullmatch(pattern, route, re.DOTALL):
                return answer
        if method == "GET" and route.startswith("connections/"):
            found = self.connections.get(route.removeprefix("connections/"))
            return (200, found, {}) if found else NOT_FOUND
        if method == "GET" and route.startswith("variables/"):
            return self.variable(route.removeprefix("variables/"))
        if route.startswith("xcoms/"):
            return self.xcom(method, route, dict(query), body)
        return 501, {"detail": f"not answered by the recorder: {method} {route}"}, {}

    def variable(self, key):
        if key not in self.variables:
            return NOT_FOUND
        return 200, {"key": key, "value": self.variables[key]}, {}

    def xcom(self, method, route, params, body):
        # route: xcoms/<dag_id>/<run_id>/<task_id>/<key>, then nothing, `slice` or `item/<index>`
        parts = route.split("/")[1:]
        key = (*parts[:4], int(params.get("map_index", -1)))
        if method == "POST":
            self.xcoms[key] = body
            if "mapped_length" in params:
                self.lengths[parts[2]] = int(params["mapped_length"])
            return 201, {"message": "XCom successfully set"}, {}
        if method == "DELETE":
            self.xcoms.pop(key, None)
            return 200, {"message": "XCom deleted"}, {}
        return self.read_xcom(method, parts, params, key)

    def read_xcom(self, method, parts, params, key):
        # The values of the mapped instances of this XCom, in the order of their map index.
        mapped = [
            value
            for candidate, value in sorted(self.xcoms.items())
            if candidate[:4] == tuple(parts[:4]) and candidate[4] >= 0
        ]
        if method == "HEAD":
            return 200, None, {"content-range": f"map_indexes {len(mapped)}"}
        if parts[4:] == ["slice"]:
            bounds = [
                int(params[name]) if name in params else None for name in ("start", "stop", "step")
            ]
            return 200, mapped[slice(*bounds)], {}
        if parts[4:5] == ["item"]:
            offset = int(parts[5])
            if offset >= len(mapped):
                return NOT_FOUND
            return 200, mapped[offset], {}
        if key not in self.xcoms:
            return NOT_FOUND
        return 200, {"key": parts[3], "value": self.xcoms[key]}, {}

    def run_context(self):
        return {
            "dag_run": {
                "dag_id": "probe",
                "run_id": "manual__1",
                "logical_date": WHEN,
                "data_interval_start": WHEN,
                "data_interval_end": WHEN,
                "run_after": WHEN,
                "start_date": WHEN,
                "end_date": None,
                "run_type": "manual",
                "state": "running",
                "conf": {},
                "consumed_asset_events": [],
                "partition_key": None,
            },
            "max_tries": self.max_tries,
            "should_retry": self.max_tries > 0,
            "xcom_keys_to_clear": [],
        }
