"""Minimal Execution API server that records what the real Task SDK sends and what it accepts back."""

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

WHEN = "2026-01-01T00:00:00Z"


class ExecutionApi:
    def __init__(self):
        self.exchanges, self.xcoms, self.max_tries, self.fail_heartbeats = [], {}, 0, False
        self.lengths = {}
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
        api = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def handle_any(self):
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
                data = b"" if reply is None and status == 204 else json.dumps(reply).encode()
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                if status != 204:
                    self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)

            do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = handle_any

            def log_message(self, *args):
                pass

        self.lock = threading.Lock()
        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.http.server_port}/execution/"

    def close(self):
        self.http.shutdown()
        self.http.server_close()

    def answer(self, method, path, query, body):
        params = dict(query)
        route = path.removeprefix("/execution/").strip("/")
        missing = (404, {"detail": {"reason": "not_found", "message": "not found"}}, {})
        if method == "PATCH" and re.fullmatch(r"task-instances/[^/]+/run", route):
            return 200, self.run_context(), {}
        if method == "PUT" and route.endswith("/heartbeat"):
            return (
                (409, {"detail": {"reason": "not_running"}}, {})
                if self.fail_heartbeats
                else (204, None, {})
            )
        if method == "PATCH" and re.fullmatch(
            r"task-instances/[^/]+/(state|skip-downstream)", route
        ):
            return 204, None, {}
        if method == "PATCH" and route.endswith("/rendered-map-index"):
            return 204, None, {}
        if method == "PUT" and route.endswith("/rtif"):
            return 201, {"message": "Rendered task instance fields successfully set"}, {}
        if method == "GET" and route.endswith("/previous-successful-dagrun"):
            return (
                200,
                dict.fromkeys(
                    ("data_interval_start", "data_interval_end", "start_date", "end_date")
                ),
                {},
            )
        if method == "GET" and route.startswith("task-reschedules/"):
            return 200, None, {}
        if method == "GET" and route.startswith("connections/"):
            found = self.connections.get(route.removeprefix("connections/"))
            return (200, found, {}) if found else missing
        if method == "GET" and route.startswith("variables/"):
            key = route.removeprefix("variables/")
            return (
                (200, {"key": key, "value": self.variables[key]}, {})
                if key in self.variables
                else missing
            )
        if method == "POST" and route.startswith("dag-runs/"):
            return 204, None, {}
        if route.startswith("xcoms/"):
            parts = route.split("/")[1:]
            index = int(params.get("map_index", -1))
            key = (*parts[:4], index)
            if method == "POST":
                self.xcoms[key] = body
                if "mapped_length" in params:
                    self.lengths[parts[2]] = int(params["mapped_length"])
                return 201, {"message": "XCom successfully set"}, {}
            if method == "DELETE":
                self.xcoms.pop(key, None)
                return 200, {"message": "XCom deleted"}, {}
            mapped = [
                v for k, v in sorted(self.xcoms.items()) if k[:4] == tuple(parts[:4]) and k[4] >= 0
            ]
            if method == "HEAD":
                return 200, None, {"content-range": f"map_indexes {len(mapped)}"}
            if parts[4:] == ["slice"]:
                bounds = [
                    int(params[n]) if n in params else None for n in ("start", "stop", "step")
                ]
                return 200, mapped[slice(*bounds)], {}
            if parts[4:5] == ["item"]:
                offset = int(parts[5])
                return (200, mapped[offset], {}) if offset < len(mapped) else missing
            return (
                (200, {"key": parts[3], "value": self.xcoms[key]}, {})
                if key in self.xcoms
                else missing
            )
        return 501, {"detail": f"not answered by the recorder: {method} {route}"}, {}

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
