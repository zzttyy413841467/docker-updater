"""Comprehensive unit and integration tests for docker-updater."""

from __future__ import annotations

import base64
import copy
import json
import os
import socketserver
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from app.config import Database
from app.docker_client import DockerAPIError, DockerClient
from app.registry import fetch_remote_digest, match_image_pattern, parse_image_ref
from app.scheduler import Scheduler
from app.server import create_server
from app.updater import UpdaterEngine, build_create_payload


class FakeDockerState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.containers: dict[str, dict] = {}
        self.images: dict[str, dict] = {}
        self.remote_images: dict[str, dict] = {}
        self.network_connects: list[tuple[str, str, dict | None]] = []
        self.deleted_images: list[str] = []
        self.removed_containers: list[tuple[str, bool, bool]] = []  # (id, force, v)
        self.crash_next_created: bool = False
        self.pull_error: str | None = None
        self.seq = 1

    def add_image(self, image_id: str, repo_tags: list[str], digests: list[str], size: int = 100_000_000) -> None:
        self.images[image_id] = {
            "Id": image_id,
            "RepoTags": list(repo_tags),
            "RepoDigests": list(digests),
            "Size": size,
        }

    def add_container(
        self,
        cid: str,
        name: str,
        image_ref: str,
        image_id: str,
        *,
        running: bool = True,
        labels: dict | None = None,
        networks: dict | None = None,
        hostname: str | None = None,
        binds: list[str] | None = None,
        mounts: list[dict] | None = None,
    ) -> None:
        self.containers[cid] = {
            "Id": cid,
            "Name": f"/{name}",
            "Image": image_id,
            "State": {
                "Status": "running" if running else "exited",
                "Running": running,
                "ExitCode": 0,
                "Error": "",
            },
            "Config": {
                "Hostname": hostname or cid[:12],
                "Image": image_ref,
                "Env": ["FOO=bar"],
                "Cmd": ["nginx", "-g", "daemon off;"],
                "Labels": dict(labels or {}),
            },
            "HostConfig": {
                "Binds": list(binds or []),
                "Mounts": list(mounts or []),
                "NetworkMode": next(iter(networks.keys())) if networks else "bridge",
                "RestartPolicy": {"Name": "unless-stopped", "MaximumRetryCount": 0},
                "Links": None,
            },
            "NetworkSettings": {
                "Networks": copy.deepcopy(networks or {}),
            },
        }

    def find_container(self, ref: str) -> dict | None:
        if ref in self.containers:
            return self.containers[ref]
        target = f"/{ref.lstrip('/')}"
        for c in self.containers.values():
            if c["Name"] == target or c["Id"].startswith(ref):
                return c
        return None


class _UnixThreadingServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


def start_fake_docker_server(state: FakeDockerState, sock_path: str) -> _UnixThreadingServer:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args) -> None:
            pass

        def _send_json(self, status: int, data) -> None:
            raw = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_empty(self, status: int) -> None:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _read_body(self) -> dict:
            n = int(self.headers.get("Content-Length") or "0")
            if n <= 0:
                return {}
            return json.loads(self.rfile.read(n).decode("utf-8"))

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            with state.lock:
                if path == "/_ping":
                    raw = b"OK"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return
                if path == "/version":
                    self._send_json(200, {"Version": "29.10.2"})
                    return
                if path == "/containers/json":
                    out = []
                    for c in state.containers.values():
                        out.append(
                            {
                                "Id": c["Id"],
                                "Names": [c["Name"]],
                                "Image": c["Config"]["Image"],
                                "ImageID": c["Image"],
                                "State": c["State"]["Status"],
                                "Status": "Up 1 hour" if c["State"]["Running"] else "Exited (0)",
                                "Created": 1700000000,
                                "Labels": c["Config"].get("Labels") or {},
                            }
                        )
                    self._send_json(200, out)
                    return
                if path.startswith("/containers/") and path.endswith("/json"):
                    ref = urllib.parse.unquote(path[len("/containers/") : -len("/json")])
                    c = state.find_container(ref)
                    if not c:
                        self._send_json(404, {"message": "No such container"})
                        return
                    self._send_json(200, c)
                    return
                if path == "/images/json":
                    self._send_json(200, list(state.images.values()))
                    return
                if path.startswith("/images/") and path.endswith("/json"):
                    ref = urllib.parse.unquote(path[len("/images/") : -len("/json")])
                    if ref in state.images:
                        self._send_json(200, state.images[ref])
                        return
                    for img in state.images.values():
                        if ref in (img.get("RepoTags") or []):
                            self._send_json(200, img)
                            return
                    self._send_json(404, {"message": f"No such image: {ref}"})
                    return
            self._send_json(404, {"message": f"Unknown path {path}"})

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            body = self._read_body()
            with state.lock:
                if path == "/images/create":
                    from_img = (qs.get("fromImage") or [""])[0]
                    tag = (qs.get("tag") or ["latest"])[0]
                    full_ref = f"{from_img}:{tag}"
                    if state.pull_error:
                        lines = [json.dumps({"error": state.pull_error})]
                    else:
                        remote = state.remote_images.get(full_ref)
                        if remote:
                            img_id = remote["Id"]
                            # Remove tag from old image
                            for old in state.images.values():
                                if full_ref in old["RepoTags"]:
                                    old["RepoTags"].remove(full_ref)
                            state.images[img_id] = copy.deepcopy(remote)
                        lines = [
                            json.dumps({"status": f"Pulling from {from_img}"}),
                            json.dumps({"status": f"Downloaded newer image for {full_ref}"}),
                        ]
                    payload = ("\n".join(lines) + "\n").encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return

                if path == "/images/prune":
                    self._send_json(
                        200,
                        {
                            "ImagesDeleted": [{"Deleted": "sha256:dangling1"}],
                            "SpaceReclaimed": 12_345_678,
                        },
                    )
                    return

                if path == "/containers/create":
                    name = (qs.get("name") or [""])[0]
                    image_ref = body.get("Image") or ""
                    resolved_img_id = image_ref
                    for img in state.images.values():
                        if image_ref in (img.get("RepoTags") or []):
                            resolved_img_id = img["Id"]
                            break
                    state.seq += 1
                    new_id = f"{state.seq:064x}"
                    nets = (body.get("NetworkingConfig") or {}).get("EndpointsConfig") or {}
                    hc = body.get("HostConfig") or {}
                    cfg = {k: v for k, v in body.items() if k not in ("HostConfig", "NetworkingConfig")}
                    state.containers[new_id] = {
                        "Id": new_id,
                        "Name": f"/{name}",
                        "Image": resolved_img_id,
                        "State": {"Status": "created", "Running": False, "ExitCode": 0, "Error": ""},
                        "Config": cfg,
                        "HostConfig": hc,
                        "NetworkSettings": {"Networks": copy.deepcopy(nets)},
                    }
                    self._send_json(201, {"Id": new_id, "Warnings": []})
                    return

                if path.startswith("/containers/") and path.endswith("/stop"):
                    ref = urllib.parse.unquote(path[len("/containers/") : -len("/stop")])
                    c = state.find_container(ref)
                    if not c:
                        self._send_json(404, {"message": "No such container"})
                        return
                    c["State"]["Running"] = False
                    c["State"]["Status"] = "exited"
                    self._send_empty(204)
                    return

                if path.startswith("/containers/") and path.endswith("/rename"):
                    ref = urllib.parse.unquote(path[len("/containers/") : -len("/rename")])
                    new_name = (qs.get("name") or [""])[0]
                    c = state.find_container(ref)
                    if not c:
                        self._send_json(404, {"message": "No such container"})
                        return
                    c["Name"] = f"/{new_name.lstrip('/')}"
                    self._send_empty(204)
                    return

                if path.startswith("/containers/") and path.endswith("/start"):
                    ref = urllib.parse.unquote(path[len("/containers/") : -len("/start")])
                    c = state.find_container(ref)
                    if not c:
                        self._send_json(404, {"message": "No such container"})
                        return
                    if state.crash_next_created and c["State"]["Status"] == "created":
                        state.crash_next_created = False
                        c["State"]["Running"] = False
                        c["State"]["Status"] = "exited"
                        c["State"]["ExitCode"] = 1
                        c["State"]["Error"] = "boom"
                    else:
                        c["State"]["Running"] = True
                        c["State"]["Status"] = "running"
                    self._send_empty(204)
                    return

                if path.startswith("/networks/") and path.endswith("/connect"):
                    net = urllib.parse.unquote(path[len("/networks/") : -len("/connect")])
                    cid = body.get("Container") or ""
                    ep = body.get("EndpointConfig")
                    state.network_connects.append((net, cid, ep))
                    c = state.find_container(cid)
                    if c:
                        c["NetworkSettings"]["Networks"][net] = copy.deepcopy(ep or {})
                    self._send_empty(200)
                    return

            self._send_json(404, {"message": f"Unknown POST path {path}"})

        def do_DELETE(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            with state.lock:
                if path.startswith("/containers/"):
                    ref = urllib.parse.unquote(path[len("/containers/") :])
                    force = (qs.get("force") or ["0"])[0] == "1"
                    v = (qs.get("v") or ["0"])[0] == "1"
                    c = state.find_container(ref)
                    if not c:
                        self._send_json(404, {"message": "No such container"})
                        return
                    state.removed_containers.append((c["Id"], force, v))
                    del state.containers[c["Id"]]
                    self._send_empty(204)
                    return

                if path.startswith("/images/"):
                    ref = urllib.parse.unquote(path[len("/images/") :])
                    if ref not in state.images:
                        self._send_json(404, {"message": "No such image"})
                        return
                    state.deleted_images.append(ref)
                    del state.images[ref]
                    self._send_json(200, [{"Untagged": ref}, {"Deleted": ref}])
                    return

            self._send_json(404, {"message": f"Unknown DELETE path {path}"})

    if os.path.exists(sock_path):
        os.unlink(sock_path)
    srv = _UnixThreadingServer(sock_path, Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


class TestRegistryHelpers(unittest.TestCase):
    def test_parse_image_ref(self) -> None:
        r1 = parse_image_ref("nginx")
        self.assertEqual(r1.registry, "docker.io")
        self.assertEqual(r1.repository, "library/nginx")
        self.assertEqual(r1.tag, "latest")
        self.assertFalse(r1.is_pinned)

        r2 = parse_image_ref("ghcr.io/myorg/app:v2.1")
        self.assertEqual(r2.registry, "ghcr.io")
        self.assertEqual(r2.repository, "myorg/app")
        self.assertEqual(r2.tag, "v2.1")

        r3 = parse_image_ref("localhost:5000/team/svc:dev")
        self.assertEqual(r3.registry, "localhost:5000")
        self.assertEqual(r3.repository, "team/svc")
        self.assertEqual(r3.tag, "dev")

        r4 = parse_image_ref("redis@sha256:abc123")
        self.assertTrue(r4.is_pinned)
        self.assertEqual(r4.digest, "sha256:abc123")

    def test_match_image_pattern(self) -> None:
        self.assertTrue(match_image_pattern("nginx:latest", "nginx:*"))
        self.assertTrue(match_image_pattern("nginx:1.27", "nginx"))
        self.assertTrue(match_image_pattern("nginx:latest", "library/nginx:*"))
        self.assertTrue(match_image_pattern("ghcr.io/org/tool:main", "ghcr.io/org/*"))
        self.assertFalse(match_image_pattern("postgres:16", "nginx:*"))

    def test_fetch_remote_digest_with_bearer_auth(self) -> None:
        port_holder: dict[str, int] = {}

        class RegistryHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args) -> None:
                pass

            def do_HEAD(self) -> None:
                auth = self.headers.get("Authorization") or ""
                if auth != "Bearer test-token-123":
                    port = port_holder["port"]
                    self.send_response(401)
                    self.send_header(
                        "WWW-Authenticate",
                        f'Bearer realm="http://127.0.0.1:{port}/token",service="reg",scope="repository:app:pull"',
                    )
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Docker-Content-Digest", "sha256:deadbeef")
                self.end_headers()

            def do_GET(self) -> None:
                if self.path.startswith("/token"):
                    raw = json.dumps({"token": "test-token-123"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return
                self.send_response(404)
                self.end_headers()

        srv = HTTPServer(("127.0.0.1", 0), RegistryHandler)
        port_holder["port"] = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            digest = fetch_remote_digest(f"127.0.0.1:{port_holder['port']}/app:latest")
            self.assertEqual(digest, "sha256:deadbeef")
        finally:
            srv.shutdown()
            srv.server_close()


class TestBuildCreatePayload(unittest.TestCase):
    def test_preserves_config_dedups_mounts_and_splits_networks(self) -> None:
        old_id = "a" * 64
        inspect = {
            "Id": old_id,
            "Config": {
                "Hostname": old_id[:12],
                "Image": "sha256:old",
                "Env": ["A=1"],
                "Labels": {"k": "v"},
            },
            "HostConfig": {
                "NetworkMode": "net_a",
                "Binds": ["/host/data:/data:rw"],
                "Mounts": [
                    {"Type": "bind", "Source": "/host/data", "Target": "/data"},
                    {"Type": "volume", "Source": "vol1", "Target": "/cache"},
                ],
                "Links": None,
            },
            "NetworkSettings": {
                "Networks": {
                    "net_a": {
                        "NetworkID": "n1",
                        "IPAddress": "172.18.0.2",
                        "Aliases": [old_id[:12], "web"],
                    },
                    "net_b": {
                        "NetworkID": "n2",
                        "IPAddress": "172.19.0.5",
                        "Aliases": [old_id[:12], "web-api"],
                        "IPAMConfig": {"IPv4Address": "172.19.0.5"},
                    },
                }
            },
        }
        payload, extra = build_create_payload(inspect, "nginx:latest")
        self.assertEqual(payload["Image"], "nginx:latest")
        self.assertNotIn("Hostname", payload)
        self.assertEqual(len(payload["HostConfig"]["Mounts"]), 1)
        self.assertEqual(payload["HostConfig"]["Mounts"][0]["Target"], "/cache")
        self.assertNotIn("Links", payload["HostConfig"])
        self.assertEqual(
            payload["NetworkingConfig"]["EndpointsConfig"],
            {"net_a": {"Aliases": ["web"]}},
        )
        self.assertEqual(
            extra,
            {"net_b": {"Aliases": ["web-api"], "IPAMConfig": {"IPv4Address": "172.19.0.5"}}},
        )


class TestUpdaterEngineIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.sock_path = os.path.join(self.tmpdir.name, "docker.sock")
        self.db = Database(os.path.join(self.tmpdir.name, "test.db"))
        self.db.update_settings({"stability_wait_seconds": 0, "healthcheck_timeout": 5})
        self.state = FakeDockerState()
        self.docker_srv = start_fake_docker_server(self.state, self.sock_path)
        self.client = DockerClient(f"unix://{self.sock_path}")
        self.remote_digests: dict[str, str] = {}
        self.engine = UpdaterEngine(
            self.db,
            self.client,
            registry_checker=lambda ref, auth=None: self.remote_digests.get(ref),
        )

    def tearDown(self) -> None:
        self.docker_srv.shutdown()
        self.docker_srv.server_close()
        self.db.close()
        self.tmpdir.cleanup()

    def test_watch_resolution_precedence(self) -> None:
        self.db.add_rule("nginx:*", action="watch", mode="auto")
        self.db.add_rule("nginx:legacy", action="ignore")
        self.db.set_container_config("special", watched=True, mode="notify")

        d1 = self.engine.resolve_watch_decision("web", "nginx:latest")
        self.assertTrue(d1["watched"])
        self.assertEqual(d1["mode"], "auto")
        self.assertEqual(d1["source"], "rule")

        d2 = self.engine.resolve_watch_decision("old_web", "nginx:legacy")
        self.assertFalse(d2["watched"])
        self.assertEqual(d2["source"], "rule")

        d3 = self.engine.resolve_watch_decision("special", "nginx:legacy")
        self.assertTrue(d3["watched"])
        self.assertEqual(d3["mode"], "notify")
        self.assertEqual(d3["source"], "container")

        d4 = self.engine.resolve_watch_decision("unlisted", "redis:7")
        self.assertFalse(d4["watched"])
        self.assertEqual(d4["source"], "policy")

    def test_full_update_recreate_and_delete_old_image(self) -> None:
        self.state.add_image("sha256:oldimg111111", ["nginx:latest"], ["nginx@sha256:old"], size=50_000_000)
        self.state.remote_images["nginx:latest"] = {
            "Id": "sha256:newimg222222",
            "RepoTags": ["nginx:latest"],
            "RepoDigests": ["nginx@sha256:new"],
            "Size": 55_000_000,
        }
        self.remote_digests["nginx:latest"] = "sha256:new"
        self.state.add_container(
            "c" * 64,
            "web",
            "nginx:latest",
            "sha256:oldimg111111",
            networks={
                "front": {"NetworkID": "n1", "Aliases": ["web-front"]},
                "back": {"NetworkID": "n2", "Aliases": ["web-back"]},
            },
        )
        self.db.set_container_config("web", watched=True, mode="auto")

        # Check detects update
        chk = self.engine.check_all(only_watched=True)
        self.assertEqual(chk["updates_available"], 1)

        # Update recreates container, attaches extra network, removes backup (v=False), deletes old image
        res = self.engine.run_watched_updates(trigger_source="test")
        self.assertEqual(res["updated"], 1)
        self.assertEqual(res["failed"], 0)
        upd = res["results"][0]
        self.assertEqual(upd["status"], "success")
        self.assertTrue(upd["deleted_old_image"])
        self.assertEqual(upd["reclaimed_bytes"], 50_000_000)
        self.assertIn("sha256:oldimg111111", self.state.deleted_images)
        self.assertEqual(len(self.state.removed_containers), 1)
        self.assertFalse(self.state.removed_containers[0][2])  # NEVER delete volumes!
        self.assertEqual(len(self.state.network_connects), 1)
        self.assertEqual(self.state.network_connects[0][0], "back")
        new_c = self.state.find_container("web")
        self.assertIsNotNone(new_c)
        self.assertEqual(new_c["Image"], "sha256:newimg222222")
        self.assertTrue(new_c["State"]["Running"])

    def test_old_image_kept_when_shared(self) -> None:
        self.state.add_image("sha256:sharedold", ["app:latest"], ["app@sha256:old"], size=40_000_000)
        self.state.remote_images["app:latest"] = {
            "Id": "sha256:sharednew",
            "RepoTags": ["app:latest"],
            "RepoDigests": ["app@sha256:new"],
            "Size": 42_000_000,
        }
        self.state.add_container("1" * 64, "app_a", "app:latest", "sha256:sharedold")
        self.state.add_container("2" * 64, "app_b", "app:latest", "sha256:sharedold")

        res = self.engine.update_container("app_a", trigger_source="test")
        self.assertEqual(res["status"], "success")
        self.assertFalse(res["deleted_old_image"])
        self.assertIn("sha256:sharedold", self.state.images)

    def test_automatic_rollback_when_new_container_crashes(self) -> None:
        self.state.add_image("sha256:goodold", ["svc:latest"], ["svc@sha256:old"], size=30_000_000)
        self.state.remote_images["svc:latest"] = {
            "Id": "sha256:badnew",
            "RepoTags": ["svc:latest"],
            "RepoDigests": ["svc@sha256:new"],
            "Size": 31_000_000,
        }
        old_cid = "3" * 64
        self.state.add_container(old_cid, "svc", "svc:latest", "sha256:goodold", running=True)
        self.state.crash_next_created = True

        res = self.engine.update_container("svc", trigger_source="test")
        self.assertEqual(res["status"], "rolled_back")
        # Original container should be restored with original name and running
        restored = self.state.find_container("svc")
        self.assertIsNotNone(restored)
        self.assertEqual(restored["Id"], old_cid)
        self.assertTrue(restored["State"]["Running"])
        # Old image must NOT be deleted on rollback
        self.assertIn("sha256:goodold", self.state.images)

    def test_self_protection_and_dry_run(self) -> None:
        self.state.add_image("sha256:selfimg", ["updater:latest"], ["updater@sha256:1"])
        self.state.add_container(
            "4" * 64,
            "docker-updater",
            "updater:latest",
            "sha256:selfimg",
            labels={"docker-updater.self": "true"},
        )
        res = self.engine.update_container("docker-updater", trigger_source="test")
        self.assertEqual(res["status"], "skipped")

        self.state.add_image("sha256:dryimg", ["echo:latest"], ["echo@sha256:1"])
        self.state.add_container("5" * 64, "echo", "echo:latest", "sha256:dryimg")
        res_dry = self.engine.update_container("echo", trigger_source="test", dry_run=True)
        self.assertEqual(res_dry["status"], "dry_run")
        self.assertEqual(len(self.state.removed_containers), 0)

    def test_pull_error_handling(self) -> None:
        self.state.add_image("sha256:errimg", ["priv:latest"], ["priv@sha256:1"])
        self.state.add_container("6" * 64, "priv", "priv:latest", "sha256:errimg")
        self.state.pull_error = "unauthorized: authentication required"
        res = self.engine.update_container("priv", trigger_source="test")
        self.assertEqual(res["status"], "failed")
        self.assertIn("unauthorized", res["message"])

    def test_scheduler_interval_and_daily(self) -> None:
        sched = Scheduler(self.db, lambda s: None)
        self.db.update_settings({"schedule_mode": "interval", "check_interval_minutes": 10})
        sched._last_interval_run = 100.0
        self.assertFalse(sched.should_run(datetime(2026, 1, 1, 12, 0), 200.0))
        self.assertTrue(sched.should_run(datetime(2026, 1, 1, 12, 10), 700.0))

        self.db.update_settings({"schedule_mode": "daily", "schedule_time": "03:30"})
        self.assertFalse(sched.should_run(datetime(2026, 1, 2, 3, 29), 800.0))
        self.assertTrue(sched.should_run(datetime(2026, 1, 2, 3, 30, 10), 810.0))
        self.assertFalse(sched.should_run(datetime(2026, 1, 2, 3, 31, 0), 870.0))

    def test_http_api_and_basic_auth(self) -> None:
        self.state.add_image("sha256:webold", ["nginx:latest"], ["nginx@sha256:1"])
        self.state.add_container("7" * 64, "site", "nginx:latest", "sha256:webold")
        srv = create_server("127.0.0.1", 0, self.db, self.engine)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            # Index HTML served
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/") as r:
                self.assertIn("Docker 镜像更新管理器", r.read().decode("utf-8"))

            # Toggle watch via API
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/containers/site/watch",
                data=json.dumps({"watched": True, "mode": "notify"}).encode("utf-8"),
                method="PUT",
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req) as r:
                self.assertEqual(r.status, 200)

            # Verify watch persisted
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/containers") as r:
                data = json.loads(r.read().decode("utf-8"))
                self.assertTrue(data["containers"][0]["watched"])
                self.assertEqual(data["containers"][0]["mode"], "notify")

            # Add rule & preview
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/rules/preview",
                data=json.dumps({"pattern": "nginx:*"}).encode("utf-8"),
                method="POST",
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req) as r:
                prev = json.loads(r.read().decode("utf-8"))
                self.assertEqual(len(prev["matches"]), 1)

            # Enable Basic Auth and verify enforcement
            self.db.update_settings({"auth_username": "admin", "auth_password": "secret"})
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/api/status")
            self.assertEqual(ctx.exception.code, 401)

            # Health endpoint stays open
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health") as r:
                self.assertEqual(r.status, 200)

            token = base64.b64encode(b"admin:secret").decode("ascii")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/status",
                headers={"Authorization": f"Basic {token}"},
            )
            with urllib.request.urlopen(req) as r:
                self.assertEqual(r.status, 200)
                self.assertTrue(json.loads(r.read().decode("utf-8"))["docker_connected"])
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
