"""Zero-dependency Docker Engine API client (Unix socket or HTTP/TCP)."""

from __future__ import annotations

import base64
import http.client
import json
import os
import socket
import urllib.parse
from pathlib import Path
from typing import Any


class DockerAPIError(RuntimeError):
    """Raised when the Docker Engine API returns an error response."""

    def __init__(self, status: int, message: str, method: str = "", path: str = "") -> None:
        self.status = status
        self.message = message
        self.method = method
        self.path = path
        super().__init__(f"Docker API {method} {path} failed ({status}): {message}")


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 60.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self.socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self.socket_path)
        self.sock = sock


def load_docker_auth_config(config_path: str | None = None) -> dict[str, dict[str, str]]:
    """Load inline registry credentials from ~/.docker/config.json if available."""
    paths: list[Path] = []
    if config_path:
        paths.append(Path(config_path))
    else:
        docker_cfg = os.environ.get("DOCKER_CONFIG")
        if docker_cfg:
            paths.append(Path(docker_cfg) / "config.json")
        paths.append(Path.home() / ".docker" / "config.json")
        paths.append(Path("/root/.docker/config.json"))

    for path in paths:
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        auths = data.get("auths") or {}
        result: dict[str, dict[str, str]] = {}
        for host, entry in auths.items():
            if not isinstance(entry, dict):
                continue
            auth_b64 = entry.get("auth")
            if auth_b64:
                try:
                    decoded = base64.b64decode(auth_b64).decode("utf-8")
                    if ":" in decoded:
                        username, password = decoded.split(":", 1)
                        result[host] = {"username": username, "password": password}
                except Exception:
                    continue
            elif entry.get("username") and entry.get("password"):
                result[host] = {
                    "username": str(entry["username"]),
                    "password": str(entry["password"]),
                }
        return result
    return {}


def match_registry_auth(registry: str, auths: dict[str, dict[str, str]]) -> dict[str, str] | None:
    """Find credentials matching a registry host in docker config auths."""
    if not auths:
        return None
    norm = registry.lower()
    candidates = [norm]
    if norm in ("docker.io", "registry-1.docker.io", "index.docker.io"):
        candidates.extend(
            [
                "https://index.docker.io/v1/",
                "https://index.docker.io/v2/",
                "index.docker.io",
                "registry-1.docker.io",
                "docker.io",
            ]
        )
    for key, creds in auths.items():
        k = key.lower().rstrip("/")
        k_host = urllib.parse.urlparse(k if "://" in k else f"https://{k}").netloc or k
        for cand in candidates:
            c = cand.lower().rstrip("/")
            c_host = urllib.parse.urlparse(c if "://" in c else f"https://{c}").netloc or c
            if k == c or k_host == c_host:
                return creds
    return None


class DockerClient:
    """Minimal Docker Engine REST API client using Python stdlib only."""

    def __init__(self, host: str | None = None, timeout: float = 60.0) -> None:
        self.host = host or os.environ.get("DOCKER_HOST") or "unix:///var/run/docker.sock"
        self.timeout = timeout
        self._mode: str
        self._socket_path: str | None = None
        self._tcp_host: str | None = None
        self._tcp_port: int | None = None

        if self.host.startswith("unix://"):
            self._mode = "unix"
            self._socket_path = self.host[len("unix://") :]
        elif self.host.startswith("http://") or self.host.startswith("tcp://"):
            parsed = urllib.parse.urlparse(self.host.replace("tcp://", "http://", 1))
            self._mode = "tcp"
            self._tcp_host = parsed.hostname or "127.0.0.1"
            self._tcp_port = parsed.port or 2375
        elif self.host.startswith("/"):
            self._mode = "unix"
            self._socket_path = self.host
        else:
            raise ValueError(f"Unsupported DOCKER_HOST: {self.host}")

    def _connect(self, timeout: float | None = None) -> http.client.HTTPConnection:
        eff_timeout = self.timeout if timeout is None else timeout
        if self._mode == "unix":
            assert self._socket_path is not None
            return _UnixHTTPConnection(self._socket_path, timeout=eff_timeout)
        assert self._tcp_host is not None and self._tcp_port is not None
        return http.client.HTTPConnection(self._tcp_host, self._tcp_port, timeout=eff_timeout)

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        expected_statuses: tuple[int, ...] = (200, 201, 204),
        stream_json_lines: bool = False,
    ) -> Any:
        if params:
            query = urllib.parse.urlencode(
                {k: v for k, v in params.items() if v is not None}, doseq=True
            )
            if query:
                path = f"{path}?{query}"

        req_headers: dict[str, str] = {"Host": "docker"}
        if headers:
            req_headers.update(headers)

        payload: bytes | None = None
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/json")

        conn = self._connect(timeout=timeout)
        try:
            conn.request(method, path, body=payload, headers=req_headers)
            resp = conn.getresponse()

            if stream_json_lines and resp.status in expected_statuses:
                events: list[dict[str, Any]] = []
                while True:
                    raw_line = resp.readline()
                    if not raw_line:
                        break
                    line = raw_line.decode("utf-8", errors="replace").strip()
                    if not line:
                        continue
                    try:
                        evt = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    events.append(evt)
                    if "error" in evt or "errorDetail" in evt:
                        err = evt.get("error") or (evt.get("errorDetail") or {}).get("message") or line
                        raise DockerAPIError(500, str(err), method, path)
                return events

            raw = resp.read()
            text = raw.decode("utf-8", errors="replace").strip()

            if resp.status not in expected_statuses:
                msg = text
                if text:
                    try:
                        parsed = json.loads(text)
                        if isinstance(parsed, dict) and parsed.get("message"):
                            msg = str(parsed["message"])
                    except Exception:
                        pass
                raise DockerAPIError(resp.status, msg or resp.reason, method, path)

            if not text:
                return None
            content_type = resp.getheader("Content-Type", "")
            if "json" in content_type or text.startswith("{") or text.startswith("["):
                try:
                    return json.loads(text)
                except Exception:
                    return text
            return text
        except OSError as exc:
            raise DockerAPIError(0, f"无法连接 Docker ({self.host}): {exc}", method, path) from exc
        finally:
            conn.close()

    # ── System ────────────────────────────────────────────────────────────

    def ping(self) -> bool:
        try:
            self._request("GET", "/_ping", expected_statuses=(200,), timeout=5.0)
            return True
        except DockerAPIError:
            return False

    def version(self) -> dict[str, Any]:
        return self._request("GET", "/version", timeout=10.0) or {}

    # ── Containers ────────────────────────────────────────────────────────

    def list_containers(self, all_containers: bool = True) -> list[dict[str, Any]]:
        params = {"all": "1" if all_containers else "0"}
        return self._request("GET", "/containers/json", params=params) or []

    def inspect_container(self, container_id: str) -> dict[str, Any]:
        cid = urllib.parse.quote(container_id, safe="")
        return self._request("GET", f"/containers/{cid}/json")

    def stop_container(self, container_id: str, timeout: int = 30) -> None:
        cid = urllib.parse.quote(container_id, safe="")
        self._request(
            "POST",
            f"/containers/{cid}/stop",
            params={"t": max(0, int(timeout))},
            timeout=max(30.0, float(timeout) + 20.0),
            expected_statuses=(204, 304),
        )

    def rename_container(self, container_id: str, new_name: str) -> None:
        cid = urllib.parse.quote(container_id, safe="")
        self._request(
            "POST",
            f"/containers/{cid}/rename",
            params={"name": new_name},
            expected_statuses=(204,),
        )

    def create_container(
        self,
        name: str,
        payload: dict[str, Any],
        platform: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"name": name}
        if platform:
            params["platform"] = platform
        return self._request(
            "POST",
            "/containers/create",
            params=params,
            body=payload,
            expected_statuses=(201,),
        )

    def start_container(self, container_id: str) -> None:
        cid = urllib.parse.quote(container_id, safe="")
        self._request(
            "POST",
            f"/containers/{cid}/start",
            expected_statuses=(204, 304),
        )

    def remove_container(self, container_id: str, force: bool = False, v: bool = False) -> None:
        cid = urllib.parse.quote(container_id, safe="")
        self._request(
            "DELETE",
            f"/containers/{cid}",
            params={"force": "1" if force else "0", "v": "1" if v else "0"},
            expected_statuses=(204,),
        )

    # ── Networks ──────────────────────────────────────────────────────────

    def connect_network(
        self,
        network_id_or_name: str,
        container_id: str,
        endpoint_config: dict[str, Any] | None = None,
    ) -> None:
        nid = urllib.parse.quote(network_id_or_name, safe="")
        body: dict[str, Any] = {"Container": container_id}
        if endpoint_config:
            body["EndpointConfig"] = endpoint_config
        self._request(
            "POST",
            f"/networks/{nid}/connect",
            body=body,
            expected_statuses=(200, 204),
        )

    def disconnect_network(
        self,
        network_id_or_name: str,
        container_id: str,
        force: bool = False,
    ) -> None:
        nid = urllib.parse.quote(network_id_or_name, safe="")
        self._request(
            "POST",
            f"/networks/{nid}/disconnect",
            body={"Container": container_id, "Force": force},
            expected_statuses=(200, 204),
        )

    # ── Images ────────────────────────────────────────────────────────────

    def list_images(self, all_images: bool = False) -> list[dict[str, Any]]:
        params = {"all": "1" if all_images else "0"}
        return self._request("GET", "/images/json", params=params) or []

    def inspect_image(self, image_id_or_ref: str) -> dict[str, Any]:
        ref = urllib.parse.quote(image_id_or_ref, safe="")
        return self._request("GET", f"/images/{ref}/json")

    def pull_image(
        self,
        from_image: str,
        tag: str = "latest",
        *,
        registry_auth: dict[str, str] | None = None,
        platform: str | None = None,
        timeout: float = 600.0,
    ) -> list[dict[str, Any]]:
        headers: dict[str, str] = {}
        if registry_auth:
            token = base64.b64encode(json.dumps(registry_auth).encode("utf-8")).decode("ascii")
            headers["X-Registry-Auth"] = token
        params: dict[str, Any] = {"fromImage": from_image, "tag": tag}
        if platform:
            params["platform"] = platform
        return (
            self._request(
                "POST",
                "/images/create",
                params=params,
                headers=headers,
                timeout=timeout,
                expected_statuses=(200,),
                stream_json_lines=True,
            )
            or []
        )

    def delete_image(
        self,
        image_id_or_ref: str,
        *,
        force: bool = False,
        noprune: bool = False,
    ) -> list[dict[str, Any]]:
        ref = urllib.parse.quote(image_id_or_ref, safe="")
        result = self._request(
            "DELETE",
            f"/images/{ref}",
            params={"force": "1" if force else "0", "noprune": "1" if noprune else "0"},
            expected_statuses=(200,),
        )
        return result if isinstance(result, list) else []

    def prune_images(self, dangling_only: bool = True) -> dict[str, Any]:
        filters = json.dumps({"dangling": ["true" if dangling_only else "false"]})
        return (
            self._request(
                "POST",
                "/images/prune",
                params={"filters": filters},
                expected_statuses=(200,),
                timeout=120.0,
            )
            or {}
        )

    def get_distribution(
        self,
        image_ref: str,
        *,
        registry_auth: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        headers: dict[str, str] = {}
        if registry_auth:
            token = base64.b64encode(json.dumps(registry_auth).encode("utf-8")).decode("ascii")
            headers["X-Registry-Auth"] = token
        ref = urllib.parse.quote(image_ref, safe="")
        return (
            self._request(
                "GET",
                f"/distribution/{ref}/json",
                headers=headers,
                timeout=20.0,
                expected_statuses=(200,),
            )
            or {}
        )
