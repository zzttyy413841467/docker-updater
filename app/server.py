"""HTTP REST API and Web UI server (zero external dependencies)."""

from __future__ import annotations

import base64
import hmac
import json
import logging
import mimetypes
import sqlite3
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import __version__
from .config import Database
from .docker_client import DockerAPIError
from .notifier import send_notifications
from .scheduler import Scheduler
from .updater import UpdaterEngine

logger = logging.getLogger("docker_updater.server")

STATIC_DIR = Path(__file__).resolve().parent / "static"
_SECRET_FIELDS = {"auth_password", "telegram_bot_token"}


def create_server(
    host: str,
    port: int,
    db: Database,
    engine: UpdaterEngine,
    scheduler: Scheduler | None = None,
) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer instance."""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            logger.debug("%s - %s", self.address_string(), format % args)

        # ── Helpers ───────────────────────────────────────────────────────

        def _send_bytes(
            self,
            status: int,
            data: bytes,
            content_type: str = "application/octet-stream",
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def _send_json(self, status: int, payload: Any) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, raw, "application/json; charset=utf-8")

        def _read_json(self) -> dict[str, Any]:
            length_hdr = self.headers.get("Content-Length") or "0"
            try:
                length = int(length_hdr)
            except ValueError:
                return {}
            if length <= 0:
                return {}
            if length > 2 * 1024 * 1024:
                raise ValueError("请求体过大")
            raw = self.rfile.read(length)
            if not raw:
                return {}
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("JSON 请求体必须是对象")
            return parsed

        def _check_auth(self) -> bool:
            settings = db.get_settings()
            username = str(settings.get("auth_username") or "")
            password = str(settings.get("auth_password") or "")
            if not password:
                return True
            auth_hdr = self.headers.get("Authorization") or ""
            if auth_hdr.startswith("Basic "):
                try:
                    decoded = base64.b64decode(auth_hdr[6:].strip()).decode("utf-8")
                    if ":" in decoded:
                        u, p = decoded.split(":", 1)
                        user_ok = (not username) or hmac.compare_digest(u, username)
                        pass_ok = hmac.compare_digest(p, password)
                        if user_ok and pass_ok:
                            return True
                except Exception:
                    pass
            self._send_bytes(
                401,
                json.dumps({"error": "需要身份验证"}, ensure_ascii=False).encode("utf-8"),
                "application/json; charset=utf-8",
                extra_headers={"WWW-Authenticate": 'Basic realm="Docker Updater"'},
            )
            return False

        def _sanitize_settings(self, settings: dict[str, Any]) -> dict[str, Any]:
            out = dict(settings)
            for field in _SECRET_FIELDS:
                if out.get(field):
                    out[f"{field}_set"] = True
                    out[field] = "••••••••"
                else:
                    out[f"{field}_set"] = False
            return out

        def _serve_static(self, rel_path: str) -> None:
            if not rel_path or rel_path == "/":
                rel_path = "index.html"
            target = (STATIC_DIR / rel_path.lstrip("/")).resolve()
            if not str(target).startswith(str(STATIC_DIR.resolve())) or not target.is_file():
                self._send_json(404, {"error": "Not Found"})
                return
            mime, _ = mimetypes.guess_type(str(target))
            ctype = mime or "text/plain; charset=utf-8"
            if ctype.startswith("text/") or ctype == "application/javascript":
                ctype = f"{ctype}; charset=utf-8"
            self._send_bytes(200, target.read_bytes(), ctype)

        # ── Routing ───────────────────────────────────────────────────────

        def _route(self, method: str) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            query = urllib.parse.parse_qs(parsed.query)

            # Health probe stays unauthenticated
            if method == "GET" and path == "/api/health":
                self._send_json(200, {"status": "ok", "version": __version__})
                return

            if not self._check_auth():
                return

            # Static UI
            if not path.startswith("/api/"):
                if method == "GET":
                    self._serve_static(path)
                else:
                    self._send_json(405, {"error": "Method Not Allowed"})
                return

            try:
                # ── Status ──
                if method == "GET" and path == "/api/status":
                    docker_ok = engine.docker.ping()
                    docker_ver = None
                    if docker_ok:
                        try:
                            docker_ver = engine.docker.version().get("Version")
                        except DockerAPIError:
                            pass
                    settings = db.get_settings()
                    stats = db.get_history_stats()
                    self._send_json(
                        200,
                        {
                            "version": __version__,
                            "docker_connected": docker_ok,
                            "docker_version": docker_ver,
                            "docker_host": engine.docker.host,
                            "busy": engine.busy,
                            "current_task": engine.current_task,
                            "dry_run": bool(settings.get("dry_run", False)),
                            "watch_policy": settings.get("watch_policy", "whitelist"),
                            "scheduler": scheduler.status() if scheduler else None,
                            "stats": stats,
                        },
                    )
                    return

                # ── Containers ──
                if method == "GET" and path == "/api/containers":
                    items = engine.list_containers_view()
                    self._send_json(200, {"containers": items})
                    return

                if path.startswith("/api/containers/"):
                    rest = path[len("/api/containers/") :]
                    parts = rest.split("/")
                    cname = urllib.parse.unquote(parts[0])
                    action = parts[1] if len(parts) > 1 else ""

                    if method == "PUT" and action == "watch":
                        body = self._read_json()
                        watched = bool(body.get("watched", False))
                        mode = str(body.get("mode", "auto"))
                        strategy = str(body.get("strategy", "auto"))
                        note = str(body.get("note", ""))
                        cfg = db.set_container_config(
                            cname, watched=watched, mode=mode, strategy=strategy, note=note
                        )
                        self._send_json(200, cfg)
                        return

                    if method == "DELETE" and action == "watch":
                        removed = db.delete_container_config(cname)
                        self._send_json(200, {"deleted": removed})
                        return

                    if method == "POST" and action == "check":
                        body = self._read_json()
                        allow_pull = bool(body.get("allow_pull_fallback", False))
                        res = engine.check_all(
                            container_name=cname,
                            allow_pull_fallback=allow_pull,
                            trigger_source="manual_single",
                        )
                        self._send_json(200, res)
                        return

                    if method == "POST" and action == "update":
                        body = self._read_json()
                        dry_run = body.get("dry_run") if "dry_run" in body else None
                        res = engine.update_container(
                            cname,
                            trigger_source="manual",
                            dry_run=dry_run,
                        )
                        self._send_json(200, res)
                        return

                # ── Bulk actions ──
                if method == "POST" and path == "/api/check":
                    body = self._read_json()
                    only_watched = bool(body.get("only_watched", False))
                    allow_pull = bool(body.get("allow_pull_fallback", False))
                    res = engine.check_all(
                        only_watched=only_watched,
                        allow_pull_fallback=allow_pull,
                        trigger_source="manual",
                    )
                    self._send_json(200, res)
                    return

                if method == "POST" and path == "/api/update":
                    body = self._read_json()
                    only_with_update = bool(body.get("only_with_update", False))
                    dry_run = body.get("dry_run") if "dry_run" in body else None
                    res = engine.run_watched_updates(
                        trigger_source="manual",
                        only_with_update=only_with_update,
                        dry_run=dry_run,
                    )
                    self._send_json(200, res)
                    return

                if method == "POST" and path == "/api/images/prune":
                    res = engine.prune_dangling_images(trigger_source="manual")
                    self._send_json(200, res)
                    return

                # ── Watch rules ──
                if method == "GET" and path == "/api/rules":
                    rules = db.list_rules()
                    containers = []
                    try:
                        containers = engine.docker.list_containers(all_containers=True)
                    except DockerAPIError:
                        pass
                    for r in rules:
                        r["match_count"] = 0
                        if containers:
                            try:
                                r["match_count"] = len(engine.preview_rule_matches(r["pattern"]))
                            except DockerAPIError:
                                pass
                    self._send_json(200, {"rules": rules})
                    return

                if method == "POST" and path == "/api/rules/preview":
                    body = self._read_json()
                    pattern = str(body.get("pattern") or "")
                    matches = engine.preview_rule_matches(pattern) if pattern.strip() else []
                    self._send_json(200, {"pattern": pattern, "matches": matches})
                    return

                if method == "POST" and path == "/api/rules":
                    body = self._read_json()
                    rule = db.add_rule(
                        pattern=str(body.get("pattern") or ""),
                        action=str(body.get("action") or "watch"),
                        mode=str(body.get("mode") or "auto"),
                        enabled=bool(body.get("enabled", True)),
                        note=str(body.get("note") or ""),
                    )
                    self._send_json(201, rule)
                    return

                if path.startswith("/api/rules/"):
                    rid_str = path[len("/api/rules/") :]
                    rid = int(rid_str)
                    if method == "PUT":
                        body = self._read_json()
                        updated = db.update_rule(rid, body)
                        if updated is None:
                            self._send_json(404, {"error": "规则不存在"})
                            return
                        self._send_json(200, updated)
                        return
                    if method == "DELETE":
                        deleted = db.delete_rule(rid)
                        if not deleted:
                            self._send_json(404, {"error": "规则不存在"})
                            return
                        self._send_json(200, {"deleted": True})
                        return

                # ── History ──
                if method == "GET" and path == "/api/history":
                    limit = int((query.get("limit") or ["100"])[0])
                    cname = (query.get("container") or [None])[0]
                    status_f = (query.get("status") or [None])[0]
                    items = db.list_history(limit=limit, container_name=cname, status=status_f)
                    self._send_json(200, {"history": items, "stats": db.get_history_stats()})
                    return

                if method == "DELETE" and path == "/api/history":
                    count = db.clear_history()
                    self._send_json(200, {"deleted": count})
                    return

                # ── Settings ──
                if method == "GET" and path == "/api/settings":
                    self._send_json(200, self._sanitize_settings(db.get_settings()))
                    return

                if method == "PUT" and path == "/api/settings":
                    body = self._read_json()
                    cleaned: dict[str, Any] = {}
                    for k, v in body.items():
                        if k.endswith("_set"):
                            continue
                        if k in _SECRET_FIELDS and v == "••••••••":
                            continue
                        cleaned[k] = v
                    updated = db.update_settings(cleaned)
                    self._send_json(200, self._sanitize_settings(updated))
                    return

                if method == "POST" and path == "/api/notify/test":
                    settings = db.get_settings()
                    res = send_notifications(
                        settings,
                        event="test",
                        title="✅ Docker Updater 测试通知",
                        message="如果您收到这条消息，说明通知渠道配置正确。",
                    )
                    if not res:
                        self._send_json(400, {"error": "尚未配置任何通知渠道"})
                        return
                    self._send_json(200, {"results": res})
                    return

                self._send_json(404, {"error": f"未知接口: {path}"})

            except sqlite3.IntegrityError:
                self._send_json(409, {"error": "该匹配规则已存在"})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            except RuntimeError as exc:
                self._send_json(409, {"error": str(exc)})
            except DockerAPIError as exc:
                self._send_json(502, {"error": str(exc)})
            except Exception as exc:
                logger.exception("API error on %s %s", method, path)
                self._send_json(500, {"error": f"内部错误: {exc}"})

        def do_GET(self) -> None:
            self._route("GET")

        def do_POST(self) -> None:
            self._route("POST")

        def do_PUT(self) -> None:
            self._route("PUT")

        def do_DELETE(self) -> None:
            self._route("DELETE")

    return ThreadingHTTPServer((host, port), Handler)
