"""Core update engine: watch resolution, digest check, safe recreate, rollback, cleanup."""

from __future__ import annotations

import logging
import os
import re
import socket
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import Database, utc_now_iso
from .docker_client import DockerAPIError, DockerClient, load_docker_auth_config, match_registry_auth
from .notifier import send_notifications
from .registry import extract_local_digests, fetch_remote_digest, match_image_pattern, parse_image_ref

logger = logging.getLogger("docker_updater.engine")

_READONLY_ENDPOINT_FIELDS = {
    "NetworkID",
    "EndpointID",
    "Gateway",
    "IPAddress",
    "IPPrefixLen",
    "IPv6Gateway",
    "GlobalIPv6Address",
    "GlobalIPv6PrefixLen",
    "MacAddress",
}

_HEX_ID_RE = re.compile(r"^[0-9a-f]{12,64}$")


def format_bytes(num_bytes: int) -> str:
    value = float(max(0, num_bytes))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024.0 or unit == "TB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024.0
    return f"{int(num_bytes)} B"


def _strip_leading_slash(name: str) -> str:
    return name[1:] if name.startswith("/") else name


def _clean_endpoint_config(
    endpoint: dict[str, Any] | None,
    old_short_id: str,
) -> dict[str, Any]:
    if not endpoint:
        return {}
    cleaned: dict[str, Any] = {}
    for k, v in endpoint.items():
        if k in _READONLY_ENDPOINT_FIELDS or v is None:
            continue
        if k == "Aliases" and isinstance(v, list):
            aliases = [a for a in v if a and a != old_short_id]
            if aliases:
                cleaned["Aliases"] = aliases
            continue
        if k == "IPAMConfig" and isinstance(v, dict):
            ipam = {ik: iv for ik, iv in v.items() if iv}
            if ipam:
                cleaned["IPAMConfig"] = ipam
            continue
        cleaned[k] = v
    return cleaned


def build_create_payload(
    inspect_data: dict[str, Any],
    image_ref: str,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Build a Docker POST /containers/create body from container inspect output.

    Returns (create_payload, extra_networks_to_connect).
    Only the primary network is placed in NetworkingConfig; any additional networks
    are returned separately so callers attach them via POST /networks/{net}/connect.
    """
    old_id = inspect_data.get("Id") or ""
    old_short_id = old_id[:12]

    raw_config = inspect_data.get("Config") or {}
    config: dict[str, Any] = {}
    for k, v in raw_config.items():
        if v is None:
            continue
        if k == "Hostname" and old_short_id and v == old_short_id:
            # Let Docker generate a fresh hostname for auto-generated hostnames
            continue
        config[k] = v
    config["Image"] = image_ref

    raw_host_config = inspect_data.get("HostConfig") or {}
    host_config: dict[str, Any] = {}
    for k, v in raw_host_config.items():
        if v is None:
            continue
        if k == "Links" and not v:
            continue
        host_config[k] = v

    # Deduplicate HostConfig.Mounts vs HostConfig.Binds by Target/Destination
    binds = host_config.get("Binds") or []
    bind_dests: set[str] = set()
    for b in binds:
        parts = str(b).split(":")
        if len(parts) >= 2:
            bind_dests.add(parts[1])
    if "Mounts" in host_config and isinstance(host_config["Mounts"], list) and bind_dests:
        host_config["Mounts"] = [
            m for m in host_config["Mounts"] if m.get("Target") not in bind_dests
        ]

    # Separate primary vs extra networks
    network_mode = str(host_config.get("NetworkMode") or "")
    networks = (inspect_data.get("NetworkSettings") or {}).get("Networks") or {}
    primary_net: str | None = None
    extra_networks: dict[str, dict[str, Any]] = {}

    special_mode = network_mode in ("host", "none") or network_mode.startswith("container:")
    if not special_mode and networks:
        if network_mode in networks:
            primary_net = network_mode
        else:
            primary_net = next(iter(networks.keys()))

        for net_name, net_cfg in networks.items():
            cleaned = _clean_endpoint_config(net_cfg, old_short_id)
            if net_name != primary_net:
                extra_networks[net_name] = cleaned

    payload: dict[str, Any] = dict(config)
    payload["HostConfig"] = host_config

    if primary_net:
        cleaned_primary = _clean_endpoint_config(networks.get(primary_net), old_short_id)
        payload["NetworkingConfig"] = {
            "EndpointsConfig": {primary_net: cleaned_primary}
        }

    return payload, extra_networks


def resolve_compose_info(labels: dict[str, str] | None) -> dict[str, Any] | None:
    """Extract Docker Compose metadata from container labels if available."""
    if not labels:
        return None
    project = labels.get("com.docker.compose.project")
    service = labels.get("com.docker.compose.service")
    if not project or not service:
        return None
    working_dir = labels.get("com.docker.compose.project.working_dir") or ""
    raw_files = labels.get("com.docker.compose.project.config_files") or ""
    config_files = [f.strip() for f in raw_files.split(",") if f.strip()]
    files_exist = bool(config_files) and all(os.path.isfile(f) for f in config_files)
    return {
        "project": project,
        "service": service,
        "working_dir": working_dir,
        "config_files": config_files,
        "files_exist": files_exist,
    }


def is_self_container(inspect_or_list: dict[str, Any]) -> bool:
    """Detect if a container is this updater itself to prevent self-termination."""
    labels = (
        (inspect_or_list.get("Config") or {}).get("Labels")
        if "Config" in inspect_or_list
        else inspect_or_list.get("Labels")
    ) or {}
    if str(labels.get("docker-updater.self", "")).lower() in ("1", "true", "yes"):
        return True
    cid = inspect_or_list.get("Id") or ""
    if not cid:
        return False
    hostname = os.environ.get("HOSTNAME") or socket.gethostname()
    if hostname and _HEX_ID_RE.match(hostname.lower()) and cid.startswith(hostname.lower()):
        return True
    return False


class UpdaterEngine:
    """Manages container discovery, watch policies, update checks, recreations, and cleanup."""

    def __init__(
        self,
        db: Database,
        docker_client: DockerClient | None = None,
        *,
        registry_checker: Any = fetch_remote_digest,
        docker_config_path: str | None = None,
    ) -> None:
        self.db = db
        self.docker = docker_client or DockerClient()
        self.registry_checker = registry_checker
        self.docker_config_path = docker_config_path
        self._op_lock = threading.Lock()
        self._running_task: str | None = None

    @property
    def busy(self) -> bool:
        return self._op_lock.locked()

    @property
    def current_task(self) -> str | None:
        return self._running_task

    def _get_auths(self) -> dict[str, dict[str, str]]:
        return load_docker_auth_config(self.docker_config_path)

    # ── Watch Resolution ──────────────────────────────────────────────────

    def resolve_watch_decision(
        self,
        container_name: str,
        image_ref: str,
        *,
        settings: dict[str, Any] | None = None,
        container_configs: dict[str, dict[str, Any]] | None = None,
        rules: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Determine whether a container is watched, its mode, strategy, and source."""
        settings = settings if settings is not None else self.db.get_settings()
        container_configs = (
            container_configs
            if container_configs is not None
            else self.db.list_container_configs()
        )
        rules = rules if rules is not None else self.db.list_rules()

        policy = settings.get("watch_policy", "whitelist")
        default_mode = settings.get("default_mode", "auto")
        default_strategy = settings.get("recreate_strategy", "auto")

        # 1. Explicit per-container override has highest priority
        cfg = container_configs.get(container_name)
        if cfg is not None:
            return {
                "watched": bool(cfg["watched"]),
                "mode": cfg.get("mode") or default_mode,
                "strategy": cfg.get("strategy") or default_strategy,
                "source": "container",
                "matched_rule": None,
                "note": cfg.get("note", ""),
            }

        # 2. Enabled image pattern rules (ignore rules take precedence over watch rules)
        matched_watch: dict[str, Any] | None = None
        for rule in rules:
            if not rule.get("enabled", True):
                continue
            if match_image_pattern(image_ref, rule["pattern"]):
                if rule["action"] == "ignore":
                    return {
                        "watched": False,
                        "mode": rule.get("mode") or default_mode,
                        "strategy": default_strategy,
                        "source": "rule",
                        "matched_rule": rule["pattern"],
                        "note": rule.get("note", ""),
                    }
                if matched_watch is None:
                    matched_watch = rule

        if matched_watch is not None:
            return {
                "watched": True,
                "mode": matched_watch.get("mode") or default_mode,
                "strategy": default_strategy,
                "source": "rule",
                "matched_rule": matched_watch["pattern"],
                "note": matched_watch.get("note", ""),
            }

        # 3. Default policy fallback
        return {
            "watched": policy == "blacklist",
            "mode": default_mode,
            "strategy": default_strategy,
            "source": "policy",
            "matched_rule": None,
            "note": "",
        }

    def list_containers_view(self) -> list[dict[str, Any]]:
        """Return enriched list of Docker containers combined with watch config and check state."""
        settings = self.db.get_settings()
        container_configs = self.db.list_container_configs()
        rules = self.db.list_rules()
        states = self.db.list_container_states()

        raw_containers = self.docker.list_containers(all_containers=True)
        images_by_id: dict[str, dict[str, Any]] = {}
        try:
            for img in self.docker.list_images(all_images=False):
                images_by_id[img.get("Id", "")] = img
        except DockerAPIError:
            pass

        items: list[dict[str, Any]] = []
        for c in raw_containers:
            names = c.get("Names") or []
            name = _strip_leading_slash(names[0]) if names else (c.get("Id") or "")[:12]
            image_ref = c.get("Image") or ""
            image_id = c.get("ImageID") or ""
            labels = c.get("Labels") or {}
            state_str = c.get("State") or ""
            status_str = c.get("Status") or ""

            try:
                parsed = parse_image_ref(image_ref)
                is_pinned = parsed.is_pinned
                tag = parsed.tag
                repo = parsed.raw_repo
            except ValueError:
                is_pinned = "@sha256:" in image_ref
                tag = ""
                repo = image_ref

            decision = self.resolve_watch_decision(
                name,
                image_ref,
                settings=settings,
                container_configs=container_configs,
                rules=rules,
            )
            st = states.get(name) or {}
            img_info = images_by_id.get(image_id) or {}
            compose = resolve_compose_info(labels)
            self_flag = is_self_container(c)

            items.append(
                {
                    "id": c.get("Id") or "",
                    "short_id": (c.get("Id") or "")[:12],
                    "name": name,
                    "image": image_ref,
                    "repository": repo,
                    "tag": tag,
                    "image_id": image_id,
                    "short_image_id": image_id.replace("sha256:", "")[:12],
                    "image_size": int(img_info.get("Size") or 0),
                    "is_pinned": is_pinned,
                    "state": state_str,
                    "running": state_str == "running",
                    "status": status_str,
                    "created": c.get("Created") or 0,
                    "is_self": self_flag,
                    "compose": compose,
                    "watched": decision["watched"],
                    "mode": decision["mode"],
                    "strategy": decision["strategy"],
                    "watch_source": decision["source"],
                    "matched_rule": decision["matched_rule"],
                    "note": decision["note"],
                    "last_checked_at": st.get("last_checked_at"),
                    "last_check_status": st.get("last_check_status"),
                    "update_available": bool(st.get("update_available", False))
                    and st.get("local_image_id") == image_id,
                    "remote_digest": st.get("remote_digest"),
                    "local_digest": st.get("local_digest"),
                    "last_error": st.get("last_error"),
                    "last_updated_at": st.get("last_updated_at"),
                }
            )

        items.sort(key=lambda x: (not x["watched"], not x["update_available"], x["name"].lower()))
        return items

    def preview_rule_matches(self, pattern: str) -> list[dict[str, str]]:
        """Return current containers whose image matches the given pattern."""
        matches: list[dict[str, str]] = []
        for c in self.docker.list_containers(all_containers=True):
            names = c.get("Names") or []
            name = _strip_leading_slash(names[0]) if names else (c.get("Id") or "")[:12]
            image_ref = c.get("Image") or ""
            if match_image_pattern(image_ref, pattern):
                matches.append({"name": name, "image": image_ref})
        return matches

    # ── Checking for Updates ──────────────────────────────────────────────

    def _check_single_container(
        self,
        container_summary: dict[str, Any],
        settings: dict[str, Any],
        auths: dict[str, dict[str, str]],
        *,
        allow_pull_fallback: bool = False,
    ) -> dict[str, Any]:
        names = container_summary.get("Names") or []
        name = _strip_leading_slash(names[0]) if names else (container_summary.get("Id") or "")[:12]
        cid = container_summary.get("Id") or name
        image_ref = container_summary.get("Image") or ""
        local_image_id = container_summary.get("ImageID") or ""
        now = utc_now_iso()

        # Skip digest-pinned or image-ID-only containers
        if image_ref.startswith("sha256:") or "@sha256:" in image_ref:
            if settings.get("skip_pinned_digest", True):
                self.db.save_container_state(
                    name,
                    last_checked_at=now,
                    last_check_status="skipped_pinned",
                    local_image_id=local_image_id,
                    update_available=False,
                    last_error=None,
                )
                return {
                    "container": name,
                    "image": image_ref,
                    "status": "skipped_pinned",
                    "update_available": False,
                    "message": "镜像已固定 digest 或使用镜像 ID，已跳过",
                }

        try:
            parsed = parse_image_ref(image_ref)
        except ValueError as exc:
            self.db.save_container_state(
                name,
                last_checked_at=now,
                last_check_status="error",
                local_image_id=local_image_id,
                update_available=False,
                last_error=str(exc),
            )
            return {
                "container": name,
                "image": image_ref,
                "status": "error",
                "update_available": False,
                "message": f"无法解析镜像名称: {exc}",
            }

        try:
            img_info = self.docker.inspect_image(local_image_id or image_ref)
        except DockerAPIError as exc:
            self.db.save_container_state(
                name,
                last_checked_at=now,
                last_check_status="error",
                local_image_id=local_image_id,
                update_available=False,
                last_error=str(exc),
            )
            return {
                "container": name,
                "image": image_ref,
                "status": "error",
                "update_available": False,
                "message": f"读取本地镜像失败: {exc.message}",
            }

        local_digests = extract_local_digests(img_info)
        local_digest = next(iter(local_digests), None)
        auth = match_registry_auth(parsed.registry, auths)

        # Strategy 1: Fast Registry v2 HEAD digest check
        if settings.get("use_registry_check", True) and self.registry_checker is not None:
            remote_digest: str | None = None
            reg_error: str | None = None
            try:
                remote_digest = self.registry_checker(image_ref, auth=auth)
            except Exception as exc:
                reg_error = str(exc)

            if remote_digest:
                if remote_digest in local_digests:
                    self.db.save_container_state(
                        name,
                        last_checked_at=now,
                        last_check_status="up_to_date",
                        local_image_id=local_image_id,
                        local_digest=remote_digest,
                        remote_digest=remote_digest,
                        update_available=False,
                        last_error=None,
                    )
                    return {
                        "container": name,
                        "image": image_ref,
                        "status": "up_to_date",
                        "update_available": False,
                        "local_digest": remote_digest,
                        "remote_digest": remote_digest,
                        "message": "已是最新版本",
                    }
                # Digests differ (or local image has no RepoDigests)
                self.db.save_container_state(
                    name,
                    last_checked_at=now,
                    last_check_status="update_available",
                    local_image_id=local_image_id,
                    local_digest=local_digest,
                    remote_digest=remote_digest,
                    update_available=True,
                    last_error=None,
                )
                return {
                    "container": name,
                    "image": image_ref,
                    "status": "update_available",
                    "update_available": True,
                    "local_digest": local_digest,
                    "remote_digest": remote_digest,
                    "message": "发现新版本",
                }

            # Fallback to Docker Engine /distribution/{name}/json
            try:
                dist = self.docker.get_distribution(parsed.full_ref, registry_auth=auth)
                dist_digest = ((dist.get("Descriptor") or {}).get("digest") or "").strip()
                if dist_digest:
                    has_update = dist_digest not in local_digests
                    self.db.save_container_state(
                        name,
                        last_checked_at=now,
                        last_check_status="update_available" if has_update else "up_to_date",
                        local_image_id=local_image_id,
                        local_digest=local_digest,
                        remote_digest=dist_digest,
                        update_available=has_update,
                        last_error=None,
                    )
                    return {
                        "container": name,
                        "image": image_ref,
                        "status": "update_available" if has_update else "up_to_date",
                        "update_available": has_update,
                        "local_digest": local_digest,
                        "remote_digest": dist_digest,
                        "message": "发现新版本" if has_update else "已是最新版本",
                    }
            except DockerAPIError:
                pass

            if not allow_pull_fallback:
                err_msg = reg_error or "仓库未返回 digest（可能是本地自建镜像或私有仓库限制）"
                self.db.save_container_state(
                    name,
                    last_checked_at=now,
                    last_check_status="unknown",
                    local_image_id=local_image_id,
                    local_digest=local_digest,
                    update_available=False,
                    last_error=err_msg,
                )
                return {
                    "container": name,
                    "image": image_ref,
                    "status": "unknown",
                    "update_available": False,
                    "message": err_msg,
                }

        # Strategy 2: Pull-based check when registry HEAD is disabled or fallback allowed
        try:
            self.docker.pull_image(parsed.pull_repo, parsed.tag or "latest", registry_auth=auth)
            pulled_info = self.docker.inspect_image(parsed.full_ref)
            new_image_id = pulled_info.get("Id") or ""
            new_digests = extract_local_digests(pulled_info)
            new_digest = next(iter(new_digests), None)
            has_update = bool(new_image_id and new_image_id != local_image_id)
            self.db.save_container_state(
                name,
                last_checked_at=now,
                last_check_status="update_available" if has_update else "up_to_date",
                local_image_id=local_image_id,
                local_digest=local_digest,
                remote_digest=new_digest,
                update_available=has_update,
                last_error=None,
            )
            return {
                "container": name,
                "image": image_ref,
                "status": "update_available" if has_update else "up_to_date",
                "update_available": has_update,
                "new_image_id": new_image_id,
                "message": "拉取后发现新版本" if has_update else "拉取后确认已是最新版本",
            }
        except DockerAPIError as exc:
            self.db.save_container_state(
                name,
                last_checked_at=now,
                last_check_status="error",
                local_image_id=local_image_id,
                local_digest=local_digest,
                update_available=False,
                last_error=exc.message,
            )
            return {
                "container": name,
                "image": image_ref,
                "status": "error",
                "update_available": False,
                "message": f"检查失败: {exc.message}",
            }

    # ── Updating & Recreating ─────────────────────────────────────────────

    def _delete_old_image_if_unused(
        self,
        old_image_id: str,
        new_image_id: str,
        old_image_size: int = 0,
    ) -> tuple[bool, int, str]:
        """Delete old image only if no container references it."""
        if not old_image_id or old_image_id == new_image_id:
            return False, 0, "新旧镜像相同，无需删除"

        try:
            all_containers = self.docker.list_containers(all_containers=True)
        except DockerAPIError as exc:
            return False, 0, f"查询容器列表失败，未删除老镜像: {exc.message}"

        users = [
            _strip_leading_slash((c.get("Names") or [c.get("Id", "")[:12]])[0])
            for c in all_containers
            if c.get("ImageID") == old_image_id
        ]
        if users:
            return False, 0, f"老镜像仍被以下容器使用，已保留: {', '.join(users)}"

        try:
            resp = self.docker.delete_image(old_image_id, force=False, noprune=False)
            deleted_count = sum(1 for item in resp if isinstance(item, dict) and "Deleted" in item)
            reclaimed = old_image_size if deleted_count > 0 else 0
            return True, reclaimed, f"已删除老镜像 {old_image_id.replace('sha256:', '')[:12]}"
        except DockerAPIError as exc:
            return False, 0, f"删除老镜像失败: {exc.message}"

    def _wait_container_healthy(
        self,
        container_id: str,
        *,
        stability_wait: int = 3,
        healthcheck_timeout: int = 60,
    ) -> tuple[bool, str]:
        """Verify newly started container remains running (and healthy if healthcheck defined)."""
        if stability_wait > 0:
            time.sleep(stability_wait)

        deadline = time.monotonic() + max(0, healthcheck_timeout)
        while True:
            info = self.docker.inspect_container(container_id)
            state = info.get("State") or {}
            running = bool(state.get("Running", False))
            status = state.get("Status") or ""
            if not running:
                exit_code = state.get("ExitCode")
                err = state.get("Error") or ""
                return False, f"新容器未保持运行 (status={status}, exit_code={exit_code}) {err}".strip()

            health = state.get("Health")
            if not health:
                return True, "运行正常"

            health_status = (health.get("Status") or "").lower()
            if health_status == "healthy":
                return True, "健康检查通过"
            if health_status == "unhealthy":
                return False, "新容器健康检查失败 (unhealthy)"
            if time.monotonic() >= deadline:
                # Timed out while still 'starting'; treat as running warning rather than hard failure?
                # Better to fail safe only if clearly unhealthy; let user know.
                return False, f"等待健康检查超时 (当前状态: {health_status})"
            time.sleep(2)

    def _recreate_via_compose(
        self,
        compose: dict[str, Any],
        container_name: str,
    ) -> tuple[bool, str]:
        """Recreate a single compose service using `docker compose up -d --no-deps`."""
        cmd = ["docker", "compose"]
        for cfg_file in compose["config_files"]:
            cmd.extend(["-f", cfg_file])
        if compose.get("project"):
            cmd.extend(["-p", compose["project"]])
        cmd.extend(["up", "-d", "--no-deps", "--force-recreate", compose["service"]])

        cwd = compose.get("working_dir") if os.path.isdir(compose.get("working_dir") or "") else None
        try:
            proc = subprocess.run(
                cmd,
                cwd=cwd,
                capture_output=True,
                text=True,
                timeout=180,
            )
        except Exception as exc:
            return False, f"执行 docker compose 失败: {exc}"

        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            return False, f"docker compose 重建失败 (exit {proc.returncode}): {err}"
        return True, f"已通过 Compose 重建服务 {compose['service']}"

    def _recreate_via_api(
        self,
        old_inspect: dict[str, Any],
        container_name: str,
        image_ref: str,
        *,
        was_running: bool,
        stop_timeout: int,
        stability_wait: int,
        healthcheck_timeout: int,
    ) -> tuple[bool, str, str]:
        """Recreate container via Docker Engine API with automatic rollback on failure.

        Returns (ok, status_label, message).
        """
        old_id = old_inspect["Id"]
        backup_name = f"{container_name}__updater_bak_{int(time.time())}"
        new_id: str | None = None
        renamed = False
        stopped = False

        try:
            payload, extra_networks = build_create_payload(old_inspect, image_ref)

            if was_running:
                self.docker.stop_container(old_id, timeout=stop_timeout)
                stopped = True

            self.docker.rename_container(old_id, backup_name)
            renamed = True

            created = self.docker.create_container(container_name, payload)
            new_id = created.get("Id")
            if not new_id:
                raise DockerAPIError(500, "创建容器未返回 Id", "POST", "/containers/create")

            for net_name, net_cfg in extra_networks.items():
                self.docker.connect_network(net_name, new_id, net_cfg or None)

            if was_running:
                self.docker.start_container(new_id)
                ok, health_msg = self._wait_container_healthy(
                    new_id,
                    stability_wait=stability_wait,
                    healthcheck_timeout=healthcheck_timeout,
                )
                if not ok:
                    raise RuntimeError(health_msg)
            else:
                health_msg = "容器原为停止状态，已重建但未启动"

            # Remove backup container only after new one is confirmed healthy (NEVER delete volumes!)
            self.docker.remove_container(old_id, force=True, v=False)
            return True, "success", f"容器重建成功 ({health_msg})"

        except Exception as exc:
            err_msg = str(exc)
            logger.error("Recreate failed for %s: %s; attempting rollback", container_name, err_msg)
            rollback_notes: list[str] = []

            if new_id:
                try:
                    self.docker.remove_container(new_id, force=True, v=False)
                    rollback_notes.append("已移除失败的新容器")
                except Exception as rm_exc:
                    rollback_notes.append(f"移除失败新容器出错: {rm_exc}")

            if renamed:
                try:
                    self.docker.rename_container(old_id, container_name)
                    rollback_notes.append("已恢复原容器名称")
                except Exception as rn_exc:
                    rollback_notes.append(f"恢复原容器名称出错: {rn_exc}")

            if stopped and was_running:
                try:
                    self.docker.start_container(old_id)
                    rollback_notes.append("已重新启动原容器")
                except Exception as st_exc:
                    rollback_notes.append(f"重启原容器出错: {st_exc}")

            status = "rolled_back" if (renamed or stopped) else "failed"
            note_str = "；".join(rollback_notes)
            full_msg = f"重建失败: {err_msg}" + (f"（回滚: {note_str}）" if note_str else "")
            return False, status, full_msg

    def _update_single_container(
        self,
        container_name: str,
        *,
        trigger_source: str,
        force_pull: bool = True,
        override_strategy: str | None = None,
        dry_run: bool | None = None,
    ) -> dict[str, Any]:
        t0 = time.monotonic()
        settings = self.db.get_settings()
        is_dry_run = bool(settings.get("dry_run", False)) if dry_run is None else bool(dry_run)
        auths = self._get_auths()

        try:
            old_inspect = self.docker.inspect_container(container_name)
        except DockerAPIError as exc:
            msg = f"获取容器信息失败: {exc.message}"
            self.db.add_history(
                trigger_source=trigger_source,
                container_name=container_name,
                image_ref=None,
                action="update",
                status="failed",
                duration_ms=int((time.monotonic() - t0) * 1000),
                message=msg,
            )
            return {"container": container_name, "status": "failed", "message": msg}

        if is_self_container(old_inspect):
            msg = "已跳过 updater 自身容器以防止更新中断"
            self.db.add_history(
                trigger_source=trigger_source,
                container_name=container_name,
                image_ref=(old_inspect.get("Config") or {}).get("Image"),
                action="update",
                status="skipped",
                duration_ms=int((time.monotonic() - t0) * 1000),
                message=msg,
            )
            return {"container": container_name, "status": "skipped", "message": msg}

        image_ref = (old_inspect.get("Config") or {}).get("Image") or ""
        old_image_id = old_inspect.get("Image") or ""
        was_running = bool((old_inspect.get("State") or {}).get("Running", False))
        labels = (old_inspect.get("Config") or {}).get("Labels") or {}

        if (image_ref.startswith("sha256:") or "@sha256:" in image_ref) and settings.get(
            "skip_pinned_digest", True
        ):
            msg = "镜像已固定 digest 或使用镜像 ID，已跳过更新"
            return {
                "container": container_name,
                "image": image_ref,
                "status": "skipped_pinned",
                "message": msg,
            }

        try:
            parsed = parse_image_ref(image_ref)
        except ValueError as exc:
            msg = f"无效镜像名称: {exc}"
            return {"container": container_name, "image": image_ref, "status": "failed", "message": msg}

        old_image_size = 0
        try:
            old_img_info = self.docker.inspect_image(old_image_id)
            old_image_size = int(old_img_info.get("Size") or 0)
        except DockerAPIError:
            pass

        auth = match_registry_auth(parsed.registry, auths)

        if is_dry_run:
            # In dry-run mode, check digest without modifying containers or images
            remote_digest = None
            try:
                if self.registry_checker:
                    remote_digest = self.registry_checker(image_ref, auth=auth)
            except Exception:
                pass
            msg = f"[演练模式] 将拉取 {parsed.full_ref} 并重建容器 {container_name}"
            if settings.get("auto_delete_old_image", True):
                msg += f"，然后清理老镜像 {old_image_id.replace('sha256:', '')[:12]}"
            self.db.add_history(
                trigger_source=trigger_source,
                container_name=container_name,
                image_ref=parsed.full_ref,
                action="update",
                status="dry_run",
                old_image_id=old_image_id,
                duration_ms=int((time.monotonic() - t0) * 1000),
                message=msg,
            )
            return {
                "container": container_name,
                "image": parsed.full_ref,
                "status": "dry_run",
                "remote_digest": remote_digest,
                "message": msg,
            }

        # Pull latest image
        try:
            if force_pull:
                self.docker.pull_image(
                    parsed.pull_repo,
                    parsed.tag or "latest",
                    registry_auth=auth,
                )
            new_img_info = self.docker.inspect_image(parsed.full_ref)
        except DockerAPIError as exc:
            msg = f"拉取镜像 {parsed.full_ref} 失败: {exc.message}"
            self.db.save_container_state(
                container_name,
                last_checked_at=utc_now_iso(),
                last_check_status="error",
                local_image_id=old_image_id,
                last_error=msg,
            )
            self.db.add_history(
                trigger_source=trigger_source,
                container_name=container_name,
                image_ref=parsed.full_ref,
                action="update",
                status="failed",
                old_image_id=old_image_id,
                duration_ms=int((time.monotonic() - t0) * 1000),
                message=msg,
            )
            send_notifications(
                settings,
                event="failure",
                title=f"❌ 容器更新失败: {container_name}",
                message=f"镜像: {parsed.full_ref}\n原因: {msg}",
            )
            return {
                "container": container_name,
                "image": parsed.full_ref,
                "status": "failed",
                "message": msg,
            }

        new_image_id = new_img_info.get("Id") or ""
        new_digests = extract_local_digests(new_img_info)
        new_digest = next(iter(new_digests), None)

        if new_image_id == old_image_id:
            now = utc_now_iso()
            self.db.save_container_state(
                container_name,
                last_checked_at=now,
                last_check_status="up_to_date",
                local_image_id=old_image_id,
                local_digest=new_digest,
                remote_digest=new_digest,
                update_available=False,
                last_error=None,
            )
            return {
                "container": container_name,
                "image": parsed.full_ref,
                "status": "up_to_date",
                "message": "已是最新版本，无需重建",
            }

        # Decide recreate strategy
        decision = self.resolve_watch_decision(container_name, parsed.full_ref, settings=settings)
        strategy = override_strategy or decision["strategy"] or settings.get("recreate_strategy", "auto")
        compose = resolve_compose_info(labels)
        use_compose = False
        if strategy == "compose":
            use_compose = bool(compose and compose.get("files_exist"))
            if not use_compose:
                msg = "已指定 Compose 策略，但未找到对应的 docker-compose 配置文件"
                self.db.add_history(
                    trigger_source=trigger_source,
                    container_name=container_name,
                    image_ref=parsed.full_ref,
                    action="update",
                    status="failed",
                    old_image_id=old_image_id,
                    new_image_id=new_image_id,
                    duration_ms=int((time.monotonic() - t0) * 1000),
                    message=msg,
                )
                return {
                    "container": container_name,
                    "image": parsed.full_ref,
                    "status": "failed",
                    "message": msg,
                }
        elif strategy == "auto":
            use_compose = bool(compose and compose.get("files_exist"))

        if use_compose and compose:
            ok, msg = self._recreate_via_compose(compose, container_name)
            status_label = "success" if ok else "failed"
        else:
            ok, status_label, msg = self._recreate_via_api(
                old_inspect,
                container_name,
                parsed.full_ref,
                was_running=was_running,
                stop_timeout=int(settings.get("stop_timeout", 30)),
                stability_wait=int(settings.get("stability_wait_seconds", 3)),
                healthcheck_timeout=int(settings.get("healthcheck_timeout", 60)),
            )

        deleted_old = False
        reclaimed = 0
        cleanup_note = ""

        if ok and settings.get("auto_delete_old_image", True):
            deleted_old, reclaimed, cleanup_note = self._delete_old_image_if_unused(
                old_image_id, new_image_id, old_image_size
            )
            if cleanup_note:
                msg = f"{msg}；{cleanup_note}"

        duration_ms = int((time.monotonic() - t0) * 1000)
        now = utc_now_iso()

        if ok:
            self.db.save_container_state(
                container_name,
                last_checked_at=now,
                last_check_status="up_to_date",
                local_image_id=new_image_id,
                local_digest=new_digest,
                remote_digest=new_digest,
                update_available=False,
                last_error=None,
                last_updated_at=now,
            )
        else:
            self.db.save_container_state(
                container_name,
                last_checked_at=now,
                last_check_status="error",
                local_image_id=old_image_id,
                last_error=msg,
            )

        self.db.add_history(
            trigger_source=trigger_source,
            container_name=container_name,
            image_ref=parsed.full_ref,
            action="update",
            status=status_label,
            old_image_id=old_image_id,
            new_image_id=new_image_id,
            deleted_old_image=deleted_old,
            reclaimed_bytes=reclaimed,
            duration_ms=duration_ms,
            message=msg,
            details=f"strategy={'compose' if use_compose else 'api'}",
        )

        if ok:
            extra_text = f"\n释放空间: {format_bytes(reclaimed)}" if reclaimed > 0 else ""
            send_notifications(
                settings,
                event="success",
                title=f"✅ 容器已更新: {container_name}",
                message=(
                    f"镜像: {parsed.full_ref}\n"
                    f"旧镜像: {old_image_id.replace('sha256:', '')[:12]} -> "
                    f"新镜像: {new_image_id.replace('sha256:', '')[:12]}\n"
                    f"详情: {msg}{extra_text}"
                ),
            )
        else:
            send_notifications(
                settings,
                event="failure",
                title=f"❌ 容器更新失败: {container_name}",
                message=f"镜像: {parsed.full_ref}\n状态: {status_label}\n详情: {msg}",
            )

        return {
            "container": container_name,
            "image": parsed.full_ref,
            "status": status_label,
            "old_image_id": old_image_id,
            "new_image_id": new_image_id,
            "deleted_old_image": deleted_old,
            "reclaimed_bytes": reclaimed,
            "duration_ms": duration_ms,
            "message": msg,
        }

    # ── Public Orchestration API ──────────────────────────────────────────

    def check_all(
        self,
        *,
        only_watched: bool = False,
        container_name: str | None = None,
        allow_pull_fallback: bool = False,
        trigger_source: str = "manual",
    ) -> dict[str, Any]:
        if not self._op_lock.acquire(blocking=False):
            raise RuntimeError(f"当前正在执行任务: {self._running_task}")
        self._running_task = "check"
        try:
            settings = self.db.get_settings()
            auths = self._get_auths()
            containers = self.docker.list_containers(all_containers=True)
            results: list[dict[str, Any]] = []
            available_list: list[str] = []

            for c in containers:
                names = c.get("Names") or []
                name = _strip_leading_slash(names[0]) if names else (c.get("Id") or "")[:12]
                image_ref = c.get("Image") or ""
                if container_name and name != container_name:
                    continue
                if only_watched:
                    decision = self.resolve_watch_decision(name, image_ref, settings=settings)
                    if not decision["watched"]:
                        continue
                res = self._check_single_container(
                    c, settings, auths, allow_pull_fallback=allow_pull_fallback
                )
                results.append(res)
                if res.get("update_available"):
                    available_list.append(f"{name} ({image_ref})")

            if available_list and trigger_source != "manual_single":
                send_notifications(
                    settings,
                    event="available",
                    title=f"🔔 发现 {len(available_list)} 个镜像更新",
                    message="\n".join(available_list),
                )

            return {
                "checked": len(results),
                "updates_available": len(available_list),
                "results": results,
            }
        finally:
            self._running_task = None
            self._op_lock.release()

    def update_container(
        self,
        container_name: str,
        *,
        trigger_source: str = "manual",
        dry_run: bool | None = None,
    ) -> dict[str, Any]:
        if not self._op_lock.acquire(blocking=False):
            raise RuntimeError(f"当前正在执行任务: {self._running_task}")
        self._running_task = f"update:{container_name}"
        try:
            return self._update_single_container(
                container_name,
                trigger_source=trigger_source,
                force_pull=True,
                dry_run=dry_run,
            )
        finally:
            self._running_task = None
            self._op_lock.release()

    def run_watched_updates(
        self,
        *,
        trigger_source: str = "schedule",
        only_with_update: bool = False,
        dry_run: bool | None = None,
    ) -> dict[str, Any]:
        """Check all watched containers; auto-update 'auto' ones, notify 'notify' ones."""
        if not self._op_lock.acquire(blocking=False):
            raise RuntimeError(f"当前正在执行任务: {self._running_task}")
        self._running_task = f"run:{trigger_source}"
        try:
            settings = self.db.get_settings()
            auths = self._get_auths()
            update_stopped = bool(settings.get("update_stopped_containers", False))
            containers = self.docker.list_containers(all_containers=True)

            results: list[dict[str, Any]] = []
            notify_available: list[str] = []

            for c in containers:
                names = c.get("Names") or []
                name = _strip_leading_slash(names[0]) if names else (c.get("Id") or "")[:12]
                image_ref = c.get("Image") or ""
                state = c.get("State") or ""

                decision = self.resolve_watch_decision(name, image_ref, settings=settings)
                if not decision["watched"]:
                    continue
                if state != "running" and not update_stopped:
                    results.append(
                        {
                            "container": name,
                            "image": image_ref,
                            "status": "skipped_stopped",
                            "message": "容器未运行，已跳过",
                        }
                    )
                    continue
                if is_self_container(c):
                    results.append(
                        {
                            "container": name,
                            "image": image_ref,
                            "status": "skipped_self",
                            "message": "已跳过 updater 自身容器",
                        }
                    )
                    continue

                if only_with_update:
                    st = self.db.list_container_states().get(name) or {}
                    if not (
                        st.get("update_available")
                        and st.get("local_image_id") == c.get("ImageID")
                    ):
                        continue
                    check_res = {"update_available": True, "status": "update_available"}
                else:
                    check_res = self._check_single_container(
                        c, settings, auths, allow_pull_fallback=not settings.get("use_registry_check", True)
                    )

                if not check_res.get("update_available"):
                    results.append(check_res)
                    continue

                if decision["mode"] == "notify":
                    notify_available.append(f"{name} ({image_ref})")
                    results.append(
                        {
                            "container": name,
                            "image": image_ref,
                            "status": "notified",
                            "message": "发现新版本（仅通知模式，未自动更新）",
                        }
                    )
                    continue

                upd_res = self._update_single_container(
                    name,
                    trigger_source=trigger_source,
                    force_pull=True,
                    dry_run=dry_run,
                )
                results.append(upd_res)

            if notify_available:
                send_notifications(
                    settings,
                    event="available",
                    title=f"🔔 发现 {len(notify_available)} 个已关注镜像有新版本",
                    message="\n".join(notify_available),
                )

            pruned_bytes = 0
            if settings.get("prune_dangling_images", False) and not (
                bool(settings.get("dry_run", False)) if dry_run is None else bool(dry_run)
            ):
                prune_res = self._prune_dangling_internal(trigger_source)
                pruned_bytes = int(prune_res.get("reclaimed_bytes") or 0)

            return {
                "processed": len(results),
                "updated": sum(1 for r in results if r.get("status") == "success"),
                "failed": sum(1 for r in results if r.get("status") in ("failed", "rolled_back")),
                "notified": len(notify_available),
                "pruned_bytes": pruned_bytes,
                "results": results,
            }
        finally:
            self._running_task = None
            self._op_lock.release()

    def _prune_dangling_internal(self, trigger_source: str) -> dict[str, Any]:
        t0 = time.monotonic()
        try:
            resp = self.docker.prune_images(dangling_only=True)
            reclaimed = int(resp.get("SpaceReclaimed") or 0)
            deleted = resp.get("ImagesDeleted") or []
            deleted_count = sum(1 for d in deleted if isinstance(d, dict) and "Deleted" in d)
            msg = f"清理悬空镜像完成：删除 {deleted_count} 层/镜像，释放 {format_bytes(reclaimed)}"
            self.db.add_history(
                trigger_source=trigger_source,
                container_name=None,
                image_ref=None,
                action="prune",
                status="success",
                deleted_old_image=deleted_count > 0,
                reclaimed_bytes=reclaimed,
                duration_ms=int((time.monotonic() - t0) * 1000),
                message=msg,
            )
            return {"status": "success", "deleted_count": deleted_count, "reclaimed_bytes": reclaimed, "message": msg}
        except DockerAPIError as exc:
            msg = f"清理悬空镜像失败: {exc.message}"
            self.db.add_history(
                trigger_source=trigger_source,
                container_name=None,
                image_ref=None,
                action="prune",
                status="failed",
                duration_ms=int((time.monotonic() - t0) * 1000),
                message=msg,
            )
            return {"status": "failed", "deleted_count": 0, "reclaimed_bytes": 0, "message": msg}

    def prune_dangling_images(self, trigger_source: str = "manual") -> dict[str, Any]:
        if not self._op_lock.acquire(blocking=False):
            raise RuntimeError(f"当前正在执行任务: {self._running_task}")
        self._running_task = "prune"
        try:
            return self._prune_dangling_internal(trigger_source)
        finally:
            self._running_task = None
            self._op_lock.release()
