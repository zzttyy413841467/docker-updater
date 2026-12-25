"""Configuration and SQLite persistence layer."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_DATA_DIR = os.environ.get(
    "UPDATER_DATA_DIR",
    str(Path(__file__).resolve().parent.parent / "data"),
)

DEFAULT_SETTINGS: dict[str, Any] = {
    "watch_policy": "whitelist",       # whitelist (only selected) | blacklist (all except ignored)
    "default_mode": "auto",            # auto | notify
    "check_interval_minutes": 360,     # 0 disables interval checks
    "schedule_time": "03:30",          # HH:MM local time, "" disables daily schedule
    "schedule_mode": "interval",       # interval | daily | disabled
    "auto_delete_old_image": True,
    "prune_dangling_images": False,
    "update_stopped_containers": False,
    "recreate_strategy": "auto",       # auto | api | compose
    "stop_timeout": 30,
    "healthcheck_timeout": 60,
    "stability_wait_seconds": 3,
    "skip_pinned_digest": True,
    "dry_run": False,
    "use_registry_check": True,        # Fast HEAD digest check before pulling
    "webhook_url": "",
    "webhook_method": "POST",
    "telegram_bot_token": "",
    "telegram_chat_id": "",
    "bark_url": "",
    "notify_on_available": True,
    "notify_on_success": True,
    "notify_on_failure": True,
    "auth_username": "",
    "auth_password": "",
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Database:
    """Thread-safe SQLite store for settings, watch lists, rules, state, and history."""

    def __init__(self, db_path: str | None = None) -> None:
        if db_path is None:
            os.makedirs(DEFAULT_DATA_DIR, exist_ok=True)
            db_path = os.path.join(DEFAULT_DATA_DIR, "updater.db")
        elif db_path != ":memory:":
            parent = os.path.dirname(os.path.abspath(db_path))
            if parent:
                os.makedirs(parent, exist_ok=True)

        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            if db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._init_schema()

    def _init_schema(self) -> None:
        cur = self._conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watched_containers (
                container_name TEXT PRIMARY KEY,
                watched INTEGER NOT NULL,
                mode TEXT NOT NULL DEFAULT 'auto',
                strategy TEXT NOT NULL DEFAULT 'auto',
                note TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watch_rules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pattern TEXT NOT NULL UNIQUE,
                action TEXT NOT NULL DEFAULT 'watch',
                mode TEXT NOT NULL DEFAULT 'auto',
                enabled INTEGER NOT NULL DEFAULT 1,
                note TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS container_state (
                container_name TEXT PRIMARY KEY,
                last_checked_at TEXT,
                last_check_status TEXT,
                local_image_id TEXT,
                local_digest TEXT,
                remote_digest TEXT,
                update_available INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                last_updated_at TEXT
            );

            CREATE TABLE IF NOT EXISTS history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                trigger_source TEXT NOT NULL,
                container_name TEXT,
                image_ref TEXT,
                action TEXT NOT NULL,
                status TEXT NOT NULL,
                old_image_id TEXT,
                new_image_id TEXT,
                deleted_old_image INTEGER NOT NULL DEFAULT 0,
                reclaimed_bytes INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                message TEXT NOT NULL DEFAULT '',
                details TEXT NOT NULL DEFAULT ''
            );

            CREATE INDEX IF NOT EXISTS idx_history_timestamp ON history(timestamp DESC);
            CREATE INDEX IF NOT EXISTS idx_history_container ON history(container_name);
            """
        )
        # Seed defaults without overwriting existing user values
        for k, v in DEFAULT_SETTINGS.items():
            cur.execute(
                "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)",
                (k, json.dumps(v)),
            )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ── Settings ──────────────────────────────────────────────────────────

    def get_settings(self) -> dict[str, Any]:
        result = dict(DEFAULT_SETTINGS)
        with self._lock:
            rows = self._conn.execute("SELECT key, value FROM settings").fetchall()
        for row in rows:
            try:
                result[row["key"]] = json.loads(row["value"])
            except Exception:
                result[row["key"]] = row["value"]
        return result

    def get_setting(self, key: str, default: Any = None) -> Any:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM settings WHERE key = ?", (key,)
            ).fetchone()
        if row is None:
            return DEFAULT_SETTINGS.get(key, default)
        try:
            return json.loads(row["value"])
        except Exception:
            return row["value"]

    def update_settings(self, updates: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            for k, v in updates.items():
                if k not in DEFAULT_SETTINGS:
                    continue
                self._conn.execute(
                    "INSERT INTO settings (key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (k, json.dumps(v)),
                )
            self._conn.commit()
        return self.get_settings()

    # ── Per-container watch config ────────────────────────────────────────

    def list_container_configs(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM watched_containers").fetchall()
        return {
            row["container_name"]: {
                "container_name": row["container_name"],
                "watched": bool(row["watched"]),
                "mode": row["mode"],
                "strategy": row["strategy"],
                "note": row["note"],
                "updated_at": row["updated_at"],
            }
            for row in rows
        }

    def get_container_config(self, name: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM watched_containers WHERE container_name = ?", (name,)
            ).fetchone()
        if row is None:
            return None
        return {
            "container_name": row["container_name"],
            "watched": bool(row["watched"]),
            "mode": row["mode"],
            "strategy": row["strategy"],
            "note": row["note"],
            "updated_at": row["updated_at"],
        }

    def set_container_config(
        self,
        name: str,
        watched: bool,
        mode: str = "auto",
        strategy: str = "auto",
        note: str = "",
    ) -> dict[str, Any]:
        if mode not in ("auto", "notify"):
            mode = "auto"
        if strategy not in ("auto", "api", "compose"):
            strategy = "auto"
        now = utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO watched_containers (container_name, watched, mode, strategy, note, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(container_name) DO UPDATE SET
                    watched = excluded.watched,
                    mode = excluded.mode,
                    strategy = excluded.strategy,
                    note = excluded.note,
                    updated_at = excluded.updated_at
                """,
                (name, int(watched), mode, strategy, note, now),
            )
            self._conn.commit()
        return {
            "container_name": name,
            "watched": bool(watched),
            "mode": mode,
            "strategy": strategy,
            "note": note,
            "updated_at": now,
        }

    def delete_container_config(self, name: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM watched_containers WHERE container_name = ?", (name,)
            )
            self._conn.commit()
            return cur.rowcount > 0

    # ── Image pattern watch rules ─────────────────────────────────────────

    def list_rules(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM watch_rules ORDER BY id ASC"
            ).fetchall()
        return [
            {
                "id": row["id"],
                "pattern": row["pattern"],
                "action": row["action"],
                "mode": row["mode"],
                "enabled": bool(row["enabled"]),
                "note": row["note"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def add_rule(
        self,
        pattern: str,
        action: str = "watch",
        mode: str = "auto",
        enabled: bool = True,
        note: str = "",
    ) -> dict[str, Any]:
        pattern = pattern.strip()
        if not pattern:
            raise ValueError("镜像匹配规则不能为空")
        if action not in ("watch", "ignore"):
            action = "watch"
        if mode not in ("auto", "notify"):
            mode = "auto"
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO watch_rules (pattern, action, mode, enabled, note, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (pattern, action, mode, int(enabled), note.strip(), now),
            )
            self._conn.commit()
            rule_id = cur.lastrowid
        return {
            "id": rule_id,
            "pattern": pattern,
            "action": action,
            "mode": mode,
            "enabled": bool(enabled),
            "note": note.strip(),
            "created_at": now,
        }

    def update_rule(self, rule_id: int, updates: dict[str, Any]) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM watch_rules WHERE id = ?", (rule_id,)
            ).fetchone()
            if row is None:
                return None
            pattern = str(updates.get("pattern", row["pattern"])).strip()
            if not pattern:
                raise ValueError("镜像匹配规则不能为空")
            action = updates.get("action", row["action"])
            if action not in ("watch", "ignore"):
                action = row["action"]
            mode = updates.get("mode", row["mode"])
            if mode not in ("auto", "notify"):
                mode = row["mode"]
            enabled = int(bool(updates.get("enabled", row["enabled"])))
            note = str(updates.get("note", row["note"])).strip()
            self._conn.execute(
                """
                UPDATE watch_rules
                SET pattern = ?, action = ?, mode = ?, enabled = ?, note = ?
                WHERE id = ?
                """,
                (pattern, action, mode, enabled, note, rule_id),
            )
            self._conn.commit()
            return {
                "id": rule_id,
                "pattern": pattern,
                "action": action,
                "mode": mode,
                "enabled": bool(enabled),
                "note": note,
                "created_at": row["created_at"],
            }

    def delete_rule(self, rule_id: int) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM watch_rules WHERE id = ?", (rule_id,))
            self._conn.commit()
            return cur.rowcount > 0

    # ── Container check state ─────────────────────────────────────────────

    def list_container_states(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM container_state").fetchall()
        return {
            row["container_name"]: {
                "container_name": row["container_name"],
                "last_checked_at": row["last_checked_at"],
                "last_check_status": row["last_check_status"],
                "local_image_id": row["local_image_id"],
                "local_digest": row["local_digest"],
                "remote_digest": row["remote_digest"],
                "update_available": bool(row["update_available"]),
                "last_error": row["last_error"],
                "last_updated_at": row["last_updated_at"],
            }
            for row in rows
        }

    def save_container_state(self, name: str, **fields: Any) -> None:
        allowed = {
            "last_checked_at",
            "last_check_status",
            "local_image_id",
            "local_digest",
            "remote_digest",
            "update_available",
            "last_error",
            "last_updated_at",
        }
        with self._lock:
            existing = self._conn.execute(
                "SELECT * FROM container_state WHERE container_name = ?", (name,)
            ).fetchone()
            data = dict(existing) if existing else {"container_name": name}
            for k, v in fields.items():
                if k in allowed:
                    data[k] = int(v) if k == "update_available" else v
            self._conn.execute(
                """
                INSERT INTO container_state (
                    container_name, last_checked_at, last_check_status,
                    local_image_id, local_digest, remote_digest,
                    update_available, last_error, last_updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(container_name) DO UPDATE SET
                    last_checked_at = excluded.last_checked_at,
                    last_check_status = excluded.last_check_status,
                    local_image_id = excluded.local_image_id,
                    local_digest = excluded.local_digest,
                    remote_digest = excluded.remote_digest,
                    update_available = excluded.update_available,
                    last_error = excluded.last_error,
                    last_updated_at = excluded.last_updated_at
                """,
                (
                    name,
                    data.get("last_checked_at"),
                    data.get("last_check_status"),
                    data.get("local_image_id"),
                    data.get("local_digest"),
                    data.get("remote_digest"),
                    int(bool(data.get("update_available", 0))),
                    data.get("last_error"),
                    data.get("last_updated_at"),
                ),
            )
            self._conn.commit()

    # ── History ───────────────────────────────────────────────────────────

    def add_history(
        self,
        *,
        trigger_source: str,
        container_name: str | None,
        image_ref: str | None,
        action: str,
        status: str,
        old_image_id: str | None = None,
        new_image_id: str | None = None,
        deleted_old_image: bool = False,
        reclaimed_bytes: int = 0,
        duration_ms: int = 0,
        message: str = "",
        details: str = "",
    ) -> int:
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO history (
                    timestamp, trigger_source, container_name, image_ref,
                    action, status, old_image_id, new_image_id,
                    deleted_old_image, reclaimed_bytes, duration_ms, message, details
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now,
                    trigger_source,
                    container_name,
                    image_ref,
                    action,
                    status,
                    old_image_id,
                    new_image_id,
                    int(bool(deleted_old_image)),
                    int(reclaimed_bytes or 0),
                    int(duration_ms or 0),
                    message,
                    details,
                ),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_history(
        self,
        limit: int = 100,
        container_name: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if container_name:
            clauses.append("container_name = ?")
            params.append(container_name)
        if status:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 1000)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM history {where} ORDER BY id DESC LIMIT ?", params
            ).fetchall()
        return [
            {
                "id": row["id"],
                "timestamp": row["timestamp"],
                "trigger_source": row["trigger_source"],
                "container_name": row["container_name"],
                "image_ref": row["image_ref"],
                "action": row["action"],
                "status": row["status"],
                "old_image_id": row["old_image_id"],
                "new_image_id": row["new_image_id"],
                "deleted_old_image": bool(row["deleted_old_image"]),
                "reclaimed_bytes": row["reclaimed_bytes"],
                "duration_ms": row["duration_ms"],
                "message": row["message"],
                "details": row["details"],
            }
            for row in rows
        ]

    def clear_history(self) -> int:
        with self._lock:
            cur = self._conn.execute("DELETE FROM history")
            self._conn.commit()
            return cur.rowcount

    def get_history_stats(self) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    COUNT(*) AS total_events,
                    SUM(CASE WHEN action = 'update' AND status = 'success' THEN 1 ELSE 0 END) AS total_updates,
                    SUM(CASE WHEN status IN ('failed', 'rolled_back') THEN 1 ELSE 0 END) AS total_failures,
                    SUM(CASE WHEN deleted_old_image = 1 THEN 1 ELSE 0 END) AS total_deleted_images,
                    COALESCE(SUM(reclaimed_bytes), 0) AS total_reclaimed_bytes
                FROM history
                """
            ).fetchone()
        return {
            "total_events": int(row["total_events"] or 0),
            "total_updates": int(row["total_updates"] or 0),
            "total_failures": int(row["total_failures"] or 0),
            "total_deleted_images": int(row["total_deleted_images"] or 0),
            "total_reclaimed_bytes": int(row["total_reclaimed_bytes"] or 0),
        }
