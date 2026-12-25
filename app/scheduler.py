"""Background scheduler supporting interval and daily wall-clock runs."""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta
from typing import Callable

from .config import Database

logger = logging.getLogger("docker_updater.scheduler")


class Scheduler:
    """Lightweight daemon thread scheduler driven by DB settings."""

    def __init__(
        self,
        db: Database,
        run_callback: Callable[[str], None],
        poll_seconds: float = 15.0,
    ) -> None:
        self.db = db
        self.run_callback = run_callback
        self.poll_seconds = poll_seconds
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_interval_run: float = time.monotonic()
        self._last_daily_date: str | None = None
        self.last_run_at: str | None = None
        self.next_run_at: str | None = None
        self._lock = threading.Lock()

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._last_interval_run = time.monotonic()
        self._recalculate_next_run(datetime.now())
        self._thread = threading.Thread(target=self._loop, name="updater-scheduler", daemon=True)
        self._thread.start()
        logger.info("Scheduler started")

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5.0)
        logger.info("Scheduler stopped")

    def status(self) -> dict[str, object]:
        settings = self.db.get_settings()
        with self._lock:
            return {
                "running": bool(self._thread and self._thread.is_alive()),
                "schedule_mode": settings.get("schedule_mode", "interval"),
                "check_interval_minutes": settings.get("check_interval_minutes", 360),
                "schedule_time": settings.get("schedule_time", "03:30"),
                "last_run_at": self.last_run_at,
                "next_run_at": self.next_run_at,
            }

    def should_run(self, now: datetime, mono_now: float) -> bool:
        settings = self.db.get_settings()
        mode = settings.get("schedule_mode", "interval")
        if mode == "disabled":
            with self._lock:
                self.next_run_at = None
            return False

        if mode == "interval":
            minutes = int(settings.get("check_interval_minutes") or 0)
            if minutes <= 0:
                with self._lock:
                    self.next_run_at = None
                return False
            elapsed = mono_now - self._last_interval_run
            remaining = max(0.0, minutes * 60 - elapsed)
            with self._lock:
                self.next_run_at = (now + timedelta(seconds=remaining)).isoformat(timespec="seconds")
            if elapsed >= minutes * 60:
                self._last_interval_run = mono_now
                return True
            return False

        if mode == "daily":
            sched_time = str(settings.get("schedule_time") or "").strip()
            if not sched_time or ":" not in sched_time:
                with self._lock:
                    self.next_run_at = None
                return False
            try:
                hh_s, mm_s = sched_time.split(":", 1)
                hh, mm = int(hh_s), int(mm_s)
                if not (0 <= hh <= 23 and 0 <= mm <= 59):
                    raise ValueError
            except ValueError:
                with self._lock:
                    self.next_run_at = None
                return False

            today_str = now.strftime("%Y-%m-%d")
            target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if target <= now and self._last_daily_date != today_str and (now - target).total_seconds() < 300:
                self._last_daily_date = today_str
                with self._lock:
                    self.next_run_at = (target + timedelta(days=1)).isoformat(timespec="seconds")
                return True

            if target <= now:
                target = target + timedelta(days=1)
            with self._lock:
                self.next_run_at = target.isoformat(timespec="seconds")
            return False

        return False

    def _recalculate_next_run(self, now: datetime) -> None:
        self.should_run(now, self._last_interval_run)

    def _loop(self) -> None:
        while not self._stop_event.wait(self.poll_seconds):
            try:
                now = datetime.now()
                if self.should_run(now, time.monotonic()):
                    with self._lock:
                        self.last_run_at = now.isoformat(timespec="seconds")
                    logger.info("Scheduled check/update triggered")
                    self.run_callback("schedule")
            except Exception as exc:
                logger.exception("Scheduler loop error: %s", exc)
