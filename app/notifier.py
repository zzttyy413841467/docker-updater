"""Notification senders for Webhook, Telegram Bot, and Bark."""

from __future__ import annotations

import json
import logging
import urllib.parse
import urllib.request
from typing import Any

logger = logging.getLogger("docker_updater.notifier")


def _post_json(url: str, payload: dict[str, Any], method: str = "POST", timeout: float = 15.0) -> None:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method=method.upper(),
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "docker-updater/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        resp.read()


def send_notifications(
    settings: dict[str, Any],
    *,
    event: str,
    title: str,
    message: str,
    extra: dict[str, Any] | None = None,
) -> dict[str, str]:
    """Dispatch notification to all configured channels.

    event: 'available' | 'success' | 'failure' | 'test'
    Returns dict mapping channel -> 'ok' or error message.
    """
    if event == "available" and not settings.get("notify_on_available", True):
        return {}
    if event == "success" and not settings.get("notify_on_success", True):
        return {}
    if event == "failure" and not settings.get("notify_on_failure", True):
        return {}

    results: dict[str, str] = {}

    webhook_url = (settings.get("webhook_url") or "").strip()
    if webhook_url:
        try:
            payload = {
                "source": "docker-updater",
                "event": event,
                "title": title,
                "message": message,
                "text": f"{title}\n{message}",
                "content": f"{title}\n{message}",
                "extra": extra or {},
            }
            _post_json(webhook_url, payload, method=settings.get("webhook_method") or "POST")
            results["webhook"] = "ok"
        except Exception as exc:
            logger.warning("Webhook notification failed: %s", exc)
            results["webhook"] = str(exc)

    tg_token = (settings.get("telegram_bot_token") or "").strip()
    tg_chat = (settings.get("telegram_chat_id") or "").strip()
    if tg_token and tg_chat:
        try:
            tg_url = f"https://api.telegram.org/bot{tg_token}/sendMessage"
            _post_json(
                tg_url,
                {
                    "chat_id": tg_chat,
                    "text": f"{title}\n\n{message}",
                    "disable_web_page_preview": True,
                },
            )
            results["telegram"] = "ok"
        except Exception as exc:
            logger.warning("Telegram notification failed: %s", exc)
            results["telegram"] = str(exc)

    bark_url = (settings.get("bark_url") or "").strip().rstrip("/")
    if bark_url:
        try:
            enc_title = urllib.parse.quote(title, safe="")
            enc_body = urllib.parse.quote(message, safe="")
            req = urllib.request.Request(
                f"{bark_url}/{enc_title}/{enc_body}",
                method="GET",
                headers={"User-Agent": "docker-updater/1.0"},
            )
            with urllib.request.urlopen(req, timeout=15.0) as resp:
                resp.read()
            results["bark"] = "ok"
        except Exception as exc:
            logger.warning("Bark notification failed: %s", exc)
            results["bark"] = str(exc)

    return results
