"""
src/findata/notify/telegram.py
==============================
Telegram Notifier supporting rich HTML formatting, clickable hyperlinks,
and dynamic channel/group routing.
"""

import html
import httpx
from findata.observability.logging import get_logger

log = get_logger("findata.notify.telegram")


class TelegramNotifier:
    """Deliver alerts and formatted reports through Telegram."""

    name = "telegram"

    def __init__(self, bot_token: str, chat_id: str):
        self._url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        self._chat_id = chat_id
        self._client = httpx.Client(timeout=10)

    def send(self, subject: str, body: str, chat_id: str | None = None) -> None:
        target_chat_id = chat_id or self._chat_id
        if not target_chat_id:
            log.warning("telegram.send.missing_chat_id")
            return

        # Check if the body contains intentional rich HTML formatting
        has_html_tags = any(
            tag in body for tag in ("<b>", "</b>", "<a ", "</a>", "<i>", "</i>", "<code>", "</code>")
        )

        if has_html_tags:
            # Body is already rich HTML markup. Send directly with parse_mode=HTML.
            text = body
        else:
            # Plain text body — format cleanly with bold title
            text = f"<b>{html.escape(subject)}</b>\n\n{html.escape(body)}"

        try:
            r = self._client.post(
                self._url,
                json={
                    "chat_id": target_chat_id,
                    "text": text[:4000],
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
            )
            r.raise_for_status()
        except Exception as e:
            log.error("telegram.send.failed", chat_id=target_chat_id, error=str(e))
            raise
