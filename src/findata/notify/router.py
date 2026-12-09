import os
from dotenv import load_dotenv

load_dotenv()

from findata.notify.base import Event, Notifier
from findata.observability.logging import get_logger
from findata.notify.telegram import TelegramNotifier
from findata.notify.email import EmailNotifier

log = get_logger("findata.notify")

import platform
import socket

_HOST = socket.gethostname()
_SYSTEM = platform.system()
_PLATFORM_INFO = f"{_SYSTEM} ({_HOST})"


def render(ev: Event) -> tuple[str, str, str, str]:
    if ev.extra and "custom_subject" in ev.extra:
        subject = ev.extra["custom_subject"]
    else:
        emoji = "✅" if ev.type.value == "SUCCESS" else ("❌" if ev.type.value == "JOB_FAILED" else "⚠️")
        pretty_job = ev.job_id.replace("nse.", "NSE ").replace("bse.", "BSE ").replace("_", " ").title()
        rows_text = f" — {ev.extra['rows']} rows" if (ev.extra and "rows" in ev.extra) else ""
        subject = f"{emoji} {pretty_job} — {ev.trade_date}{rows_text}"

    clean_extra = {k: v for k, v in (ev.extra or {}).items() if not k.startswith("custom_")}
    ctx = {
        "title": subject,
        "emoji": "✅" if ev.type.value == "SUCCESS" else ("❌" if ev.type.value == "JOB_FAILED" else "⚠️"),
        "status": ev.type.value,
        "job_id": ev.job_id,
        "trade_date": ev.trade_date,
        "platform_info": _PLATFORM_INFO,
        "run_id": ev.run_id,
        "rows": ev.extra.get("rows") if ev.extra else None,
        "duration_sec": ev.extra.get("duration_sec") if ev.extra else None,
        "error": ev.error,
        "extra_details": clean_extra,
    }

    from findata.notify.templating import render_generic_alert, render_generic_email_alert

    tg_body = ev.extra.get("custom_tg") if ev.extra else None
    if not tg_body:
        tg_body = render_generic_alert(ctx)

    html_body = ev.extra.get("custom_html") if ev.extra else None
    if not html_body:
        html_body = render_generic_email_alert(ctx)

    # Clean plain-text fallback for non-HTML email clients (stripping tags)
    import re
    plain_text = re.sub(r"<[^>]+>", "", tg_body)

    return subject, plain_text, html_body, tg_body


class NotificationRouter:
    """Render and deliver events using the configured routes."""

    def __init__(self, channels: dict[str, Notifier]):
        self._channels = channels

    def dispatch(self, events: list[Event], routes: dict[str, list[str]]) -> None:
        seen = set()
        for ev in events:
            if ev.dedup_key in seen:
                continue
            seen.add(ev.dedup_key)

            subject, plain_text, html_body, tg_body = render(ev)

            if tg_body and "Platform:" not in tg_body:
                tg_body = f"{tg_body}\n\n🖥 <i>Platform: {_PLATFORM_INFO}</i>"

            for name in routes.get(ev.type.value, []):
                ch = self._channels.get(name)
                if ch is None:
                    continue
                try:
                    if ch.name == "telegram" and tg_body:
                        ch.send(subject, tg_body)
                    elif ch.name == "email":
                        attachments = ev.extra.get("custom_attachments") if ev.extra else None
                        ch.send(subject, plain_text, html_body=html_body, attachments=attachments)
                    else:
                        ch.send(subject, plain_text)
                    log.info("notify.sent", channel=name, event_type=ev.type.value)
                except Exception:
                    log.exception("notify.failed", channel=name, event_type=ev.type.value)


def get_router() -> NotificationRouter:
    channels = {}
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if bot_token and chat_id:
        channels["telegram"] = TelegramNotifier(bot_token, chat_id)

    recipient_candidates = [
        os.getenv("ADMIN_EMAILS", ""),
        os.getenv("NOTIFY_EMAIL", ""),
        os.getenv("SMTP_MAIL_TO", ""),
    ]
    recipients_set = set()
    for cand in recipient_candidates:
        if cand:
            for em in cand.split(","):
                clean = em.strip()
                if clean and "@" in clean and "gvsk225" not in clean and "sureshkumarvenkat92" not in clean:
                    recipients_set.add(clean)

    # Default strictly to configured sureshsoftnotification@gmail.com
    if not recipients_set:
        recipients_set.add(os.getenv("SMTP_USER", "sureshsoftnotification@gmail.com"))

    smtp_user = os.getenv("SMTP_USER", "")
    if recipients_set and smtp_user:
        channels["email"] = EmailNotifier(
            host=os.getenv("SMTP_HOST", "smtp.gmail.com"),
            port=int(os.getenv("SMTP_PORT", "587")),
            user=smtp_user,
            password=os.getenv("SMTP_PASSWORD", ""),
            sender=os.getenv("SMTP_MAIL_FROM", smtp_user),
            recipients=sorted(list(recipients_set)),
        )
    return NotificationRouter(channels)
