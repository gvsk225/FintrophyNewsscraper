import smtplib
import ssl
from email.message import EmailMessage
from typing import Any

class EmailNotifier:
    """Deliver rendered reports and supported attachments by email."""

    name = "email"

    def __init__(self, host: str, port: int, user: str, password: str,
                 sender: str, recipients: list[str]):
        self._host, self._port = host, port
        self._user, self._password = user, password
        self._sender, self._recipients = sender, recipients

    def send(
        self,
        subject: str,
        body: str,
        html_body: str | None = None,
        attachments: list[dict[str, Any]] | None = None,
    ) -> None:
        msg = EmailMessage()
        msg["Subject"], msg["From"], msg["To"] = subject, self._sender, ", ".join(self._recipients)
        msg.set_content(body)
        
        target_html = html_body or (body if body.strip().startswith(("<html", "<!DOCTYPE")) else None)
        if target_html:
            msg.add_alternative(target_html, subtype="html")

        if attachments:
            for att in attachments:
                raw_bytes = att["content"]
                if isinstance(raw_bytes, str):
                    raw_bytes = raw_bytes.encode("utf-8")
                msg.add_attachment(
                    raw_bytes,
                    maintype=att.get("maintype", "text"),
                    subtype=att.get("subtype", "csv"),
                    filename=att["filename"],
                )

        with smtplib.SMTP(self._host, self._port, timeout=20) as s:
            # Create an unverified context to bypass local antivirus SSL interception
            context = ssl._create_unverified_context()
            s.starttls(context=context)
            s.login(self._user, self._password)
            s.send_message(msg)
