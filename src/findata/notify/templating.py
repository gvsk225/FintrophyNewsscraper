"""
src/findata/notify/templating.py
================================
Jinja2-based template rendering engine for FinTropy alerting & notifications.
Provides unified, reusable message rendering for Telegram, HTML email, and Webhooks.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any
import jinja2

_TEMPLATE_DIR = Path(__file__).resolve().parent / "templates"

_jinja_env = jinja2.Environment(
    loader=jinja2.FileSystemLoader(_TEMPLATE_DIR),
    autoescape=jinja2.select_autoescape(["html", "xml", "j2"]),
    trim_blocks=True,
    lstrip_blocks=True,
)


def render_telegram_report(context: dict[str, Any]) -> str:
    """Renders the master pipeline report for Telegram using Jinja2."""
    template = _jinja_env.get_template("telegram_master_report.j2")
    return template.render(**context)


def render_email_report(context: dict[str, Any]) -> str:
    """Renders the master pipeline HTML report for Email using Jinja2."""
    template = _jinja_env.get_template("email_master_report.j2")
    return template.render(**context)


def render_generic_alert(context: dict[str, Any]) -> str:
    """Renders a single job alert/event for Telegram using Jinja2."""
    template = _jinja_env.get_template("generic_alert.j2")
    return template.render(**context)


def render_generic_email_alert(context: dict[str, Any]) -> str:
    """Renders a single job alert/event as a modern HTML email using Jinja2."""
    template = _jinja_env.get_template("generic_email_alert.j2")
    return template.render(**context)

