"""Budget alert delivery.

Three sinks, each independently optional so the system works with zero
config and lights up extra channels as you set them:

  - log     always on (structured WARNING in the app logs)
  - slack   on when SLACK_WEBHOOK_URL is set
  - email   on when the five SMTP_* / ALERT_EMAIL_TO vars are set

The dashboard panel reads alerts from Redis (see spend.alerts), so the
"dashboard" channel needs no delivery code here — it's just storage.

All senders are best-effort: a failing channel logs and is swallowed so
one broken integration never blocks the others.
"""
import logging
import smtplib
from email.mime.text import MIMEText

import httpx

from nexus.config import get_settings

logger = logging.getLogger("nexus.alerts")
settings = get_settings()


def _slack_enabled() -> bool:
    return bool(settings.slack_webhook_url)


def _email_enabled() -> bool:
    return all([
        settings.smtp_host, settings.smtp_user,
        settings.smtp_password, settings.alert_email_to,
    ])


async def send_slack(alert: dict) -> None:
    if not _slack_enabled():
        return
    level = alert["level"].upper()
    emoji = "🟠" if alert["level"] == "warning" else "🔴"
    text = (
        f"{emoji} *NEXUS budget {level}* — {alert['scope_type']} "
        f"`{alert['scope_value']}` at *{alert['pct']:.0f}%* of its monthly limit "
        f"(${alert['spend']:,.2f} of ${alert['limit']:,.2f})."
    )
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            await client.post(settings.slack_webhook_url, json={"text": text})
    except Exception:
        logger.warning("slack alert delivery failed", exc_info=True)


def _send_email_sync(alert: dict) -> None:
    level = alert["level"].upper()
    body = (
        f"NEXUS budget {level}\n\n"
        f"{alert['scope_type']} '{alert['scope_value']}' has reached "
        f"{alert['pct']:.0f}% of its monthly budget.\n"
        f"Spend:  ${alert['spend']:,.2f}\n"
        f"Limit:  ${alert['limit']:,.2f}\n"
    )
    msg = MIMEText(body)
    msg["Subject"] = f"[NEXUS] Budget {level}: {alert['scope_value']}"
    msg["From"] = settings.smtp_user
    msg["To"] = settings.alert_email_to
    with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=15) as server:
        server.starttls()
        server.login(settings.smtp_user, settings.smtp_password)
        server.send_message(msg)


async def send_email(alert: dict) -> None:
    if not _email_enabled():
        return
    import asyncio
    try:
        await asyncio.to_thread(_send_email_sync, alert)
    except Exception:
        logger.warning("email alert delivery failed", exc_info=True)


async def dispatch(alert: dict) -> None:
    """Fan an alert out to every configured channel. Always logs."""
    logger.warning(
        "BUDGET %s: %s '%s' at %.0f%% ($%.2f / $%.2f)",
        alert["level"].upper(), alert["scope_type"], alert["scope_value"],
        alert["pct"], alert["spend"], alert["limit"],
    )
    await send_slack(alert)
    await send_email(alert)