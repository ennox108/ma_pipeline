"""
Email notification sensor for successful pipeline runs.

--- TESTER SETUP ---
1. Copy .env.example to .env (if you haven't already).
2. Set the variables below in your .env file:

    NOTIFY_EMAIL_TO=your@email.com          # <-- put your email here
    NOTIFY_SMTP_HOST=smtp.gmail.com         # your SMTP server
    NOTIFY_SMTP_PORT=587
    NOTIFY_SMTP_USER=sender@gmail.com       # sending account
    NOTIFY_SMTP_PASSWORD=your_app_password  # Gmail: use an App Password, not your main password

   For Gmail, generate an App Password at:
   https://myaccount.google.com/apppasswords  (requires 2FA enabled)

3. Restart `dagster dev` — the sensor will activate.

If NOTIFY_EMAIL_TO is not set the sensor is a no-op, so the pipeline
runs fine with no email config at all.
"""

import os
import smtplib
from email.message import EmailMessage

import dagster as dg


def _send_email(subject: str, body: str) -> None:
    """Send a plain-text email using SMTP credentials from environment variables.

    Silently skips if NOTIFY_EMAIL_TO is not configured so the pipeline
    never fails because of a missing notification config.
    """
    to_addr = os.getenv("NOTIFY_EMAIL_TO", "").strip()
    if not to_addr:
        return

    smtp_host = os.getenv("NOTIFY_SMTP_HOST", "smtp.gmail.com")
    smtp_port = int(os.getenv("NOTIFY_SMTP_PORT", "587"))
    smtp_user = os.getenv("NOTIFY_SMTP_USER", "").strip()
    smtp_password = os.getenv("NOTIFY_SMTP_PASSWORD", "").strip()
    from_addr = smtp_user or "ma-pipeline@localhost"

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = from_addr
    msg["To"] = to_addr
    msg.set_content(body)

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        server.ehlo()
        server.starttls()
        if smtp_user and smtp_password:
            server.login(smtp_user, smtp_password)
        server.send_message(msg)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    name="email_on_run_success",
    description=(
        "Sends a plain-text email when any pipeline run completes successfully. "
        "Requires NOTIFY_EMAIL_TO (and SMTP settings) in .env. "
        "No-op when NOTIFY_EMAIL_TO is unset."
    ),
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def email_on_run_success(context: dg.RunStatusSensorContext) -> None:
    """Fire an email notification on successful run completion."""
    to_addr = os.getenv("NOTIFY_EMAIL_TO", "").strip()
    if not to_addr:
        context.log.debug("NOTIFY_EMAIL_TO not set — skipping email notification.")
        return

    run = context.dagster_run
    job_name = run.job_name
    run_id = run.run_id[:8]  # first 8 chars is enough to find it in the UI

    subject = f"[ma_pipeline] Run succeeded — {job_name}"
    body = (
        f"Pipeline run completed successfully.\n\n"
        f"  Job      : {job_name}\n"
        f"  Run ID   : {run.run_id}\n"
        f"  Tags     : {dict(run.tags)}\n\n"
        f"Open the Dagster UI at http://localhost:3000 and search for run "
        f'"{run_id}" to view asset materializations and logs.\n'
    )

    try:
        _send_email(subject, body)
        context.log.info(f"Success notification sent to {to_addr} for run {run.run_id}.")
    except Exception as exc:  # noqa: BLE001
        # Log the error but do not re-raise — a notification failure should
        # never cause the sensor itself to error and block future ticks.
        context.log.warning(f"Failed to send email notification: {exc}")
