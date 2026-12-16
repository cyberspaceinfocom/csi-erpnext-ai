import imaplib
import os
import smtplib
import time
from email.message import EmailMessage
from email.utils import formatdate, make_msgid


def _append_to_sent_imap(raw_bytes: bytes) -> None:
    imap_host = os.getenv("IMAP_HOST", os.getenv("SMTP_HOST", "127.0.0.1"))
    imap_port = int(os.getenv("IMAP_PORT", "993"))
    imap_user = os.getenv("IMAP_USER", os.getenv("SMTP_USER", "noreply@example.com"))
    imap_pass = os.getenv("IMAP_PASSWORD", os.getenv("SMTP_PASSWORD", ""))
    if not imap_pass or not raw_bytes:
        return
    imap_ctx = (
        imaplib.IMAP4_SSL(imap_host, imap_port, timeout=15)
        if imap_port == 993
        else imaplib.IMAP4(imap_host, imap_port, timeout=15)
    )
    with imap_ctx as m:
        if imap_port != 993:
            try:
                m.starttls()
            except Exception:
                pass
        m.login(imap_user, imap_pass)
        sent_box = "Sent"
        for cand in ("Sent", "INBOX.Sent", "Sent Items"):
            typ, _ = m.select(f'"{cand}"')
            if typ == "OK":
                sent_box = cand
                break
        m.append(f'"{sent_box}"', "\\Seen", imaplib.Time2Internaldate(time.time()), raw_bytes)


def send_invoice_email(client_email: str, invoice_id: str, pdf_path: str) -> dict:
    smtp_host = os.getenv("SMTP_HOST", "127.0.0.1")
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    sender_email = os.getenv("MAIL_FROM", os.getenv("SMTP_USER", "noreply@example.com"))
    smtp_user = os.getenv("SMTP_USER", sender_email)
    smtp_pass = os.getenv("SMTP_PASSWORD", "")

    if not client_email or "@" not in client_email:
        raise ValueError(f"Invalid client email: {client_email}")

    msg = EmailMessage()
    msg["Subject"] = f"Sales Invoice - {invoice_id} | Cyber Space Infocom"
    msg["From"] = sender_email
    msg["To"] = client_email
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid(domain=os.getenv("MAIL_DOMAIN", sender_email.split("@")[-1] if "@" in sender_email else "example.com"))
    msg.set_content(
        f"Dear Client,\n\n"
        f"Please find attached your Sales Invoice ({invoice_id}) from Cyber Space Infocom.\n\n"
        f"Regards,\n"
        f"Cyber Space Infocom\n"
        f"Making Technology Work for You"
    )

    if pdf_path and os.path.exists(pdf_path):
        with open(pdf_path, "rb") as f:
            file_data = f.read()
        msg.add_attachment(
            file_data,
            maintype="application",
            subtype="pdf",
            filename=os.path.basename(pdf_path),
        )

    with smtplib.SMTP(smtp_host, smtp_port, timeout=20) as server:
        server.ehlo()
        try:
            server.starttls()
            server.ehlo()
        except Exception:
            pass
        if smtp_user and smtp_pass:
            server.login(smtp_user, smtp_pass)
        server.send_message(msg)

    try:
        _append_to_sent_imap(msg.as_bytes())
    except Exception as e:
        return {"sent": True, "imap_appended": False, "imap_error": str(e)}

    return {"sent": True, "imap_appended": True, "from": sender_email, "to": client_email}
