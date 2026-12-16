# Security Policy

## Reporting a Vulnerability
If you discover a security issue in **CSI ERPNext AI**, please do **not** open a public issue with exploit details. Instead, email `info@cyberspaceinfocom.com` with steps to reproduce and impact.

## Deployment Best Practices
- Always set a strong random `CSI_MODULE_EXEC_TOKEN` and `CSI_API_TOKEN` in `.env` before exposing the service behind any reverse proxy.
- Never commit `.env`, `*.db`, invoice PDFs, or ERPNext API keys to version control.
- Restrict ERPNext API credentials (`ERP_API_KEY` / `ERP_API_SECRET`) to the minimum required Doctypes and permissions.
- Keep `TRUSTED_LAN_CIDR` scoped to your private management subnet (or leave blank to enforce `X-API-Key` on every non-loopback request).
