# Security

## Reporting a problem

Please do **not** open a public issue for a security problem. Use GitHub's private
**Report a vulnerability** button (Security tab of this repository) instead.

## Good practice for users

- Keep your keys in `.env` only. It is git-ignored; never commit it, never paste it in an issue.
- If a key leaks, revoke it at once (BotFather `/revoke` for Telegram, the Helius / GMGN dashboards) and create a new one.
- Keep the dashboard on `127.0.0.1`. To reach it on a server, use an SSH tunnel.
- This bot needs no wallet and no private key. Anything asking for a seed phrase is a scam.
