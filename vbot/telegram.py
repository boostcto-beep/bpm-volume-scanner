"""Telegram bot (Bot API over HTTPS, long polling: no public server needed).

Three values in .env:
  TELEGRAM_OWNER_ID   you (your Telegram user ID): the only one who can change settings
  TELEGRAM_CHAT_ID    where alerts go: your private chat, or a group
  TELEGRAM_THREAD_ID  optional: the topic of that group (forum groups)

First /start in private: you become the owner and alerts go to your private chat.
/here typed by the owner inside a group topic moves the alerts there; /private moves them back.
In the alerts group, anyone may use the read-only commands (/use, /status, /alerts).
Commands of other bots (Phanes /help...) are ignored in groups.
"""
import asyncio
import html
import json
import logging
import re

import httpx

from vbot.config import ROOT

log = logging.getLogger("telegram")
API = "https://api.telegram.org/bot{token}/{method}"
PUBLIC_COMMANDS = {"start", "use", "status", "alerts", "best", "ppnl"}   # /ppnl, not /pnl: Phanes owns /pnl   # /use, not /help: Phanes already owns /help
OWNER_COMMANDS = {"level", "pause", "resume", "here", "private"}


def save_env(key: str, value: str):
    env = ROOT / ".env"
    text = env.read_text(encoding="utf-8") if env.exists() else ""
    if re.search(rf"^{key}=.*$", text, flags=re.M):
        text = re.sub(rf"^{key}=.*$", f"{key}={value}", text, flags=re.M)
    else:
        text = text.rstrip("\n") + f"\n{key}={value}\n"
    env.write_text(text, encoding="utf-8")


class Telegram:
    def __init__(self, cfg: dict, health):
        t = cfg["telegram"]
        self.token = t["token"]
        self.chat_id = t["chat_id"]
        self.thread_id = t["thread_id"]
        self.owner_id = t["owner_id"]
        # Before groups existed, the chat ID was always the owner's private chat (same number).
        if not self.owner_id and self.chat_id and not self.chat_id.startswith("-"):
            self.owner_id = self.chat_id
            save_env("TELEGRAM_OWNER_ID", self.owner_id)
        self.health = health
        self.http = httpx.AsyncClient(timeout=50)  # long polling waits up to 30 s
        self.username = None
        self.chat_title = None
        self.extra_chats: set[str] = set()   # premium group / free channel: buttons and public commands work there
        self.error = None

    @property
    def enabled(self) -> bool:
        return bool(self.token)

    @property
    def in_group(self) -> bool:
        return self.chat_id.startswith("-")

    def set_destination(self, chat_id: str, thread_id: str, title: str | None):
        self.chat_id, self.thread_id, self.chat_title = chat_id, thread_id, title
        save_env("TELEGRAM_CHAT_ID", chat_id)
        save_env("TELEGRAM_THREAD_ID", thread_id)

    async def call(self, method: str, **params):
        try:
            r = await self.http.post(API.format(token=self.token, method=method), json=params)
            body = r.json()
        except Exception as e:   # network, SSL, bad JSON: never let it kill the polling loop
            self.health.error("Telegram", f"{method}: network error")
            self.error = str(e) or "network error"
            return None
        if not body.get("ok"):
            msg = body.get("description", f"HTTP {r.status_code}")
            self.health.error("Telegram", f"{method}: {msg}")
            self.error = msg
            extra = body.get("parameters") or {}
            if r.status_code == 429:
                await asyncio.sleep(extra.get("retry_after", 5))
            # Enabling topics turns a group into a supergroup with a new ID: follow it.
            if extra.get("migrate_to_chat_id") and str(params.get("chat_id")) == self.chat_id:
                self.set_destination(str(extra["migrate_to_chat_id"]), self.thread_id, self.chat_title)
                log.info("group upgraded to a supergroup: chat ID updated")
            return None
        self.health.success("Telegram")
        self.error = None
        return body["result"]

    async def send(self, text: str, buttons: list[list[tuple[str, str]]] | None = None,
                   chat_id: str | None = None, thread_id: str | None = None,
                   reply_to: int | None = None) -> dict | None:
        """Sends a message; returns it (with its message_id) or None."""
        target = chat_id or self.chat_id
        if not self.enabled or not target:
            return None
        thread = thread_id if chat_id else self.thread_id
        params = {"chat_id": target, "text": text, "parse_mode": "HTML",
                  "disable_web_page_preview": True}
        if thread:
            params["message_thread_id"] = int(thread)
        if reply_to:
            params["reply_parameters"] = {"message_id": reply_to, "allow_sending_without_reply": True}
        if buttons:
            params["reply_markup"] = keyboard(buttons)
        return await self.call("sendMessage", **params)

    async def send_photo(self, photo: bytes, caption: str = "", chat_id: str | None = None,
                         thread_id: str | None = None, reply_to: int | None = None) -> dict | None:
        target = chat_id or self.chat_id
        if not self.enabled or not target:
            return None
        data = {"chat_id": target, "caption": caption, "parse_mode": "HTML"}
        if thread_id:
            data["message_thread_id"] = str(thread_id)
        if reply_to:
            data["reply_parameters"] = json.dumps({"message_id": reply_to, "allow_sending_without_reply": True})
        try:
            r = await self.http.post(API.format(token=self.token, method="sendPhoto"), data=data,
                                     files={"photo": ("pnl.jpg", photo, "image/jpeg")})
            body = r.json()
        except Exception as e:
            log.warning("sendPhoto failed: %r", e)
            self.health.error("Telegram", "sendPhoto: network error")
            self.error = str(e) or "network error"
            return None
        if not body.get("ok"):
            self.health.error("Telegram", f"sendPhoto: {body.get('description')}")
            log.warning("sendPhoto failed: %s", body.get("description"))
            return None
        return body["result"]

    async def edit(self, chat_id: str, message_id: int, text: str, buttons=None) -> bool:
        params = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
                  "disable_web_page_preview": True}
        if buttons:
            params["reply_markup"] = keyboard(buttons)
        return await self.call("editMessageText", **params) is not None

    async def run(self, on_command, on_callback=None):
        """Long-polls commands and button presses.
        on_command(name, args, is_owner) -> reply text (HTML) or (text, buttons).
        on_callback(data, is_owner) -> {"text", "buttons", "toast"} to edit the pressed message, or None."""
        if not self.enabled:
            return
        me = await self.call("getMe")
        self.username = (me or {}).get("username")
        if self.in_group:
            chat = await self.call("getChat", chat_id=self.chat_id)
            self.chat_title = (chat or {}).get("title")
        offset = None
        while True:
            params = {"timeout": 30, "allowed_updates": ["message", "callback_query"]}
            if offset:
                params["offset"] = offset
            updates = await self.call("getUpdates", **params)
            if updates is None:
                await asyncio.sleep(10)
                continue
            for u in updates:
                offset = u["update_id"] + 1
                try:
                    if "callback_query" in u:
                        await self._handle_callback(u["callback_query"], on_callback)
                    else:
                        await self._handle(u.get("message") or {}, on_command)
                except Exception:  # never let a command kill the bot
                    log.exception("command failed")

    async def _handle_callback(self, cq: dict, on_callback):
        msg = cq.get("message") or {}
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        user = str((cq.get("from") or {}).get("id", ""))
        is_owner = user == self.owner_id
        toast = None
        # buttons work in the alerts chat for everyone, and anywhere for the owner
        if on_callback and (chat_id == self.chat_id or chat_id in self.extra_chats or is_owner):
            out = await on_callback(cq.get("data") or "", is_owner)
            if out:
                toast = out.get("toast")
                if out.get("text"):
                    await self.edit(chat_id, msg.get("message_id"), out["text"], out.get("buttons"))
        await self.call("answerCallbackQuery", callback_query_id=cq["id"], **({"text": toast} if toast else {}))

    async def _handle(self, msg: dict, on_command):
        chat = msg.get("chat") or {}
        chat_id = str(chat.get("id", ""))
        thread = str(msg["message_thread_id"]) if msg.get("is_topic_message") else ""
        user = str((msg.get("from") or {}).get("id", ""))
        text = (msg.get("text") or "").strip()
        if not chat_id or not text.startswith("/"):
            return
        name, *args = text.split()
        name, _, mention = name[1:].partition("@")
        name = name.lower()
        log.info("command /%s (chat %s, topic %s)", name, chat_id, thread or "-")
        if mention and self.username and mention.lower() != self.username.lower():
            return  # command for another bot of the group
        is_private = chat.get("type") == "private"
        if not is_private and not mention and name not in PUBLIC_COMMANDS | OWNER_COMMANDS:
            return  # a command for another bot of the group (Phanes...): stay silent

        async def reply(t):
            if isinstance(t, dict) and t.get("photo"):      # /ppnl card: a photo in reply to the command
                await self.send_photo(t["photo"], t.get("caption", ""), chat_id=chat_id, thread_id=thread,
                                      reply_to=msg.get("message_id"))
                return
            text, buttons = t if isinstance(t, tuple) else (t, None)
            await self.send(text, buttons, chat_id=chat_id, thread_id=thread)

        if not self.owner_id and is_private and name == "start":
            self.owner_id = user
            save_env("TELEGRAM_OWNER_ID", user)
            self.set_destination(chat_id, "", None)
            log.info("Telegram owner linked")
        is_owner = user == self.owner_id

        if name == "here":
            if not is_owner:
                return
            if is_private:
                return await reply("Type /here inside the group topic where the alerts should go.")
            self.set_destination(chat_id, thread, chat.get("title"))
            where = "this topic" if thread else "this group"
            return await reply(f"✅ Buys Per Minute Volume Scanner alerts will be posted in {where}.")
        if name == "private":
            if not is_owner:
                return
            self.set_destination(self.owner_id, "", None)
            await self.send("✅ Alerts moved back to your private chat.")
            return

        allowed = is_owner or ((chat_id == self.chat_id or chat_id in self.extra_chats) and name in PUBLIC_COMMANDS)
        if not allowed:
            if is_private:
                await reply("This bot is private.")
            return  # stay silent in groups
        out = await on_command(name, args, is_owner)
        if out:
            await reply(out)

    async def close(self):
        await self.http.aclose()


def keyboard(buttons) -> dict:
    """Rows of (label, target): "cb:<data>" = callback button, anything else = URL button."""
    return {"inline_keyboard": [[{"text": t, "callback_data": u[3:]} if u.startswith("cb:") else {"text": t, "url": u}
                                 for t, u in row] for row in buttons]}


def esc(s) -> str:
    return html.escape(str(s if s is not None else ""))
