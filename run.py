"""Start the volume bot and its dashboard:  .venv\\Scripts\\python run.py
Then open http://127.0.0.1:8200   (--open opens it in the browser automatically)"""
import logging
import os
import socket
import sys
import threading
import time
import webbrowser

import uvicorn

from vbot.api import create_app
from vbot.config import ROOT, load_config


def port_in_use(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(1)
        return s.connect_ex((host, port)) == 0


def main():
    cfg = load_config()
    host, port = cfg["server"]["host"], cfg["server"]["port"]
    url = f"http://{host}:{port}"
    open_browser = "--open" in sys.argv
    if port_in_use(host, port):
        # Never run two bots: Telegram would get every alert twice.
        print(f"\n  The bot is already running. Dashboard: {url}\n")
        if open_browser:
            webbrowser.open(url)
        return
    (ROOT / "data").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler(ROOT / "data" / "bot.log", encoding="utf-8")])
    print(f"\n  Buys Per Minute Volume Scanner -> {url}")
    print("  Keep this window open. Close it to stop the bot.\n")
    (ROOT / "data" / "bot.pid").write_text(str(os.getpid()))
    if open_browser:
        threading.Thread(target=lambda: (time.sleep(3), webbrowser.open(url)), daemon=True).start()
    uvicorn.run(create_app(cfg), host=host, port=port, log_level="warning")


if __name__ == "__main__":
    main()
