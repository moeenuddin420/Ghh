import requests
import time
import random
import json
import hashlib
import os
import sys
import asyncio
import base64
import threading
from datetime import datetime
from urllib.parse import unquote, quote
from collections import deque

# FastAPI
from fastapi import FastAPI
from fastapi.responses import JSONResponse
import uvicorn

# Telethon
try:
    from telethon import TelegramClient
    from telethon.tl.functions.messages import RequestWebViewRequest
    TELETHON_OK = True
except ImportError:
    TELETHON_OK = False

# ── CONFIG ────────────────────────────────────────────────────────────────────
BASE_URL     = "https://app.easypeasy.bot"
BOT_USERNAME = "easypeasylemon_bot"

# Render env vars
# TG_API_ID      - your Telegram API ID
# TG_API_HASH    - your Telegram API hash
# TG_SESSION_B64 - base64-encoded .session file content
# EP_COOKIES     - JSON string of cookies e.g. {"hash":"...","query_id":"..."}
# EP_UA          - User-Agent string (optional)
# PORT           - port for FastAPI (Render sets this automatically)

SESSION_PATH = "/tmp/ep_session.session"
ACCOUNTS_DIR = "/tmp/pew_data"

# ── DYNAMIC DELAY CONFIG ──────────────────────────────────────────────────────
DELAYS = {
    "before_task"        : (1.5, 4.0),
    "after_track"        : (1.0, 3.0),
    "ad_watch_time"      : (15.0, 18.0),
    "before_check"       : (2.0, 5.0),
    "after_task_success" : (6.0, 15.0),
    "task_fail_pause"    : (5.0, 12.0),
    "retry_pause"        : (3.0, 7.0),
}

HIBERNATE_MIN_MINUTES = 10
HIBERNATE_MAX_MINUTES = 20
HIBERNATE_CHECK_MIN   = 90
HIBERNATE_CHECK_MAX   = 180

BASE_HEADERS = {
    "Accept"            : "application/json, text/javascript, */*; q=0.01",
    "Accept-Encoding"   : "gzip, deflate, br, zstd",
    "Accept-Language"   : "en-US,en;q=0.9",
    "X-Requested-With"  : "XMLHttpRequest",
    "Origin"            : BASE_URL,
    "Referer"           : f"{BASE_URL}/tasks/advtg/",
    "Sec-Ch-Ua"         : '"Not-A.Brand";v="24", "Microsoft Edge";v="146", "Chromium";v="146"',
    "Sec-Ch-Ua-Mobile"  : "?0",
    "Sec-Ch-Ua-Platform": '"Windows"',
    "Sec-Fetch-Dest"    : "empty",
    "Sec-Fetch-Mode"    : "cors",
    "Sec-Fetch-Site"    : "same-origin",
}

# ── SHARED STATE ──────────────────────────────────────────────────────────────
state = {
    "running"       : False,
    "status"        : "idle",        # idle | running | stopped | hibernating | error
    "total_tasks"   : 0,
    "total_earned"  : 0,
    "last_activity" : None,
    "last_task_at"  : None,
    "started_at"    : None,
    "account_id"    : None,
    "cookies"       : {},
    "error"         : None,
}

log_buffer = deque(maxlen=500)
bot_thread  = None
stop_event  = threading.Event()

# ── UTILS ─────────────────────────────────────────────────────────────────────
def safe_str(text):
    if isinstance(text, str):
        return text.encode('utf-8', errors='replace').decode('utf-8')
    return str(text)

def log(msg):
    safe_msg = safe_str(msg)
    ts   = datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {safe_msg}"
    try: print(line, flush=True)
    except Exception: pass
    log_buffer.append(line)
    state["last_activity"] = datetime.now().isoformat()

def human_delay(key, label=""):
    if stop_event.is_set():
        return
    min_s, max_s = DELAYS.get(key, (1.0, 3.0))
    d = random.uniform(min_s, max_s)
    if label:
        log(f"⏳ {label}: {d:.1f}s")
    # Sleep in small chunks so stop_event is respected
    deadline = time.time() + d
    while time.time() < deadline:
        if stop_event.is_set():
            break
        time.sleep(0.5)

def load_session_from_env():
    """Decode TG_SESSION_B64 env var and write to /tmp as a .session file."""
    b64 = os.environ.get("TG_SESSION_B64", "").strip()
    if not b64:
        log("⚠️  TG_SESSION_B64 not set — auto token refresh unavailable")
        return False
    try:
        data = base64.b64decode(b64)
        with open(SESSION_PATH, "wb") as f:
            f.write(data)
        log(f"✅ Session file written to {SESSION_PATH}")
        return True
    except Exception as e:
        log(f"❌ Failed to decode session: {safe_str(str(e))}")
        return False

def cookies_from_env():
    """Load cookies from EP_COOKIES env var (JSON string)."""
    raw = os.environ.get("EP_COOKIES", "").strip()
    if not raw:
        log("⚠️  EP_COOKIES not set!")
        return {}
    try:
        return json.loads(raw)
    except Exception as e:
        log(f"❌ Failed to parse EP_COOKIES: {safe_str(str(e))}")
        return {}

def build_account_id(cookies):
    cookie_str = "; ".join(f"{k}={v}" for k, v in cookies.items())
    return "ep_" + hashlib.md5(cookie_str.encode()).hexdigest()[:6]

# ── TOKEN MANAGER ─────────────────────────────────────────────────────────────
class TokenManager:
    def __init__(self):
        self.api_id   = os.environ.get("TG_API_ID")
        self.api_hash = os.environ.get("TG_API_HASH")
        # Strip the .session extension — Telethon adds it automatically
        self.session_path = SESSION_PATH.replace(".session", "")

    def is_configured(self):
        return bool(
            self.api_id and
            self.api_hash and
            TELETHON_OK and
            os.path.exists(SESSION_PATH)
        )

    def get_fresh_cookies(self):
        if not self.is_configured():
            log("❌ Token refresh not configured")
            return None

        log("🔄 Refreshing tokens via Telegram...")

        async def _fetch():
            async with TelegramClient(self.session_path, int(self.api_id), self.api_hash) as client:
                bot    = await client.get_entity(BOT_USERNAME)
                result = await client(RequestWebViewRequest(
                    peer=bot, bot=bot,
                    platform='android',
                    url='https://app.easypeasy.bot/',
                ))
                init_data = unquote(
                    result.url.split('tgWebAppData=')[1].split('&')[0]
                )

                s = requests.Session()
                s.get(f"{BASE_URL}/?redir=dashboard",
                      headers={"User-Agent": "TelegramBot (like TwitterBot)"},
                      timeout=10)

                r = s.post(
                    f"{BASE_URL}/auth/tg/?redir=dashboard",
                    headers={
                        "X-Requested-With" : "XMLHttpRequest",
                        "Content-Type"     : "application/x-www-form-urlencoded; charset=UTF-8",
                        "Origin"           : BASE_URL,
                        "Referer"          : f"{BASE_URL}/?redir=dashboard",
                    },
                    data="initData=" + quote(init_data) + "&platform=android",
                    allow_redirects=False,
                    timeout=10
                )

                cookies = {}
                for h in r.raw.headers.getlist('Set-Cookie'):
                    parts = h.split(';')[0].split('=', 1)
                    if len(parts) == 2 and 'deleted' not in parts[1]:
                        cookies[parts[0].strip()] = parts[1].strip()

                return cookies

        try:
            cookies = asyncio.run(_fetch())
            if cookies:
                log(f"✅ Fresh tokens! hash={cookies.get('hash','?')[:8]}...")
                return cookies
            else:
                log("❌ Token refresh failed — cookies empty")
                return None
        except Exception as e:
            log(f"❌ Token refresh error: {safe_str(str(e))}")
            return None

# ── BOT ───────────────────────────────────────────────────────────────────────
class EasyPeasyBot:
    def __init__(self, cookies, ua, token_mgr):
        self.token_mgr  = token_mgr
        self.cookies    = cookies
        self.ua         = ua
        self.session    = self._new_session()

    def _new_session(self):
        s = requests.Session()
        h = dict(BASE_HEADERS)
        h["User-Agent"] = self.ua
        s.headers.update(h)
        for k, v in self.cookies.items():
            s.cookies.set(k, v, domain="app.easypeasy.bot")
        return s

    def _is_session_expired(self, response_text):
        t = response_text.strip().lower()
        return (
            "auth/tg" in t or
            "initdata" in t or
            "window.telegram.webapp" in t or
            t.startswith("<!doctype") or
            t.startswith("<html")
        )

    def _refresh_tokens(self):
        log("🔑 Session expired — auto-refreshing tokens...")
        state["status"] = "refreshing_token"
        cookies = self.token_mgr.get_fresh_cookies()
        if not cookies:
            log("❌ Token refresh failed! Waiting 60s...")
            state["error"] = "Token refresh failed"
            time.sleep(60)
            return False
        self.cookies         = cookies
        state["cookies"]     = cookies
        self.session         = self._new_session()
        state["error"]       = None
        log("✅ Tokens refreshed! Resuming...")
        return True

    def _fingerprint(self):
        fp = {
            "finger[ua]"                          : self.ua,
            "finger[videoCard][vendor]"           : "Google Inc. (Intel)",
            "finger[videoCard][renderer]"         : "ANGLE (Intel, Intel(R) HD Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)",
            "finger[viewPort][h]"                 : str(random.randint(560, 650)),
            "finger[viewPort][w]"                 : str(random.randint(370, 420)),
            "finger[platform]"                    : "Win32",
            "finger[dpr]"                         : "1",
            "finger[multimediaDevices][speakers]" : "1",
            "finger[multimediaDevices][micros]"   : "1",
            "finger[multimediaDevices][webcams]"  : random.choice(["0", "1"]),
        }
        try:
            r = self.session.post(f"{BASE_URL}/track/", data=fp, timeout=10)
            log(f"📡 Track: {r.status_code}")
        except Exception as e:
            log(f"⚠️  Track: {safe_str(str(e))}")

    def _check_limit_cleared(self):
        try:
            r = self.session.post(f"{BASE_URL}/tasks/control/check.php", data={}, timeout=10)
            if self._is_session_expired(r.text):
                return False
            d   = r.json()
            msg = safe_str(d.get("message", "")).lower()
            return "limit" not in msg and "лимит" not in msg
        except Exception:
            return False

    def _hibernate_on_limit(self, msg=""):
        mins  = random.randint(HIBERNATE_MIN_MINUTES, HIBERNATE_MAX_MINUTES)
        total = mins * 60
        log(f"😴 Limit hit — hibernating {mins} min")
        state["status"] = "hibernating"

        start      = time.time()
        check_iv   = random.randint(HIBERNATE_CHECK_MIN, HIBERNATE_CHECK_MAX)
        last_check = start

        while not stop_event.is_set():
            elapsed   = time.time() - start
            remaining = total - elapsed
            if remaining <= 0:
                break
            m, s = divmod(int(remaining), 60)
            print(f"\r🕒 Hibernating: {m:02d}:{s:02d} remaining   ", end="", flush=True)
            time.sleep(1)
            now = time.time()
            if now - last_check >= check_iv:
                last_check = now
                print()
                log("🔍 Checking if limit reset...")
                if self._check_limit_cleared():
                    log("✅ Limit cleared! Resuming...")
                    return
                else:
                    log("⏳ Still limited...")
                    check_iv = random.randint(HIBERNATE_CHECK_MIN, HIBERNATE_CHECK_MAX)

        print()
        log("⏰ Hibernation done — resuming")

    def do_task(self):
        log(f"─── Task #{state['total_tasks'] + 1} ───")

        human_delay("before_task", "before task")
        if stop_event.is_set(): return False
        self._fingerprint()
        human_delay("after_track", "after track")
        if stop_event.is_set(): return False
        human_delay("ad_watch_time", "watching ad")
        if stop_event.is_set(): return False
        human_delay("before_check", "before check")
        if stop_event.is_set(): return False

        try:
            r = self.session.post(f"{BASE_URL}/tasks/control/check.php", data={}, timeout=10)

            if self._is_session_expired(r.text):
                log("⚠️  Session expired detected!")
                if self.token_mgr.is_configured():
                    if self._refresh_tokens():
                        return False
                    return False
                else:
                    log("❌ No Telegram session configured — can't auto-refresh!")
                    state["error"] = "Session expired, no auto-refresh configured"
                    time.sleep(30)
                    return False

            d      = r.json()
            status = d.get("status", "")
            msg    = safe_str(d.get("message", ""))
            log(f"📋 {status} {msg[:60]}")

            if status == "ok":
                state["total_tasks"]  += 1
                state["total_earned"] += 2
                state["last_task_at"]  = datetime.now().isoformat()
                state["error"]         = None
                log(f"🍋 +2 lemons | Total:{state['total_earned']} | Tasks:{state['total_tasks']}")
                human_delay("after_task_success", "after task rest")
                return True

            msg_lower = msg.lower()
            if "limit" in msg_lower or "лимит" in msg_lower:
                self._hibernate_on_limit(msg)
                return False

            log(f"❌ {msg if msg else d}")
            human_delay("task_fail_pause", "fail pause")
            return False

        except Exception as e:
            err = safe_str(str(e))
            log(f"❌ check: {err}")
            if "Expecting value" in err or "JSONDecodeError" in err:
                log("🔑 Session expired (JSON error) — refreshing tokens...")
                if self.token_mgr.is_configured():
                    self._refresh_tokens()
                else:
                    log("❌ No session configured")
                    state["error"] = "Session expired"
                    time.sleep(30)
            else:
                human_delay("task_fail_pause", "fail pause")
            return False

    def verify_session(self):
        try:
            r = self.session.get(f"{BASE_URL}/dashboard/", timeout=10)
            if self._is_session_expired(r.text):
                log("⚠️  Session expired on startup!")
                if self.token_mgr.is_configured():
                    self._refresh_tokens()
                else:
                    log("❌ Configure TG_SESSION_B64, TG_API_ID, TG_API_HASH for auto-refresh")
                    state["error"] = "Session expired on startup"
            else:
                log("✅ Session valid!")
        except Exception as e:
            log(f"⚠️  Startup check: {safe_str(str(e))}")

# ── BOT LOOP (runs in thread) ─────────────────────────────────────────────────
def bot_loop():
    global bot_instance

    # Load cookies
    cookies = state["cookies"]
    if not cookies:
        log("❌ No cookies available — bot cannot start")
        state["status"]  = "error"
        state["error"]   = "No cookies configured"
        state["running"] = False
        return

    ua = os.environ.get("EP_UA",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
    )

    token_mgr    = TokenManager()
    bot_instance = EasyPeasyBot(cookies, ua, token_mgr)

    state["account_id"] = build_account_id(cookies)
    state["started_at"] = datetime.now().isoformat()
    state["status"]     = "running"
    state["error"]      = None

    log(f"🚀 pew.py | account: {state['account_id']}")
    log(f"🔑 Auto token refresh: {'✅' if token_mgr.is_configured() else '❌ not configured'}")

    bot_instance.verify_session()

    while not stop_event.is_set():
        if state["status"] not in ("running", "hibernating", "refreshing_token"):
            break
        state["status"] = "running"
        result = bot_instance.do_task()
        if stop_event.is_set():
            break
        if not result:
            log("⏳ Retrying soon...")
            human_delay("retry_pause")

    log("⛔ Bot stopped")
    log(f"📊 Final — Tasks:{state['total_tasks']} | Earned:{state['total_earned']} lemons")
    state["running"] = False
    state["status"]  = "stopped"

# ── FASTAPI ───────────────────────────────────────────────────────────────────
app = FastAPI(title="pew.py", description="EasyPeasy bot control API")

@app.get("/status")
def get_status():
    return JSONResponse({
        "status"        : state["status"],
        "running"       : state["running"],
        "account_id"    : state["account_id"],
        "total_tasks"   : state["total_tasks"],
        "total_earned"  : state["total_earned"],
        "last_activity" : state["last_activity"],
        "last_task_at"  : state["last_task_at"],
        "started_at"    : state["started_at"],
        "error"         : state["error"],
        "telethon_ok"   : TELETHON_OK,
        "token_refresh" : TokenManager().is_configured(),
    })

@app.post("/start")
def start_bot():
    global bot_thread

    if state["running"]:
        return JSONResponse({"ok": False, "msg": "Bot is already running"})

    # Reload cookies fresh each start
    cookies = cookies_from_env()
    if not cookies:
        return JSONResponse({"ok": False, "msg": "EP_COOKIES env var not set or invalid"})

    state["cookies"] = cookies
    state["running"] = True
    state["status"]  = "starting"

    stop_event.clear()
    bot_thread = threading.Thread(target=bot_loop, daemon=True)
    bot_thread.start()

    log("▶️  Bot started via API")
    return JSONResponse({"ok": True, "msg": "Bot started"})

@app.post("/stop")
def stop_bot():
    if not state["running"]:
        return JSONResponse({"ok": False, "msg": "Bot is not running"})

    log("⛔ Stop requested via API")
    stop_event.set()
    state["status"] = "stopping"
    return JSONResponse({"ok": True, "msg": "Stop signal sent — bot will stop after current task"})

@app.get("/logs")
def get_logs(lines: int = 100):
    lines = min(lines, 500)
    recent = list(log_buffer)[-lines:]
    return JSONResponse({"lines": recent, "total_buffered": len(log_buffer)})

@app.post("/refresh-token")
def refresh_token():
    if not state["running"]:
        return JSONResponse({"ok": False, "msg": "Bot is not running — start it first"})

    token_mgr = TokenManager()
    if not token_mgr.is_configured():
        return JSONResponse({"ok": False, "msg": "Telegram session not configured (TG_SESSION_B64, TG_API_ID, TG_API_HASH missing)"})

    log("🔄 Manual token refresh requested via API")

    def _do_refresh():
        cookies = token_mgr.get_fresh_cookies()
        if cookies and bot_instance:
            bot_instance.cookies     = cookies
            bot_instance.session     = bot_instance._new_session()
            state["cookies"]         = cookies

    t = threading.Thread(target=_do_refresh, daemon=True)
    t.start()

    return JSONResponse({"ok": True, "msg": "Token refresh started in background — check /logs"})

@app.get("/account")
def get_account():
    cookies = state.get("cookies", {})
    return JSONResponse({
        "account_id"   : state["account_id"],
        "total_tasks"  : state["total_tasks"],
        "total_earned" : state["total_earned"],
        "started_at"   : state["started_at"],
        "cookie_keys"  : list(cookies.keys()),
        "has_cookies"  : bool(cookies),
    })

@app.post("/account/update-cookies")
async def update_cookies(request_data: dict):
    """Update cookies on the fly. Body: {"cookies": {"hash": "...", ...}}"""
    new_cookies = request_data.get("cookies", {})
    if not new_cookies:
        return JSONResponse({"ok": False, "msg": "No cookies provided"})

    state["cookies"] = new_cookies
    if bot_instance:
        bot_instance.cookies = new_cookies
        bot_instance.session = bot_instance._new_session()
        log("🔄 Cookies updated via API")

    return JSONResponse({"ok": True, "msg": "Cookies updated", "cookie_keys": list(new_cookies.keys())})

@app.get("/")
def root():
    return JSONResponse({
        "name"     : "pew.py",
        "version"  : "1.0",
        "endpoints": ["/status", "/start", "/stop", "/logs", "/refresh-token", "/account", "/account/update-cookies"]
    })

# ── ENTRY POINT ───────────────────────────────────────────────────────────────
bot_instance = None

def main():
    os.makedirs(ACCOUNTS_DIR, exist_ok=True)

    log("🍋 pew.py starting up...")
    log(f"🔧 Telethon: {'✅' if TELETHON_OK else '❌ not installed'}")

    # Write session file from env
    load_session_from_env()

    # Pre-load cookies into state so /status shows them even before /start
    cookies = cookies_from_env()
    if cookies:
        state["cookies"]    = cookies
        state["account_id"] = build_account_id(cookies)
        log(f"✅ Cookies loaded — account: {state['account_id']}")
    else:
        log("⚠️  No EP_COOKIES set — call /account/update-cookies or set env var")

    port = int(os.environ.get("PORT", 8000))
    log(f"🌐 FastAPI on port {port}")

    uvicorn.run(app, host="0.0.0.0", port=port)

if __name__ == "__main__":
    main()
