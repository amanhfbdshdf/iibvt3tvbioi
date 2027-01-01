"""
Quotex bridge for Riseonbot (started automatically by the bot).
Credentials are NOT stored here: the bot sends them via POST /login (from the admin panel).
    POST /login   {email, password, host}  -> start connecting
    POST /pin     {pin}                    -> answer Quotex email PIN
    GET  /status                           -> {state, message}
    GET  /v1/candles?symbol=EURUSD_otc&tf=60&limit=250
All calls need  Authorization: Bearer <BRIDGE_TOKEN>  (set by the bot). Demo account is used.
"""
import asyncio, hmac, logging, os, time
from aiohttp import web
from pyquotex.stable_api import Quotex

HTTP = {"error": ""}  # last page Quotex refused, e.g. "403 Forbidden"


def _reason(response):
    HTTP["error"] = f"{response.status_code} {response.reason}".strip()
    try:  # tells apart a Cloudflare challenge from a plain refusal by the site
        h = response.headers
        HTTP["detail"] = f"server={h.get('server')} cf-mitigated={h.get('cf-mitigated')} cf-ray={h.get('cf-ray')}"
    except Exception:
        HTTP["detail"] = ""
    return HTTP["error"]


try:  # pyquotex bug: it reads .reason_phrase, which curl_cffi responses do not have, and hides the real error
    from curl_cffi.requests import Response
    if not hasattr(Response, "reason_phrase"):
        Response.reason_phrase = property(_reason)
except ImportError:
    pass

HERE = os.path.dirname(os.path.abspath(__file__))
_envf = os.path.join(HERE, ".env")
if os.path.exists(_envf):  # tiny .env reader (QUOTEX_EMAIL, QUOTEX_PASSWORD, ...)
    for _l in open(_envf, encoding="utf-8"):
        if "=" in _l and not _l.lstrip().startswith("#"):
            _k, _v = _l.rstrip("\r\n").split("=", 1)
            os.environ.setdefault(_k.strip(), _v)
TOKEN = os.getenv("BRIDGE_TOKEN", "").strip()
_tf = os.path.join(HERE, "token.txt")
if not TOKEN and os.path.exists(_tf):
    TOKEN = open(_tf).read().strip()
LOCAL_LOGIN = bool(os.getenv("QUOTEX_EMAIL") and os.getenv("QUOTEX_PASSWORD"))  # account kept on this laptop
ON_RENDER = bool(os.getenv("RENDER"))  # Render sets this itself
PORT = int(os.getenv("BRIDGE_PORT") or (os.getenv("PORT") if ON_RENDER else None) or "5001")
HOST = "0.0.0.0" if ON_RENDER else "127.0.0.1"
ALLOWED_TF = {60, 300}
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bridge")

S = {"state": "idle", "message": "Not configured", "client": None, "creds": None, "task": None, "pin": None}
lock = asyncio.Lock()  # one candle request at a time


def set_state(state, message=""):
    S["state"], S["message"] = state, message
    log.info("state=%s %s", state, message)


async def otp(message: str) -> str:
    if S.get("local"):  # account stored on the laptop: ask for the PIN in this window
        set_state("pin_required", "Quotex PIN is laptop ki window mein maanga ja raha hai")
        return (await asyncio.to_thread(input, "\nQuotex ne email par PIN bheja. PIN yahan type karke Enter dabayein: ")).strip()
    S["pin"] = asyncio.get_running_loop().create_future()
    set_state("pin_required", "Quotex ne aapki email par PIN bheja hai. Panel mein PIN daalein.")
    try:
        return str(await asyncio.wait_for(S["pin"], timeout=300)).strip()
    finally:
        S["pin"] = None


# Automatic reconnect: waits longer after each failure, and never retries a refusal or a wrong password.
NO_AUTO = ("blocked", "rate_limited", "auth")
RETRY = {"kind": "", "fails": 0, "next": 0.0}


def classify(why):
    code, text = HTTP["error"][:3], str(why).lower()
    if code == "403":
        return "blocked", f"Quotex ne is server ki request mana ki ({HTTP['error']}). Login page hi nahi khula, isliye ye password ki galti nahi lagti."
    if code == "429":
        return "rate_limited", "Bahut zyada requests (429). Kam se kam 15 minute rukein."
    if code.startswith("5"):
        return "server", f"Quotex server error ({HTTP['error']})."
    if "resolve" in text or "getaddrinfo" in text:
        return "dns", f"DNS error: {why}"
    if "ssl" in text or "certificate" in text or "tls" in text:
        return "tls", f"TLS error: {why}"
    if isinstance(why, asyncio.TimeoutError) or "timed out" in text or "timeout" in text:
        return "timeout", "Network timeout."
    if "rejected" in text:
        return "session", "Session expire ya reject ho gaya."
    if "password" in text or "credential" in text or "invalid email" in text:
        return "auth", f"Quotex ne login reject kiya: {why}"
    return "unknown", f"Login failed: {why}"


def note_failure(why):
    kind, message = classify(why)
    RETRY["kind"], RETRY["fails"] = kind, RETRY["fails"] + 1
    RETRY["next"] = time.monotonic() + min(30 * 2 ** (RETRY["fails"] - 1), 1800)
    log.error("connect_failed kind=%s attempt=%s http=%r %s reason=%r", kind, RETRY["fails"], HTTP["error"],
              HTTP.get("detail", ""), str(why)[:200])
    set_state("error", message)


async def close_client():
    c, S["client"] = S["client"], None
    if c:
        try:
            await asyncio.wait_for(c.close(), 10)
        except Exception as e:
            log.warning("close_failed %s", e)


async def connect_task():
    creds = S["creds"]
    c = None
    try:
        await close_client()
        set_state("connecting", "Quotex se connect ho raha hai...")
        HTTP["error"] = HTTP["detail"] = ""
        c = Quotex(email=creds["email"], password=creds["password"], lang="en",
                   host=creds.get("host") or "quotex.com", on_otp_callback=otp)
        ok, reason = await asyncio.wait_for(c.connect(), 360)  # leaves 5 minutes for the PIN
        if not ok and "rejected" in str(reason).lower():
            # The saved session had expired. The library has now dropped it, so this try does a fresh login.
            ok, reason = await asyncio.wait_for(c.connect(), 360)
        if ok:
            S["client"], c = c, None
            RETRY.update(kind="", fails=0, next=0.0)
            log.info("connected")
            set_state("connected", "Connected (demo account)")
        else:
            note_failure(reason)
    except Exception as e:
        note_failure(e)
    finally:
        if c is not None:  # failed or cancelled attempt: free its connection
            try:
                await asyncio.wait_for(c.close(), 10)
            except Exception:
                pass


def busy():
    return S["task"] is not None and not S["task"].done()


async def monitor():
    """Notices a dropped connection and reconnects, within the limits above."""
    while True:
        await asyncio.sleep(60)
        try:
            if S["creds"]:
                await reconnect_if_needed()
        except Exception as e:
            log.warning("monitor %s", e)


async def on_cleanup(_):
    for name in ("monitor_task", "clock_task", "task"):
        if S.get(name):
            S[name].cancel()
    await close_client()


@web.middleware
async def auth(request, handler):
    if request.path == "/health":  # no secrets here; used by Render and uptime monitors
        return web.json_response({"ok": True})
    given = request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
    if not TOKEN or not hmac.compare_digest(given, TOKEN):
        return web.json_response({"error": "unauthorized"}, status=401)
    return await handler(request)


async def login(request):
    if S.get("local"):
        return web.json_response({"ok": True, "note": "account is configured on the laptop"})
    b = await request.json()
    email, password = str(b.get("email", "")).strip(), str(b.get("password", ""))
    host = str(b.get("host", "quotex.com")).strip() or "quotex.com"
    if not email or not password:
        return web.json_response({"error": "email and password required"}, status=400)
    new = {"email": email, "password": password, "host": host}
    if RETRY["kind"] in NO_AUTO and new == S["creds"] and time.monotonic() < RETRY["next"]:
        return web.json_response({"ok": True})  # same details, just refused: status keeps showing why
    if busy():
        if new == S["creds"]:
            return web.json_response({"ok": True})  # already connecting; a second attempt only adds load
        S["task"].cancel()
    RETRY.update(kind="", fails=0, next=0.0)
    S["creds"] = {"email": email, "password": password, "host": host}
    S["task"] = asyncio.create_task(connect_task())
    return web.json_response({"ok": True})


async def pin(request):
    b = await request.json()
    if not S["pin"] or S["pin"].done():
        return web.json_response({"error": "PIN abhi maanga nahi gaya"}, status=409)
    S["pin"].set_result(str(b.get("pin", "")))
    return web.json_response({"ok": True})


async def logout(_):
    if S["task"] and not S["task"].done():
        S["task"].cancel()
    c, S["client"], S["creds"] = S["client"], None, None
    if c:
        try:
            await c.close()
        except Exception:
            pass
    set_state("idle", "Disconnected")
    return web.json_response({"ok": True})


async def status(_):
    live = False
    c = S["client"]
    if c is not None and S["state"] == "connected":
        try:
            live = await c.check_connect()
        except Exception:
            live = False
    return web.json_response({"state": S["state"], "message": S["message"], "live": live, "error_kind": RETRY["kind"]})


async def reconnect_if_needed():
    c = S["client"]
    ok = False
    if c is not None:
        try:
            ok = await c.check_connect()
        except Exception:
            ok = False
    if ok:
        return True
    if S["creds"] and not busy() and RETRY["kind"] not in NO_AUTO and time.monotonic() >= RETRY["next"]:
        S["task"] = asyncio.create_task(connect_task())
    return False


CACHE = {}
CLOCK = {"value": None, "seen": 0.0}  # last change of Quotex's clock, and when we saw it


def server_now():
    """Quotex's clock, or None when no fresh value arrived (an old value would make the bot think its own clock is wrong)."""
    try:
        v = float(S["client"].api.timesync.server_timestamp)
    except Exception:
        return None
    v = v / 1000.0 if v > 1e12 else v
    now = time.monotonic()
    if v != CLOCK["value"]:
        first = CLOCK["value"] is None
        CLOCK["value"], CLOCK["seen"] = v, 0.0 if first else now
    age = now - CLOCK["seen"]
    return v + age if CLOCK["seen"] and age < 3 else None


async def watch_clock():
    while True:
        if S["client"] is not None:
            server_now()
        await asyncio.sleep(0.5)


async def price(request):
    """Latest live tick for one symbol."""
    symbol = request.query.get("symbol", "")
    if not symbol.replace("_", "").isalnum():
        return web.json_response({"error": "unsupported symbol"}, status=400)
    if not await reconnect_if_needed():
        return web.json_response({"error": f"Quotex not connected ({S['state']}: {S['message']})"}, status=503)
    try:
        c = S["client"]
        ticks = lambda: c.api.realtime_price.get(symbol) or []
        before = ticks()[-1] if ticks() else None
        async with lock:
            await c.start_candles_stream(symbol, 60)
        for _ in range(80):  # wait up to 8 s for a NEW tick; an old one is not a live price
            if ticks() and ticks()[-1] is not before:
                t = ticks()[-1]
                return web.json_response({"symbol": symbol, "price": float(t["price"]), "time": float(t["time"])})
            await asyncio.sleep(0.1)
    except Exception as e:
        log.warning("price error %s: %s", symbol, e)
        return web.json_response({"error": str(e)}, status=502)
    return web.json_response({"error": f"{symbol} ka live price nahi aaya (market band ya naam galat)"}, status=404)


async def candles(request):
    symbol = request.query.get("symbol", "")
    try:
        tf = int(request.query.get("tf", "60"))
        limit = max(1, min(int(request.query.get("limit", "100")), 1000))
    except ValueError:
        return web.json_response({"error": "bad tf/limit"}, status=400)
    if tf not in ALLOWED_TF or not symbol.replace("_", "").isalnum():
        return web.json_response({"error": "unsupported symbol or tf (use 60 or 300)"}, status=400)
    if not await reconnect_if_needed():
        return web.json_response({"error": f"Quotex not connected ({S['state']}: {S['message']})"}, status=503)
    try:
        async with lock:
            store = CACHE.setdefault((symbol, tf), {})
            data = []
            if len(store) >= min(limit, 60):   # already have history: only ask for the candles since the last visit (fast)
                newest = max(store)
                span = int((time.time() - newest) // tf) + 8
                part = await S["client"].get_candles(symbol, time.time(), span * tf, tf) if span <= 60 else []
                times = [int(c["time"]) for c in part or []]
                if times and min(times) <= newest + tf and max(times) >= time.time() - 4 * tf:   # no hole in the history
                    for c in part:
                        store[int(c["time"])] = c
                    data = list(store.values())
                else:
                    store.clear()
            if not data:
                if limit > 20:   # deep history (Quotex returns only a short window per plain request)
                    try:
                        data = await S["client"].get_historical_candles(symbol, (limit + 5) * tf, tf, max_workers=1, timeout=20)
                    except Exception as ex:
                        log.warning("historical candles %s: %s", symbol, ex)
                        data = []
                if not data or len(data) < min(limit, 40):   # fallback: plain request, paged backwards
                    got = {int(c["time"]): c for c in (data or [])}
                    end = time.time()
                    chunk = min(limit, 60)
                    for _ in range(10):
                        part = await S["client"].get_candles(symbol, end, chunk * tf, tf)
                        if not part:
                            break
                        before = len(got)
                        for c in part:
                            got[int(c["time"])] = c
                        if len(got) >= limit or len(got) == before:
                            break
                        end = min(int(c["time"]) for c in part) - 1
                    data = list(got.values())
                if data and limit > 20:
                    store.update({int(c["time"]): c for c in data})
            if len(store) > 1200:
                for t in sorted(store)[:-1000]:
                    del store[t]
            log.info("candles %s tf=%s -> %s", symbol, tf, len(data))
    except Exception as e:
        log.warning("candles error %s: %s", symbol, e)
        return web.json_response({"error": str(e)}, status=502)
    if not data:
        return web.json_response({"error": f"no candles for {symbol} (asset closed or wrong name)"}, status=404)
    out = sorted(({"time": int(c["time"]), "open": float(c["open"]), "high": float(c["high"]),
                   "low": float(c["low"]), "close": float(c["close"])} for c in data), key=lambda c: c["time"])
    server_time = server_now()
    return web.json_response({"symbol": symbol, "tf": tf, "candles": out[-limit:], "serverTime": server_time, "bridgeTime": time.time()})


async def assets(_):
    """Every instrument Quotex lists for this account (name, symbol, open/closed, payout)."""
    if not await reconnect_if_needed():
        return web.json_response({"error": f"Quotex not connected ({S['state']}: {S['message']})"}, status=503)
    rows = []
    try:
        async with lock:
            for attempt in range(4):
                c = S["client"]
                try:
                    rows = await c.get_instruments(timeout=15)
                except TypeError:
                    rows = await c.get_instruments()
                except Exception as e:
                    log.warning("instruments try %s: %s", attempt + 1, e)
                    rows = []
                if not rows:  # some versions keep the list on the api object
                    rows = getattr(getattr(c, "api", None), "instruments", None) or []
                if rows:
                    break
                try:  # ask Quotex again, then wait a little
                    await c.api.get_instruments()
                except Exception:
                    pass
                await asyncio.sleep(3)
    except Exception as e:
        return web.json_response({"error": str(e)}, status=502)
    log.info("instruments received: %s", len(rows or []))
    out = []
    for i in rows or []:
        try:
            sym = str(i[1])
            if not sym or not sym.replace("_", "").replace("-", "").isalnum():
                continue
            def num(v):
                try:
                    return float(v)
                except Exception:
                    return None
            out.append({"symbol": sym, "name": str(i[2]).replace("\n", " ").strip(), "otc": sym.lower().endswith("_otc"),
                        "type": str(i[3]) if len(i) > 3 else "", "open": bool(i[14]) if len(i) > 14 else True,
                        "payout": num(i[5]), "payout1m": num(i[-9]) if len(i) > 9 else None, "payout5m": num(i[-8]) if len(i) > 9 else None})
        except Exception:
            continue
    if not out:
        return web.json_response({"error": "Quotex ne asset list nahi bheji (thori der baad dobara try karein)"}, status=404)
    return web.json_response({"assets": out})


async def on_start(_):
    S["monitor_task"] = asyncio.create_task(monitor())
    S["clock_task"] = asyncio.create_task(watch_clock())
    if LOCAL_LOGIN:
        S["local"] = not ON_RENDER  # Render has no terminal: the PIN must come from the panel
        S["creds"] = {"email": os.environ["QUOTEX_EMAIL"].strip(), "password": os.environ["QUOTEX_PASSWORD"],
                      "host": os.getenv("QUOTEX_HOST", "quotex.com").strip() or "quotex.com"}
        S["task"] = asyncio.create_task(connect_task())


def main():
    global TOKEN
    if not TOKEN:  # no token given: make one and remember it
        import secrets
        TOKEN = secrets.token_hex(24)
        open(_tf, "w").write(TOKEN)
    app = web.Application(middlewares=[auth])
    app.on_startup.append(on_start)
    app.on_cleanup.append(on_cleanup)
    app.add_routes([web.post("/login", login), web.post("/pin", pin), web.post("/logout", logout),
                    web.get("/status", status), web.get("/v1/candles", candles), web.get("/v1/price", price), web.get("/assets", assets)])
    web.run_app(app, host=HOST, port=PORT, print=None)


if __name__ == "__main__":
    main()
