"""Long-running, restartable Deriv market monitor for Pinky Signals."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aiohttp
import modal

APP_NAME = "pinky-signals-monitor"
DERIV_PUBLIC_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
API_TIMEOUT = aiohttp.ClientTimeout(total=30, connect=15, sock_read=20)
API_RETRYABLE_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504})
API_MAX_ATTEMPTS = 3
LOG = logging.getLogger("pinky_signals_monitor")


def api_base() -> str:
    configured = os.environ.get("SIGNALS_API_BASE_URL", "https://signals.pinky.ng").strip()
    parsed = urlsplit(configured)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise RuntimeError("SIGNALS_API_BASE_URL must be an http(s) site origin.")
    if parsed.path not in {"", "/"} or parsed.query or parsed.fragment:
        LOG.warning("Ignoring path/query components in SIGNALS_API_BASE_URL; configure only the site origin.")
    return f"{parsed.scheme}://{parsed.netloc}"

app = modal.App(APP_NAME)
image = modal.Image.debian_slim(python_version="3.12").pip_install_from_requirements(
    str(Path(__file__).with_name("requirements.txt"))
)
secrets_ref = modal.Secret.from_name("pinky-signals-monitor")


class Api:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self.headers = {
            "X-Worker-Token": os.environ.get("WORKER_TOKEN", ""),
            "Accept": "application/json",
            "Cache-Control": "no-cache, no-store, max-age=0",
            "Pragma": "no-cache",
        }

    async def request(self, action: str, method: str = "GET", payload: dict | None = None, params: dict | None = None) -> dict:
        url = f"{api_base()}/index.php?api=1&action={action}"
        request_params = dict(params or {})
        # A unique query parameter and explicit no-cache headers keep shared hosting
        # caches from serving the app shell in place of API JSON.
        request_params["_pinky_cache_buster"] = str(time.time_ns())
        # The restart probe intentionally increments a counter on every call; do not
        # retry it here because Modal's retry is the behavior under test.
        max_attempts = 1 if action == "worker_restart_probe" else API_MAX_ATTEMPTS
        for attempt in range(1, max_attempts + 1):
            try:
                async with self.session.request(method, url, headers=self.headers, json=payload, params=request_params) as response:
                    status = response.status
                    content_type = response.headers.get("Content-Type", "unknown")
                    raw_body = await response.text()
                    try:
                        body = json.loads(raw_body) if raw_body.strip() else None
                    except json.JSONDecodeError:
                        body = None

                    retryable = (
                        status in API_RETRYABLE_STATUS
                        or status >= 500
                        or (200 <= status < 300 and not isinstance(body, dict))
                    )
                    if retryable and attempt < max_attempts:
                        LOG.warning(
                            "Transient Signals API response for %s (HTTP %s, attempt %s/%s, content-type=%s)",
                            action, status, attempt, max_attempts, content_type,
                        )
                        await asyncio.sleep(min(0.5 * (2 ** (attempt - 1)) + secrets.randbelow(500) / 1000, 4))
                        continue

                    if not isinstance(body, dict):
                        excerpt = " ".join(raw_body.split())[:160]
                        raise RuntimeError(
                            f"Signals API {action} returned a non-JSON response "
                            f"(HTTP {status}, content-type={content_type}, excerpt={excerpt!r})"
                        )
                    if status >= 400 or not body.get("ok"):
                        raise RuntimeError(
                            f"Signals API {action} returned HTTP {status}: {body.get('error', 'unknown error')}"
                        )
                    return body
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                if attempt < max_attempts:
                    LOG.warning(
                        "Transient Signals API transport failure for %s (attempt %s/%s, %s)",
                        action, attempt, max_attempts, type(exc).__name__,
                    )
                    await asyncio.sleep(min(0.5 * (2 ** (attempt - 1)) + secrets.randbelow(500) / 1000, 4))
                    continue
                raise RuntimeError(
                    f"Signals API {action} failed after {max_attempts} attempts ({type(exc).__name__})"
                ) from exc
        raise RuntimeError(f"Signals API {action} failed without a response")


def analyze(candles: list[dict[str, float]], price: float, strength: int, zone_multiplier: float) -> dict[str, Any]:
    """Summarize confirmed swing structure and ATR-sized approach zones."""
    bars = candles[-1000:]
    if len(bars) < max(2 * strength + 8, 20):
        return {"bias": "neutral", "reason": "Waiting for enough closed candles to confirm swing structure.", "major_high": None, "major_low": None, "upper_zone": None, "lower_zone": None, "atr": None, "near": None}

    closed = bars[:-1]  # exclude the still-forming candle from pivot confirmation
    highs: list[tuple[int, float]] = []
    lows: list[tuple[int, float]] = []
    for index in range(strength, len(closed) - strength):
        high = float(closed[index]["high"])
        low = float(closed[index]["low"])
        left = closed[index - strength:index]
        right = closed[index + 1:index + strength + 1]
        if all(high > float(bar["high"]) for bar in left + right):
            highs.append((index, high))
        if all(low < float(bar["low"]) for bar in left + right):
            lows.append((index, low))

    true_ranges: list[float] = []
    for index in range(max(1, len(closed) - 14), len(closed)):
        bar, previous = closed[index], closed[index - 1]
        true_ranges.append(max(
            float(bar["high"]) - float(bar["low"]),
            abs(float(bar["high"]) - float(previous["close"])),
            abs(float(bar["low"]) - float(previous["close"])),
        ))
    atr = sum(true_ranges) / len(true_ranges) if true_ranges else None
    major_high = highs[-1][1] if highs else None
    major_low = lows[-1][1] if lows else None

    bias, reason = "neutral", "Recent confirmed swings are mixed."
    if len(highs) >= 2 and len(lows) >= 2:
        high_up = highs[-1][1] > highs[-2][1]
        low_up = lows[-1][1] > lows[-2][1]
        high_down = highs[-1][1] < highs[-2][1]
        low_down = lows[-1][1] < lows[-2][1]
        if high_up and low_up:
            bias, reason = "buyer", "Confirmed swing highs and swing lows are rising."
        elif high_down and low_down:
            bias, reason = "seller", "Confirmed swing highs and swing lows are falling."

    upper_zone = lower_zone = None
    near = None
    if atr is not None and atr > 0:
        radius = atr * zone_multiplier
        if major_high is not None:
            upper_zone = major_high - radius
        if major_low is not None:
            lower_zone = major_low + radius
        candidates = []
        if major_high is not None and abs(price - major_high) <= radius:
            candidates.append((abs(price - major_high), "near_major_high", major_high, upper_zone))
        if major_low is not None and abs(price - major_low) <= radius:
            candidates.append((abs(price - major_low), "near_major_low", major_low, lower_zone))
        if candidates:
            _, near, _, _ = min(candidates)

    return {
        "bias": bias, "reason": reason, "major_high": major_high, "major_low": major_low,
        "upper_zone": upper_zone, "lower_zone": lower_zone, "atr": atr, "near": near,
    }


def mysql_datetime(epoch: int | float) -> str:
    return datetime.fromtimestamp(float(epoch), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def price_text(value: float | None) -> str:
    return "—" if value is None else f"{value:,.8f}".rstrip("0").rstrip(".")


async def request_active_symbols(ws: aiohttp.ClientWebSocketResponse) -> set[str]:
    req_id = secrets.randbelow(1_000_000_000) + 1
    await ws.send_json({"active_symbols": "brief", "req_id": req_id})
    while True:
        message = await ws.receive(timeout=30)
        if message.type != aiohttp.WSMsgType.TEXT:
            if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                raise RuntimeError("Deriv closed before its active-symbol catalogue arrived.")
            continue
        data = json.loads(message.data)
        if data.get("error") and data.get("req_id") in (None, req_id):
            raise RuntimeError(str(data["error"].get("message", "active_symbols failed")))
        if data.get("req_id") != req_id:
            continue
        items = data.get("active_symbols")
        if not isinstance(items, list):
            fields = ", ".join(sorted(str(key) for key in data))
            raise RuntimeError(f"Deriv active_symbols response had no symbol list (fields: {fields}).")
        symbols = {
            str(item.get("underlying_symbol") or item.get("symbol") or "")
            for item in items if isinstance(item, dict)
        }
        symbols.discard("")
        if not symbols:
            fields = ", ".join(sorted(str(key) for key in data))
            raise RuntimeError(f"Deriv active_symbols returned no usable symbols (fields: {fields}).")
        return symbols


async def active_symbols(session: aiohttp.ClientSession) -> set[str]:
    """Short-lived catalogue check used by the one-shot Deriv connectivity probe."""
    url = DERIV_PUBLIC_WS_URL
    async with session.ws_connect(url, heartbeat=25, receive_timeout=30) as ws:
        return await request_active_symbols(ws)


async def push_one(target: dict, payload: dict) -> None:
    private_key = os.environ.get("VAPID_PRIVATE_KEY", "")
    if not private_key:
        raise RuntimeError("VAPID_PRIVATE_KEY is not configured in Modal Secrets.")
    from pywebpush import webpush
    await asyncio.to_thread(
        webpush,
        subscription_info={
            "endpoint": target["endpoint"],
            "keys": {"p256dh": target["p256dh"], "auth": target["auth_key"]},
        },
        data=json.dumps(payload, separators=(",", ":")),
        vapid_private_key=private_key,
        vapid_claims={"sub": os.environ.get("VAPID_SUBJECT", "mailto:support@pinky.ng")},
        ttl=300,
        timeout=12,
    )


async def deliver_push(api: Api, signal_id: int, instrument_id: int, message: str, symbol: str) -> None:
    try:
        result = await api.request("worker_push_targets", params={"signal_id": signal_id, "instrument_id": instrument_id})
    except Exception:
        LOG.exception("Could not load push targets for signal %s", signal_id)
        return
    for target in result.get("targets", []):
        user_id = int(target["user_id"])
        try:
            await push_one(target, {"title": f"Pinky Signals · {symbol}", "body": message, "url": "/", "tag": f"signal-{signal_id}"})
            delivery_status, detail = "sent", "push_provider_accepted"
        except Exception as exc:
            delivery_status, detail = "failed", str(exc)[:450]
            LOG.warning("Push delivery failed for user %s: %s", user_id, exc)
            response = getattr(exc, "response", None)
            if getattr(response, "status_code", None) in (404, 410):
                try:
                    await api.request("worker_remove_subscription", "POST", {"endpoint": target["endpoint"]})
                except Exception:
                    LOG.exception("Could not remove an expired push subscription")
        try:
            await api.request("worker_delivery", "POST", {"signal_id": signal_id, "user_id": user_id, "status": delivery_status, "details": detail})
        except Exception:
            LOG.exception("Could not save push result for user %s", user_id)


async def send_test_push(session: aiohttp.ClientSession, user_id: int) -> dict:
    api = Api(session)
    targets = (await api.request("worker_test_targets", params={"user_id": user_id})).get("targets", [])
    sent, failed = 0, 0
    for target in targets:
        try:
            await push_one(target, {"title": "Pinky Signals test", "body": "Your phone notification setup is working.", "url": "/", "tag": f"pinky-test-{secrets.token_hex(4)}"})
            sent += 1
        except Exception as exc:
            failed += 1
            LOG.warning("Test push failed: %s", exc)
    return {"user_id": user_id, "subscriptions": len(targets), "sent": sent, "failed": failed}


async def probe_deriv(symbol: str, seconds: int = 12) -> dict:
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=45, connect=10)) as session:
        available = await active_symbols(session)
        if symbol not in available:
            return {"connected": True, "symbol_active": False, "symbol": symbol, "active_symbol_count": len(available)}
        url = DERIV_PUBLIC_WS_URL
        async with session.ws_connect(url, heartbeat=25, receive_timeout=20) as ws:
            candles = await fetch_candle_history(ws, symbol, 30, 60)
            await ws.send_json({"ticks": symbol, "subscribe": 1, "req_id": secrets.randbelow(1_000_000_000) + 1})
            ticks = []
            end_at = time.monotonic() + seconds
            while time.monotonic() < end_at:
                try:
                    message = await ws.receive(timeout=max(1, end_at - time.monotonic()))
                except asyncio.TimeoutError:
                    break
                if message.type != aiohttp.WSMsgType.TEXT:
                    if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        break
                    continue
                data = json.loads(message.data)
                if data.get("error"):
                    raise RuntimeError(str(data["error"].get("message", "Deriv tick probe failed")))
                tick = data.get("tick")
                if isinstance(tick, dict) and tick.get("quote") is not None:
                    ticks.append({"epoch": int(tick["epoch"]), "quote": float(tick["quote"])})
            return {
                "connected": True, "symbol_active": True, "symbol": symbol, "history_candles": len(candles),
                "live_tick_count": len(ticks), "first_tick": ticks[0] if ticks else None,
                "last_tick": ticks[-1] if ticks else None,
            }


async def fetch_candle_history(ws: aiohttp.ClientWebSocketResponse, symbol: str, count: int, timeframe: int) -> list[dict[str, float]]:
    req_id = secrets.randbelow(1_000_000_000) + 1
    await ws.send_json({
        "ticks_history": symbol, "count": min(1000, max(30, count)), "end": "latest",
        "style": "candles", "granularity": timeframe, "req_id": req_id,
    })
    while True:
        message = await ws.receive(timeout=30)
        if message.type != aiohttp.WSMsgType.TEXT:
            if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                raise RuntimeError("Deriv closed before candle history arrived.")
            continue
        response = json.loads(message.data)
        if response.get("error"):
            raise RuntimeError(str(response["error"].get("message", "ticks_history failed")))
        if response.get("req_id") != req_id:
            continue
        candles = response.get("candles") or response.get("history", {}).get("candles") or []
        return [{
            "epoch": int(item["epoch"]), "open": float(item["open"]), "high": float(item["high"]),
            "low": float(item["low"]), "close": float(item["close"]),
        } for item in candles]


async def load_candle_histories(
    ws: aiohttp.ClientWebSocketResponse,
    instruments: list[dict],
) -> tuple[dict[str, list[dict[str, float]]], dict[str, str]]:
    """Load candle history for many markets over the shared Deriv socket."""
    pending: dict[int, str] = {}
    histories: dict[str, list[dict[str, float]]] = {}
    errors: dict[str, str] = {}

    for instrument in instruments:
        symbol = str(instrument["symbol"])
        req_id = secrets.randbelow(1_000_000_000) + 1
        while req_id in pending:
            req_id = secrets.randbelow(1_000_000_000) + 1
        pending[req_id] = symbol
        await ws.send_json({
            "ticks_history": symbol,
            "count": min(1000, max(30, int(instrument.get("lookback_candles") or 120))),
            "end": "latest",
            "style": "candles",
            "granularity": int(instrument.get("timeframe_seconds") or 300),
            "req_id": req_id,
        })
        # Pace requests rather than sending a burst for every enabled market.
        await asyncio.sleep(0.12)

    deadline = time.monotonic() + 90
    while pending and time.monotonic() < deadline:
        try:
            message = await ws.receive(timeout=min(30, max(1, deadline - time.monotonic())))
        except asyncio.TimeoutError:
            break
        if message.type != aiohttp.WSMsgType.TEXT:
            if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                raise RuntimeError("Deriv closed before candle histories arrived.")
            continue
        response = json.loads(message.data)
        req_id = response.get("req_id")
        if req_id not in pending:
            continue
        symbol = pending.pop(req_id)
        if response.get("error"):
            errors[symbol] = str(response["error"].get("message", "ticks_history failed"))[:450]
            continue
        raw_candles = response.get("candles") or response.get("history", {}).get("candles") or []
        try:
            histories[symbol] = [{
                "epoch": int(item["epoch"]), "open": float(item["open"]), "high": float(item["high"]),
                "low": float(item["low"]), "close": float(item["close"]),
            } for item in raw_candles]
        except (KeyError, TypeError, ValueError) as exc:
            errors[symbol] = f"Invalid candle history returned by Deriv: {exc}"[:450]

    for req_id, symbol in pending.items():
        errors[symbol] = "Deriv did not return candle history within 90 seconds."
    return histories, errors


async def keep_deriv_alive(ws: aiohttp.ClientWebSocketResponse) -> None:
    """Send Deriv's application-level ping on the shared public socket."""
    while not ws.closed:
        await asyncio.sleep(30)
        await ws.send_json({"ping": 1, "req_id": secrets.randbelow(1_000_000_000) + 1})


async def market_stream(
    session: aiohttp.ClientSession,
    api: Api,
    instruments: list[dict],
    state_by_id: dict[int, dict],
) -> None:
    """Monitor every enabled market through one shared Deriv WebSocket."""
    ws_url = DERIV_PUBLIC_WS_URL
    backoff = 2
    while True:
        started = time.monotonic()
        for instrument in instruments:
            instrument_id = int(instrument["id"])
            state_by_id[instrument_id] = {
                "instrument_id": instrument_id, "symbol": str(instrument["symbol"]),
                "status": "starting", "bias": "neutral", "started_monotonic": started,
            }
        try:
            async with session.ws_connect(ws_url, heartbeat=25, receive_timeout=90, max_msg_size=2**20) as ws:
                available_symbols = await request_active_symbols(ws)
                candidates: list[dict] = []
                for instrument in instruments:
                    instrument_id = int(instrument["id"])
                    symbol = str(instrument["symbol"])
                    if symbol not in available_symbols:
                        state_by_id[instrument_id].update({
                            "status": "error", "last_error": "Symbol is not present in Deriv active_symbols.",
                        })
                    else:
                        candidates.append(instrument)
                histories, history_errors = await load_candle_histories(ws, candidates)
                active: dict[str, dict] = {}
                runtime: dict[str, dict[str, Any]] = {}
                for instrument in candidates:
                    instrument_id = int(instrument["id"])
                    symbol = str(instrument["symbol"])
                    candles = histories.get(symbol, [])
                    if symbol in history_errors or len(candles) < 20:
                        reason = history_errors.get(symbol) or f"Deriv returned only {len(candles)} candles; at least 20 are required."
                        state_by_id[instrument_id].update({"status": "error", "last_error": reason[:490]})
                        continue
                    active[symbol] = instrument
                    runtime[symbol] = {"candles": candles, "last_bias": None, "latched_zone": None}

                if not active:
                    raise RuntimeError("No enabled instruments returned enough Deriv candle history.")

                await ws.send_json({
                    "ticks": list(active.keys()), "subscribe": 1,
                    "req_id": secrets.randbelow(1_000_000_000) + 1,
                })
                LOG.info("Subscribed to live ticks for %d of %d enabled instruments", len(active), len(candidates))
                backoff = 2
                signal_tasks: set[asyncio.Task] = set()

                def log_signal_failure(finished: asyncio.Task) -> None:
                    if not finished.cancelled() and finished.exception():
                        error = finished.exception()
                        LOG.error("Signal delivery task failed: %s", error, exc_info=(type(error), error, error.__traceback__))

                def queue_signal(instrument: dict, candle_epoch: int, signal_type: str, bias: str, price: float, level: float | None, message_text: str) -> None:
                    task = asyncio.create_task(emit_signal(api, instrument, candle_epoch, signal_type, bias, price, level, message_text))
                    signal_tasks.add(task)
                    task.add_done_callback(signal_tasks.discard)
                    task.add_done_callback(log_signal_failure)

                first_tick_symbols: set[str] = set()
                keepalive_task = asyncio.create_task(keep_deriv_alive(ws), name="deriv-app-ping")
                try:
                    while True:
                        message = await ws.receive()
                        if message.type != aiohttp.WSMsgType.TEXT:
                            if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                raise RuntimeError("Deriv shared tick stream disconnected.")
                            continue
                        response = json.loads(message.data)
                        if response.get("error"):
                            raise RuntimeError(str(response["error"].get("message", "Deriv shared tick stream error")))
                        tick = response.get("tick")
                        if not isinstance(tick, dict) or tick.get("quote") is None or tick.get("epoch") is None:
                            continue
                        symbol = str(tick.get("symbol") or "")
                        instrument = active.get(symbol)
                        if instrument is None:
                            continue
                        if symbol not in first_tick_symbols:
                            first_tick_symbols.add(symbol)
                            LOG.info("Received first live Deriv tick for %s", symbol)
                        instrument_id = int(instrument["id"])
                        timeframe = int(instrument.get("timeframe_seconds") or 300)
                        count = int(instrument.get("lookback_candles") or 120)
                        strength = int(instrument.get("swing_strength") or 3)
                        zone_multiplier = float(instrument.get("zone_atr_multiplier") or 0.25)
                        track = runtime[symbol]
                        candles = track["candles"]
                        price, epoch = float(tick["quote"]), int(tick["epoch"])
                        candle_epoch = epoch - (epoch % timeframe)
                        if candles and int(candles[-1]["epoch"]) == candle_epoch:
                            current = candles[-1]
                            current["high"] = max(float(current["high"]), price)
                            current["low"] = min(float(current["low"]), price)
                            current["close"] = price
                        else:
                            candles.append({"epoch": candle_epoch, "open": price, "high": price, "low": price, "close": price})
                            track["candles"] = candles[-max(count, 40):]
                            candles = track["candles"]

                        summary = analyze(candles, price, strength, zone_multiplier)
                        state_by_id[instrument_id].update({
                            "instrument_id": instrument_id, "symbol": symbol, "status": "connected", "price": price,
                            "price_time": mysql_datetime(epoch), "bias": summary["bias"], "bias_reason": summary["reason"],
                            "major_high": summary["major_high"], "major_low": summary["major_low"],
                            "upper_zone": summary["upper_zone"], "lower_zone": summary["lower_zone"],
                            "atr": summary["atr"], "last_error": None,
                        })
                        if track["last_bias"] is not None and summary["bias"] != track["last_bias"]:
                            queue_signal(instrument, candle_epoch, "bias_change", summary["bias"], price, None,
                                f"Confirmed market structure changed to {summary['bias']} favored. {summary['reason']}")
                        track["last_bias"] = summary["bias"]
                        near = summary["near"]
                        if near:
                            level = summary["major_high"] if near == "near_major_high" else summary["major_low"]
                            zone_key = (near, level)
                            if zone_key != track["latched_zone"]:
                                direction = "major high" if near == "near_major_high" else "major low"
                                message_text = (
                                    f"{instrument['display_name']} price is approaching its confirmed {direction} zone. "
                                    f"Bias: {summary['bias']} favored. Current price {price_text(price)}; "
                                    f"major high {price_text(summary['major_high'])}; major low {price_text(summary['major_low'])}. "
                                    "This is a market-structure alert, not a trade instruction."
                                )
                                queue_signal(instrument, candle_epoch, near, summary["bias"], price, level, message_text)
                                track["latched_zone"] = zone_key
                        else:
                            track["latched_zone"] = None
                finally:
                    keepalive_task.cancel()
                    await asyncio.gather(keepalive_task, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("Shared Deriv monitor reconnecting after error: %s", exc)
            for instrument in instruments:
                instrument_id = int(instrument["id"])
                state_by_id[instrument_id].update({"status": "error", "last_error": str(exc)[:490]})
            await asyncio.sleep(backoff + secrets.randbelow(1000) / 1000)
            backoff = min(backoff * 2, 60)

async def emit_signal(api: Api, instrument: dict, candle_epoch: int, signal_type: str, bias: str, price: float, level: float | None, message: str) -> None:
    symbol = str(instrument["symbol"])
    dedupe = f"{symbol}:{signal_type}:{candle_epoch}:{bias if signal_type == 'bias_change' else 'zone'}"
    result = await api.request("worker_signal", "POST", {
        "symbol": symbol, "signal_type": signal_type, "bias": bias, "dedupe_key": dedupe,
        "price": f"{price:.10f}", "zone_price": None if level is None else f"{level:.10f}", "message": message,
    })
    if result.get("signal_id"):
        await deliver_push(api, int(result["signal_id"]), int(instrument["id"]), message, str(instrument["display_name"]))


async def monitor_loop(run_seconds: int = 85800) -> None:
    if not os.environ.get("WORKER_TOKEN"):
        raise RuntimeError("Set WORKER_TOKEN in the Modal Secret before deploying the monitor.")
    session = aiohttp.ClientSession(timeout=API_TIMEOUT)
    api = Api(session)
    stream_task: asyncio.Task | None = None
    states: dict[int, dict] = {}
    configured: dict[int, dict] = {}
    stream_signature = ""
    started_at = time.monotonic()
    last_manifest = 0.0
    last_heartbeat = 0.0
    try:
        while time.monotonic() - started_at < run_seconds:
            now = time.monotonic()
            if now - last_manifest > 30:
                last_manifest = now
                try:
                    manifest = await api.request("worker_manifest")
                    configured = {int(item["id"]): item for item in manifest.get("instruments", [])}
                    stream_items = list(configured.values())
                    new_signature = json.dumps(stream_items, sort_keys=True, separators=(",", ":"))
                    if new_signature != stream_signature:
                        if stream_task:
                            stream_task.cancel()
                            await asyncio.gather(stream_task, return_exceptions=True)
                            stream_task = None
                        stream_signature = new_signature
                        if stream_items:
                            stream_task = asyncio.create_task(
                                market_stream(session, api, stream_items, states),
                                name="deriv-shared-markets",
                            )
                            LOG.info("Shared Deriv stream configured for %d enabled instruments", len(stream_items))
                except Exception:
                    LOG.exception("Could not read the active instrument manifest")

            if now - last_heartbeat > 15:
                payload = []
                for instrument_id, item in configured.items():
                    state = states.get(instrument_id, {
                        "instrument_id": instrument_id, "symbol": item["symbol"], "status": "starting",
                        "bias": "neutral", "started_monotonic": now,
                    })
                    if state.get("status") == "starting" and now - float(state.get("started_monotonic", now)) > 60:
                        state.update({"status": "error", "last_error": "No live tick was received from Deriv within 60 seconds."})
                        states[instrument_id] = state
                    payload.append({key: state.get(key) for key in (
                        "instrument_id", "symbol", "status", "price", "price_time", "bias", "bias_reason",
                        "major_high", "major_low", "upper_zone", "lower_zone", "atr", "last_error",
                    )})
                if payload:
                    try:
                        saved = await api.request("worker_heartbeat", "POST", {"items": payload})
                        LOG.info("Heartbeat saved for %s/%s enabled instruments", saved.get("saved", 0), len(payload))
                    except Exception:
                        LOG.exception("Heartbeat could not be saved")
                last_heartbeat = now
            await asyncio.sleep(2)
    finally:
        if stream_task:
            stream_task.cancel()
            await asyncio.gather(stream_task, return_exceptions=True)
        await session.close()

@app.function(
    image=image,
    secrets=[secrets_ref],
    schedule=modal.Period(seconds=86100),
    timeout=86400,
    retries=modal.Retries(max_retries=5, initial_delay=5, backoff_coefficient=2, max_delay=60),
    max_containers=1,
)
def monitor() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(monitor_loop())


@app.function(image=image, secrets=[secrets_ref], timeout=120, retries=modal.Retries(max_retries=3))
def test_phone_notification(user_id: int) -> dict:
    if not os.environ.get("WORKER_TOKEN"):
        raise RuntimeError("Set WORKER_TOKEN in the Modal Secret before testing notifications.")
    async def run() -> dict:
        async with aiohttp.ClientSession(timeout=API_TIMEOUT) as session:
            return await send_test_push(session, user_id)
    return asyncio.run(run())


@app.function(image=image, secrets=[secrets_ref], timeout=60, retries=modal.Retries(max_retries=1))
def test_deriv_connection(symbol: str) -> dict:
    try:
        return asyncio.run(probe_deriv(symbol))
    except aiohttp.WSServerHandshakeError as exc:
        raise RuntimeError(f"Deriv public WebSocket handshake failed (HTTP {exc.status}).") from None


@app.function(image=image, secrets=[secrets_ref], timeout=120, retries=modal.Retries(max_retries=3))
def forced_restart_recovery_probe(probe_id: str) -> dict:
    """Deliberately terminates the first attempt; Modal retries this one-shot diagnostic."""
    if not os.environ.get("WORKER_TOKEN"):
        raise RuntimeError("Set WORKER_TOKEN in the Modal Secret before running the recovery probe.")
    async def run() -> int:
        async with aiohttp.ClientSession(timeout=API_TIMEOUT) as session:
            result = await Api(session).request("worker_restart_probe", "POST", {"probe_id": probe_id})
            return int(result["attempts"])
    attempts = asyncio.run(run())
    LOG.warning("Forced-restart recovery diagnostic attempt %d for %s", attempts, probe_id)
    if attempts == 1:
        os._exit(71)
    return {"probe_id": probe_id, "attempts": attempts, "recovered": attempts >= 2}


@app.function(image=image, secrets=[secrets_ref], timeout=60, retries=modal.Retries(max_retries=1))
def set_vapid_public_key(public_key: str) -> dict:
    async def run() -> dict:
        async with aiohttp.ClientSession(timeout=API_TIMEOUT) as session:
            return await Api(session).request("worker_vapid_public", "POST", {"public_key": public_key})
    return asyncio.run(run())


@app.local_entrypoint()
def main(test_user_id: int = 0, probe_restart: bool = False, test_deriv_symbol: str = "", vapid_public_key_value: str = "") -> None:
    if vapid_public_key_value:
        print(json.dumps(set_vapid_public_key.remote(vapid_public_key_value), indent=2))
    elif test_user_id > 0:
        print(json.dumps(test_phone_notification.remote(test_user_id), indent=2))
    elif probe_restart:
        probe_id = "restart-" + secrets.token_hex(12)
        print(json.dumps(forced_restart_recovery_probe.remote(probe_id), indent=2))
    elif test_deriv_symbol:
        print(json.dumps(test_deriv_connection.remote(test_deriv_symbol), indent=2))
    else:
        call = monitor.spawn()
        print(json.dumps({"monitor_started": True, "call_id": call.object_id}, indent=2))
