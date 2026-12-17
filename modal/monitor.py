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
        # Call the PHP API controller directly. The shared host can serve the
        # front controller for GETs but return an nginx 405 for some POSTs.
        url = f"{api_base()}/api.php?action={action}"
        request_params = dict(params or {}) if method.upper() == "GET" else {}
        # Shared hosts and edge caches must never reuse API output, especially manifests.
        # POST requests carry their fields in JSON; keeping the query string action-only
        # also avoids shared-host security rules that reject signal/user IDs in a URL.
        if method.upper() == "GET":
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


def mysql_datetime(epoch: int | float) -> str:
    return datetime.fromtimestamp(float(epoch), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def price_text(value: float | None) -> str:
    return "—" if value is None else f"{value:,.2f}"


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
        result = await api.request("worker_push_targets", "POST", {"signal_id": signal_id, "instrument_id": instrument_id})
    except Exception:
        LOG.exception("Could not load push targets for signal %s", signal_id)
        return
    for target in result.get("targets", []):
        user_id = int(target["user_id"])
        try:
            await push_one(target, {"title": f"Pinky Signals · {symbol} · Confirmed setup", "body": message, "url": "/", "tag": f"signal-{signal_id}"})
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


LIFECYCLE_EVENT_TITLES = {
    "trade_executed": "Trade marked executed",
    "target_1_hit": "Target 1 hit",
    "target_2_hit": "Target 2 hit",
    "target_3_hit": "Target 3 hit",
    "stop_hit": "Stop hit",
}


async def deliver_lifecycle_event(api: Api, event: dict) -> None:
    event_id = int(event["event_id"])
    user_id = int(event["user_id"])
    signal_id = int(event["signal_id"])
    event_type = str(event.get("event_type") or "")
    title = LIFECYCLE_EVENT_TITLES.get(event_type, "Signal update")
    symbol = str(event.get("display_name") or event.get("symbol") or "Signal")
    price = float(event.get("price") or 0)
    price_text = f"{price:.10g}"
    bias = str(event.get("bias") or "").capitalize()
    if event_type == "trade_executed":
        body = f"{symbol} · {bias} trade marked executed at {price_text}."
    else:
        body = f"{symbol} · {bias} · {title.lower()} at {price_text}."
    try:
        result = await api.request("worker_event_targets", "POST", {"user_id": user_id})
        targets = result.get("targets", [])
    except Exception:
        LOG.exception("Could not load lifecycle push targets for event %s", event_id)
        return

    if not targets:
        await api.request("worker_event_delivery", "POST", {
            "event_id": event_id, "user_id": user_id, "status": "skipped",
            "details": "no_active_push_subscriptions",
        })
        return

    sent, failed = 0, 0
    for target in targets:
        try:
            await push_one(target, {
                "title": f"Pinky Signals · {title}",
                "body": body,
                "url": "/",
                "tag": f"signal-event-{event_id}",
            })
            sent += 1
        except Exception as exc:
            failed += 1
            LOG.warning("Lifecycle push failed for event %s user %s: %s", event_id, user_id, exc)
            response = getattr(exc, "response", None)
            if getattr(response, "status_code", None) in (404, 410):
                try:
                    await api.request("worker_remove_subscription", "POST", {"endpoint": target["endpoint"]})
                except Exception:
                    LOG.exception("Could not remove an expired lifecycle push subscription")

    status = "sent" if sent else "failed"
    details = f"sent={sent}; failed={failed}"
    await api.request("worker_event_delivery", "POST", {
        "event_id": event_id, "user_id": user_id, "status": status, "details": details,
    })


async def flush_lifecycle_push_events(api: Api) -> None:
    result = await api.request("worker_pending_events")
    events = result.get("events", [])
    for event in events:
        try:
            await deliver_lifecycle_event(api, event)
        except Exception:
            LOG.exception("Could not complete lifecycle push event %s", event.get("event_id"))


async def record_trade_outcome(api: Api, trade: dict, event_type: str, price: float) -> tuple[bool, dict]:
    result = await api.request("worker_record_outcome", "POST", {
        "signal_id": int(trade["signal_id"]),
        "event_type": event_type,
        "price": price,
    })
    completed = bool(result.get("event_id") or result.get("duplicate") or result.get("closed"))
    return completed, result


async def send_test_push(session: aiohttp.ClientSession, user_id: int) -> dict:
    api = Api(session)
    targets = (await api.request("worker_test_targets", "POST", {"user_id": user_id})).get("targets", [])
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
    open_trades_by_symbol: dict[str, list[dict]],
) -> None:
    """Refresh live prices and track outcomes for existing trades."""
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
            async with session.ws_connect(
                DERIV_PUBLIC_WS_URL, heartbeat=25, receive_timeout=90, max_msg_size=2**20
            ) as ws:
                available_symbols = await request_active_symbols(ws)
                candidates = []
                for instrument in instruments:
                    instrument_id, symbol = int(instrument["id"]), str(instrument["symbol"])
                    if symbol not in available_symbols:
                        state_by_id[instrument_id].update({
                            "status": "error", "last_error": "Symbol is not present in Deriv active_symbols.",
                        })
                    else:
                        candidates.append(instrument)
                active = {str(instrument["symbol"]): instrument for instrument in candidates}
                if not active:
                    raise RuntimeError("No enabled instruments are available on Deriv.")

                await ws.send_json({
                    "ticks": list(active.keys()), "subscribe": 1,
                    "req_id": secrets.randbelow(1_000_000_000) + 1,
                })
                LOG.info("Deriv price and lifecycle tracking active for %d instruments", len(active))
                backoff = 2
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
                        price, epoch = float(tick["quote"]), int(tick["epoch"])
                        if not (int(time.time()) - 90 <= epoch <= int(time.time()) + 10):
                            state_by_id[instrument_id].update({
                                "instrument_id": instrument_id, "symbol": symbol, "status": "stale",
                                "price_time": mysql_datetime(epoch),
                                "last_error": "Deriv tick timestamp is outside the live freshness window.",
                            })
                            continue

                        # Track every generated signal from its alert price, independently of user execution.
                        for trade in list(open_trades_by_symbol.get(symbol, [])):
                            bias = str(trade.get("bias") or "").lower()
                            if bias not in ("buyer", "seller"):
                                continue
                            stop_loss = float(trade.get("stop_loss") or 0)
                            stop_reached = price <= stop_loss if bias == "buyer" else price >= stop_loss
                            if stop_reached:
                                try:
                                    completed, _ = await record_trade_outcome(api, trade, "stop_hit", stop_loss)
                                    if completed and trade in open_trades_by_symbol.get(symbol, []):
                                        open_trades_by_symbol[symbol].remove(trade)
                                except Exception:
                                    LOG.exception("Could not record stop outcome for signal %s", trade.get("signal_id"))
                                continue
                            for target_number in (1, 2, 3):
                                if bool(trade.get(f"target_{target_number}_hit")):
                                    continue
                                target = float(trade.get(f"target_{target_number}") or 0)
                                reached = price >= target if bias == "buyer" else price <= target
                                if not reached:
                                    break
                                try:
                                    completed, _ = await record_trade_outcome(
                                        api, trade, f"target_{target_number}_hit", target,
                                    )
                                    if completed:
                                        trade[f"target_{target_number}_hit"] = True
                                    else:
                                        break
                                    if target_number == 3 and trade in open_trades_by_symbol.get(symbol, []):
                                        open_trades_by_symbol[symbol].remove(trade)
                                except Exception:
                                    LOG.exception("Could not record target %d outcome for signal %s", target_number, trade.get("signal_id"))
                                    break

                        state_by_id[instrument_id].update({
                            "instrument_id": instrument_id, "symbol": symbol, "status": "connected",
                            "price": price, "price_time": mysql_datetime(epoch), "last_tick_epoch": epoch,
                            "bias": "neutral", "bias_reason": "The entry strategy is under validation.",
                            "last_error": None,
                        })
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

async def emit_signal(
    api: Api, instrument: dict, key: str, setup: dict[str, Any],
    open_trades_by_symbol: dict[str, list[dict]] | None = None,
) -> None:
    symbol = str(instrument["symbol"])
    dedupe = f"{symbol}:setup_confirmed:{key}"[:190]
    LOG.info("Submitting confirmed setup to Signals API: symbol=%s bias=%s", symbol, setup["bias"])
    result = await api.request("worker_signal", "POST", {
        "symbol": symbol, "signal_type": "setup_confirmed", "bias": setup["bias"], "dedupe_key": dedupe,
        "price": f"{setup['price']:.10f}", "zone_price": f"{setup['zone_price']:.10f}",
        "entry_low": f"{setup['entry_low']:.10f}", "entry_high": f"{setup['entry_high']:.10f}",
        "stop_loss": f"{setup['stop_loss']:.10f}", "target_1": f"{setup['target_1']:.10f}",
        "target_2": f"{setup['target_2']:.10f}", "target_3": f"{setup['target_3']:.10f}",
        "risk_reward": f"{setup['risk_reward']:.4f}",
        "confluence_score": setup["confluence_score"], "evidence_groups": setup["evidence_groups"],
        "timeframe_seconds": setup["timeframe_seconds"],
        "entry_tolerance": f"{setup['entry_tolerance']:.10f}",
        "setup_context": setup["setup_context"], "message": setup["message"],
    })
    if result.get("skipped"):
        LOG.info("Confirmed setup skipped by Signals API: symbol=%s reason=%s", symbol, result["skipped"])
        return
    if result.get("signal_id"):
        signal_id = int(result["signal_id"])
        LOG.info("Confirmed setup saved: signal_id=%s symbol=%s", signal_id, symbol)
        if open_trades_by_symbol is not None:
            tracked = {
                "signal_id": signal_id, "symbol": symbol, "bias": setup["bias"],
                "stop_loss": setup["stop_loss"], "target_1": setup["target_1"],
                "target_2": setup["target_2"], "target_3": setup["target_3"],
                "target_1_hit": False, "target_2_hit": False, "target_3_hit": False,
            }
            trades = open_trades_by_symbol.setdefault(symbol, [])
            if not any(int(item.get("signal_id") or 0) == signal_id for item in trades):
                trades.append(tracked)
        await deliver_push(api, signal_id, int(instrument["id"]), setup["message"], str(instrument["display_name"]))
    else:
        LOG.warning("Signals API did not return a signal ID for confirmed setup: symbol=%s", symbol)


async def monitor_loop(run_seconds: int = 85800) -> None:
    if not os.environ.get("WORKER_TOKEN"):
        raise RuntimeError("Set WORKER_TOKEN in the Modal Secret before deploying the monitor.")
    session = aiohttp.ClientSession(timeout=API_TIMEOUT)
    api = Api(session)
    stream_task: asyncio.Task | None = None
    states: dict[int, dict] = {}
    configured: dict[int, dict] = {}
    open_trades_by_symbol: dict[str, list[dict]] = {}
    stream_signature = ""
    started_at = time.monotonic()
    last_manifest = 0.0
    last_heartbeat = 0.0
    last_trade_refresh = 0.0
    last_event_flush = 0.0
    lifecycle_flush_task: asyncio.Task | None = None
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
                        LOG.info("Starting Deriv price and lifecycle tracking for %d markets", len(stream_items))
                        LOG.info("Setups: lower-half buyer reactions, upper-half seller reactions, failed breaks, and confirmed M5 breakout retests")
                        if stream_items:
                            stream_task = asyncio.create_task(
                                market_stream(session, api, stream_items, states, open_trades_by_symbol),
                                name="deriv-shared-markets",
                            )
                            LOG.info("Shared Deriv stream configured for %d enabled instruments", len(stream_items))
                except Exception:
                    LOG.exception("Could not read the active instrument manifest")

            if now - last_trade_refresh > 12:
                last_trade_refresh = now
                try:
                    trade_result = await api.request("worker_open_trades")
                    refreshed: dict[str, list[dict]] = {}
                    for trade in trade_result.get("trades", []):
                        symbol = str(trade.get("symbol") or "")
                        if symbol:
                            for target_number in (1, 2, 3):
                                trade[f"target_{target_number}_hit"] = bool(int(trade.get(f"target_{target_number}_hit") or 0))
                            refreshed.setdefault(symbol, []).append(trade)
                    open_trades_by_symbol.clear()
                    open_trades_by_symbol.update(refreshed)
                except Exception:
                    LOG.exception("Could not refresh automatically tracked signal outcomes")

            if now - last_event_flush > 10 and (lifecycle_flush_task is None or lifecycle_flush_task.done()):
                last_event_flush = now
                lifecycle_flush_task = asyncio.create_task(
                    flush_lifecycle_push_events(api), name="signal-lifecycle-push-events"
                )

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
                    last_tick_epoch = int(state.get("last_tick_epoch") or 0)
                    if state.get("status") == "connected" and last_tick_epoch and time.time() - last_tick_epoch > 90:
                        state.update({"status": "stale", "last_error": "No current Deriv tick has arrived within 90 seconds."})
                        states[instrument_id] = state
                    payload.append({key: state.get(key) for key in (
                        "instrument_id", "symbol", "status", "price", "price_time", "bias", "bias_reason",
                        "major_high", "major_low", "upper_zone", "lower_zone", "previous_day_open",
                        "previous_day_close", "reference_day", "atr", "last_error",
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
        if lifecycle_flush_task:
            lifecycle_flush_task.cancel()
            await asyncio.gather(lifecycle_flush_task, return_exceptions=True)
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
def main(test_user_id: int = 0, probe_restart: bool = False, test_deriv_symbol: str = "", set_vapid_public_key: str = "") -> None:
    if set_vapid_public_key:
        print(json.dumps(set_vapid_public_key.remote(set_vapid_public_key), indent=2))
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

