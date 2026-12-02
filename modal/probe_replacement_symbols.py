"""Validate candidate replacement Deriv symbols with live candles and ticks."""
from __future__ import annotations

import asyncio
import json
import secrets
import time

import aiohttp

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
CANDIDATES = ("BOOM500", "CRASH500", "BOOM1000", "CRASH1000", "JD10", "JD50", "JD100")


def req_id() -> int:
    return secrets.randbelow(900_000_000) + 100_000_000


async def main() -> None:
    timeout = aiohttp.ClientTimeout(total=60, connect=15, sock_read=30)
    results = {symbol: {"symbol": symbol, "active": False, "history_candles": 0, "live_ticks": 0, "error": None} for symbol in CANDIDATES}
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.ws_connect(WS_URL, heartbeat=25, receive_timeout=30) as ws:
            active_req = req_id()
            await ws.send_json({"active_symbols": "brief", "req_id": active_req})
            active = set()
            while True:
                msg = await ws.receive(timeout=30)
                if msg.type != aiohttp.WSMsgType.TEXT:
                    raise RuntimeError("Deriv closed before active-symbol response.")
                data = json.loads(msg.data)
                if data.get("req_id") != active_req:
                    continue
                if data.get("error"):
                    raise RuntimeError(data["error"].get("message", "active_symbols failed"))
                active = {str(item.get("underlying_symbol") or item.get("symbol") or "") for item in data.get("active_symbols", []) if isinstance(item, dict)}
                break

            available = [symbol for symbol in CANDIDATES if symbol in active]
            for symbol in CANDIDATES:
                results[symbol]["active"] = symbol in active
                if symbol not in active:
                    results[symbol]["error"] = "Not in Deriv active_symbols."

            pending: dict[int, str] = {}
            for symbol in available:
                rid = req_id()
                pending[rid] = symbol
                await ws.send_json({
                    "ticks_history": symbol, "count": 120, "end": "latest",
                    "style": "candles", "granularity": 300, "req_id": rid,
                })
                await asyncio.sleep(0.12)

            deadline = time.monotonic() + 45
            while pending and time.monotonic() < deadline:
                msg = await ws.receive(timeout=min(30, max(1, deadline - time.monotonic())))
                if msg.type != aiohttp.WSMsgType.TEXT:
                    continue
                data = json.loads(msg.data)
                rid = data.get("req_id")
                if rid not in pending:
                    continue
                symbol = pending.pop(rid)
                if data.get("error"):
                    results[symbol]["error"] = data["error"].get("message", "ticks_history failed")
                    continue
                candles = data.get("candles") or data.get("history", {}).get("candles") or []
                results[symbol]["history_candles"] = len(candles)

            tick_ids: dict[int, str] = {}
            for symbol in available:
                rid = req_id()
                tick_ids[rid] = symbol
                await ws.send_json({"ticks": symbol, "subscribe": 1, "req_id": rid})
                await asyncio.sleep(0.12)

            end = time.monotonic() + 10
            while time.monotonic() < end:
                try:
                    msg = await ws.receive(timeout=max(1, end - time.monotonic()))
                except asyncio.TimeoutError:
                    break
                if msg.type != aiohttp.WSMsgType.TEXT:
                    continue
                data = json.loads(msg.data)
                if data.get("error"):
                    symbol = tick_ids.get(data.get("req_id"))
                    if symbol:
                        results[symbol]["error"] = data["error"].get("message", "tick subscription failed")
                    continue
                tick = data.get("tick")
                if isinstance(tick, dict):
                    symbol = tick.get("symbol") or tick_ids.get(data.get("req_id"))
                    if symbol in results and tick.get("quote") is not None:
                        results[symbol]["live_ticks"] += 1

    print(json.dumps({"active_symbol_count": len(active), "probed": len(CANDIDATES), "results": list(results.values())}, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
