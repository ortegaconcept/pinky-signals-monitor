"""Print the currently active Deriv symbol catalogue for a one-shot audit."""
import asyncio
import json
import secrets

import aiohttp

DERIV_PUBLIC_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"


async def fetch_symbols() -> list[dict]:
    timeout = aiohttp.ClientTimeout(total=45, connect=10, sock_read=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.ws_connect(DERIV_PUBLIC_WS_URL, heartbeat=25, receive_timeout=30) as ws:
            req_id = secrets.randbelow(1_000_000_000) + 1
            await ws.send_json({"active_symbols": "brief", "req_id": req_id})
            while True:
                message = await ws.receive(timeout=30)
                if message.type != aiohttp.WSMsgType.TEXT:
                    if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        raise RuntimeError("Deriv closed before returning the active-symbol catalogue.")
                    continue
                data = json.loads(message.data)
                if data.get("error") and data.get("req_id") in (None, req_id):
                    raise RuntimeError(str(data["error"].get("message", "active_symbols failed")))
                if data.get("req_id") != req_id:
                    continue
                items = data.get("active_symbols")
                if not isinstance(items, list):
                    raise RuntimeError("Deriv active_symbols response did not include a symbol list.")
                symbols = []
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    code = str(item.get("underlying_symbol") or item.get("symbol") or "")
                    if not code:
                        continue
                    symbols.append({
                        "symbol": code,
                        "display_name": item.get("display_name"),
                        "market": item.get("market"),
                        "submarket": item.get("submarket"),
                    })
                if not symbols:
                    raise RuntimeError("Deriv active_symbols returned no usable symbols.")
                return sorted(symbols, key=lambda item: item["symbol"])


if __name__ == "__main__":
    result = asyncio.run(fetch_symbols())
    print(json.dumps({"active_symbol_count": len(result), "symbols": result}, indent=2))
