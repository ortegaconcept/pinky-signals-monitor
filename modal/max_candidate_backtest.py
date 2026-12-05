"""Run isolated MAX-inspired candidate research against Pinky's configured symbols.

Run from GitHub Actions/Modal with `modal run modal/max_candidate_backtest.py`.
This only reads the worker manifest and public Deriv history. It never calls a
signal, notification, or live monitor write endpoint.
"""
from __future__ import annotations

import asyncio
import csv
import json
import math
import os
import re
import time
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse
from zoneinfo import ZoneInfo

import aiohttp
import modal

from max_candidate_strategy import (
    DEFAULT_CONFIG,
    M5_SECONDS,
    entry_and_outcome,
    make_alert_payload,
    scan_setups,
)

APP_NAME = "pinky-max-script-validation"
DERIV_PUBLIC_WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
SIGNALS_API_BASE_URL = os.environ.get("SIGNALS_API_BASE_URL", "https://signals.pinky.ng").rstrip("/")
SPREAD_TABLE_URL = "https://deriv.com/trading-specifications"
LAGOS_TZ = ZoneInfo("Africa/Lagos")
BAR_SECONDS = M5_SECONDS
DATA_DAYS = 59  # stay inside Deriv's 60-day normal-history window
WARMUP_DAYS = 2
DEVELOPMENT_DAYS = 42
PAGE_BARS = 1000
HISTORY_REQUEST_PACE_SECONDS = 0.29
MAX_SETUP_LIFETIME_BARS = DEFAULT_CONFIG.midpoint_retest_bars + DEFAULT_CONFIG.trade_expiry_bars

# The 2 Dec project handover documents this complete 25-symbol catalogue.
# It is a fallback research universe only: a current worker_manifest remains
# authoritative whenever the production API is reachable.
HANDOVER_CATALOGUE = [
    {"symbol": symbol, "category": "step"}
    for symbol in ("stpRNG", "stpRNG2", "stpRNG3", "stpRNG4", "stpRNG5")
] + [
    {"symbol": symbol, "category": "volatility"}
    for symbol in (
        "R_5", "1HZ5V", "R_10", "1HZ10V", "R_15", "1HZ15V",
        "R_25", "1HZ25V", "R_30", "1HZ30V", "R_50", "1HZ50V",
        "R_75", "1HZ75V", "R_90", "1HZ90V", "R_100", "1HZ100V",
        "1HZ150V", "1HZ250V",
    )
]

app = modal.App(APP_NAME)
image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install("aiohttp>=3.10,<4")
    .add_local_python_source("max_candidate_strategy")
)
monitor_secret = modal.Secret.from_name("pinky-signals-monitor")


class _TableParser(HTMLParser):
    """Capture table rows and links from Deriv's public specifications page."""

    def __init__(self) -> None:
        super().__init__()
        self.rows: list[list[str]] = []
        self.links: list[str] = []
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attrs_map = dict(attrs)
        if tag == "a" and attrs_map.get("href"):
            self.links.append(str(attrs_map["href"]))
        if tag == "tr":
            self._row = []
        elif tag in {"th", "td"} and self._row is not None:
            self._cell = []

    def handle_data(self, data: str) -> None:
        text = " ".join(data.split())
        if text and self._cell is not None:
            self._cell.append(text)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"th", "td"} and self._row is not None and self._cell is not None:
            self._row.append(" ".join(self._cell).strip())
            self._cell = None
        elif tag == "tr" and self._row is not None:
            if self._row:
                self.rows.append(self._row)
            self._row = None


def _normal_name(value: str) -> str:
    return " ".join(re.sub(r"[^a-z0-9]+", " ", value.lower()).split())


async def fetch_spread_table(session: aiohttp.ClientSession) -> tuple[dict[str, dict[str, float]], dict[str, Any]]:
    """Read current Deriv CFD target/min spread rows; no historical spread series exists here."""
    pages: list[tuple[str, _TableParser]] = []
    errors: list[str] = []
    visited: set[str] = set()
    url = SPREAD_TABLE_URL
    for _ in range(12):
        if url in visited:
            break
        visited.add(url)
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as response:
                html = await response.text()
                if response.status >= 400:
                    errors.append(f"HTTP {response.status} at {urlparse(url).path}")
                    break
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            errors.append(f"{type(exc).__name__} loading public spread table")
            break
        parser = _TableParser()
        parser.feed(html)
        pages.append((url, parser))

        # Deriv's table pagination uses a component-specific *_page query key.
        page_key = None
        for link in parser.links:
            query = parse_qs(urlparse(urljoin(url, link)).query)
            page_key = next((key for key in query if key.endswith("_page")), page_key)
            if page_key:
                break
        if not page_key:
            match = re.search(r"([A-Za-z0-9_-]+_page)=\d+", html)
            page_key = match.group(1) if match else None
        page_count = 1
        text = " ".join(" ".join(row) for row in parser.rows)
        match = re.search(r"Showing\s+\d+\s*[-–]\s*\d+\s+of\s+(\d+)", html, re.I)
        if match:
            page_count = min(12, math.ceil(int(match.group(1)) / 10))
        if not page_key or len(pages) >= page_count:
            break
        base = urlparse(SPREAD_TABLE_URL)
        query = parse_qs(base.query)
        query[page_key] = [str(len(pages) + 1)]
        url = urlunparse(base._replace(query=urlencode(query, doseq=True)))

    spread_rows: dict[str, dict[str, float]] = {}
    rows_read = 0
    for _, parser in pages:
        header = None
        for row in parser.rows:
            normalized = [_normal_name(cell) for cell in row]
            if any("target spread" in cell for cell in normalized):
                header = normalized
                continue
            if not header or len(row) < 2:
                continue
            name = row[0]
            target_idx = next((i for i, cell in enumerate(header) if "target spread" in cell), None)
            min_idx = next((i for i, cell in enumerate(header) if cell == "min spread"), None)
            if target_idx is None or target_idx >= len(row) or min_idx is None or min_idx >= len(row):
                continue
            pct_match = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*%", row[target_idx])
            numeric = re.search(r"-?[0-9]+(?:\.[0-9]+)?", row[min_idx].replace(",", ""))
            if not pct_match or not numeric:
                continue
            spread_rows[_normal_name(name)] = {
                "target_spread_pct": float(pct_match.group(1)),
                "min_spread": float(numeric.group(0)),
            }
            rows_read += 1
    return spread_rows, {
        "source_url": SPREAD_TABLE_URL,
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "pages_read": len(pages),
        "rows_read": rows_read,
        "errors": errors,
        "note": "Current published target spread/minimum spread snapshot; it is not historical bid/ask data.",
    }


class DerivSocket:
    def __init__(self, ws: aiohttp.ClientWebSocketResponse):
        self.ws = ws
        self.req_id = 10
        self.last_request = 0.0

    async def request(self, payload: dict[str, Any], pace: bool = True) -> dict[str, Any]:
        self.req_id += 1
        payload = dict(payload)
        payload["req_id"] = self.req_id
        if pace:
            delay = HISTORY_REQUEST_PACE_SECONDS - (time.monotonic() - self.last_request)
            if delay > 0:
                await asyncio.sleep(delay)
        await self.ws.send_json(payload)
        self.last_request = time.monotonic()
        while True:
            message = await self.ws.receive(timeout=45)
            if message.type != aiohttp.WSMsgType.TEXT:
                if message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    raise RuntimeError("Deriv closed the public history WebSocket.")
                continue
            response = json.loads(message.data)
            if response.get("req_id") != self.req_id:
                continue
            if response.get("error"):
                error = response["error"]
                raise RuntimeError(f"Deriv {error.get('code', 'API error')}: {error.get('message', 'request failed')}")
            return response


async def fetch_manifest(session: aiohttp.ClientSession) -> list[dict[str, Any]]:
    token = os.environ.get("WORKER_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Modal secret pinky-signals-monitor is missing WORKER_TOKEN.")
    headers = {
        "X-Worker-Token": token,
        "Accept": "application/json",
        "Cache-Control": "no-cache, no-store, max-age=0",
    }
    last_error = ""
    for attempt in range(1, 4):
        try:
            async with session.get(
                f"{SIGNALS_API_BASE_URL}/api.php?action=worker_manifest&_validation={time.time_ns()}",
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as response:
                body_text = await response.text()
                try:
                    body = json.loads(body_text)
                except json.JSONDecodeError:
                    body = None
                if response.status < 500 and isinstance(body, dict) and body.get("ok"):
                    rows = body.get("instruments")
                    if not isinstance(rows, list):
                        raise RuntimeError("worker_manifest returned no instruments list.")
                    return rows
                if response.status >= 500:
                    last_error = f"HTTP {response.status} {response.headers.get('Content-Type', 'unknown')}"
                elif not isinstance(body, dict):
                    title = re.search(r"<title[^>]*>(.*?)</title>", body_text, re.I | re.S)
                    title_text = " ".join(title.group(1).split())[:80] if title else "no JSON body"
                    last_error = f"HTTP {response.status} {response.headers.get('Content-Type', 'unknown')}: {title_text}"
                else:
                    last_error = f"HTTP {response.status} JSON ok=false"
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_error = f"worker_manifest {type(exc).__name__}"
        if attempt < 3:
            await asyncio.sleep(0.5 * attempt)
    raise RuntimeError(f"Could not read current Pinky worker manifest after 3 tries ({last_error}).")


async def fetch_candles(socket: DerivSocket, symbol: str, start: int, end: int) -> tuple[list[dict[str, float]], list[str]]:
    candles: dict[int, dict[str, float]] = {}
    errors: list[str] = []
    cursor = start
    pages = 0
    while cursor < end:
        chunk_end = min(end, cursor + PAGE_BARS * BAR_SECONDS)
        try:
            response = await socket.request({
                "ticks_history": symbol,
                "style": "candles",
                "granularity": BAR_SECONDS,
                "count": PAGE_BARS,
                "start": cursor,
                "end": str(chunk_end),
            })
        except Exception as exc:
            errors.append(f"page {pages + 1}: {str(exc)[:220]}")
            break
        rows = response.get("candles") or response.get("history", {}).get("candles") or []
        parsed: list[dict[str, float]] = []
        for row in rows:
            try:
                epoch = int(row["epoch"])
                if cursor <= epoch < end and epoch + BAR_SECONDS <= end:
                    parsed.append({
                        "epoch": epoch, "open": float(row["open"]), "high": float(row["high"]),
                        "low": float(row["low"]), "close": float(row["close"]),
                    })
            except (KeyError, TypeError, ValueError):
                continue
        if not parsed:
            errors.append(f"no M5 candles in requested range starting {cursor}")
            break
        previous_cursor = cursor
        for bar in parsed:
            candles[int(bar["epoch"])] = bar
        last_epoch = max(int(bar["epoch"]) for bar in parsed)
        cursor = last_epoch + BAR_SECONDS
        pages += 1
        if cursor <= previous_cursor:
            errors.append("history pagination made no forward progress")
            break
    return [candles[epoch] for epoch in sorted(candles)], errors


async def fetch_ticks(socket: DerivSocket, symbol: str, epoch: int) -> tuple[list[float], str | None]:
    try:
        response = await socket.request({
            "ticks_history": symbol,
            "style": "ticks",
            "count": 1000,
            "start": epoch,
            "end": str(epoch + BAR_SECONDS),
        })
    except Exception as exc:
        return [], f"{type(exc).__name__}: {str(exc)[:180]}"
    history = response.get("history") or {}
    prices = history.get("prices") or []
    times = history.get("times") or []
    pairs = []
    for time_value, price_value in zip(times, prices):
        try:
            tick_time, price = int(time_value), float(price_value)
            if epoch <= tick_time < epoch + BAR_SECONDS:
                pairs.append((tick_time, price))
        except (TypeError, ValueError):
            continue
    pairs.sort(key=lambda pair: pair[0])
    if not pairs:
        return [], "tick endpoint returned no timestamped prices for ambiguous M5 bar"
    return [price for _, price in pairs], None


def _spread_for(instrument: dict[str, Any], table: dict[str, dict[str, float]]) -> dict[str, float] | None:
    name = _normal_name(str(instrument.get("display_name") or ""))
    row = table.get(name)
    if row:
        return row
    # Deriv may omit the word "Index" in a table cell; try only exact
    # normalized names after removing that word to avoid fuzzy mis-matches.
    name_without_index = " ".join(part for part in name.split() if part != "index")
    candidates = [row for key, row in table.items() if " ".join(part for part in key.split() if part != "index") == name_without_index]
    return candidates[0] if len(candidates) == 1 else None


def _metric_summary(trades: list[dict[str, Any]], use_net: bool = True) -> dict[str, Any]:
    values = [float(row["net_r"] if use_net else row["gross_r"]) for row in trades if row.get("status") == "closed" and (not use_net or row.get("cost_valid"))]
    wins = sum(value > 0 for value in values)
    equity = peak = max_drawdown = 0.0
    ordered = sorted((row for row in trades if row.get("status") == "closed" and (not use_net or row.get("cost_valid"))), key=lambda row: int(row["exit_epoch"]))
    for row in ordered:
        equity += float(row["net_r"] if use_net else row["gross_r"])
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
    return {
        "trade_count": len(values),
        "win_rate_pct": (100.0 * wins / len(values)) if values else None,
        "average_r_per_trade": (sum(values) / len(values)) if values else None,
        "max_realized_drawdown_r": max_drawdown if values else None,
        "profit_erased_by_cost_count": sum(
            float(row["gross_r"]) > 0 and float(row["net_r"]) <= 0
            for row in trades if row.get("status") == "closed" and row.get("cost_valid")
        ) if use_net else None,
    }


def _local_day(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).astimezone(LAGOS_TZ).date().isoformat()


def _cadence(alert_epochs: list[int], start: int, end: int) -> dict[str, Any]:
    # Keep simultaneous alerts from different symbols as separate alerts.
    alerts = sorted(alert_epochs)
    days = set()
    cursor = datetime.fromtimestamp(start, timezone.utc).astimezone(LAGOS_TZ).date()
    final = datetime.fromtimestamp(max(start, end - 1), timezone.utc).astimezone(LAGOS_TZ).date()
    while cursor <= final:
        days.add(cursor.isoformat())
        cursor += timedelta(days=1)
    active_days = {_local_day(epoch) for epoch in alerts}
    gaps = [(right - left) / 3600.0 for left, right in zip(alerts, alerts[1:])]
    duration_days = max((end - start) / 86400.0, 1e-9)
    return {
        "alert_count": len(alerts),
        "alerts_per_week": len(alerts) * 7.0 / duration_days,
        "days_in_window": len(days),
        "days_with_zero_alerts": sum(day not in active_days for day in days),
        "longest_gap_hours": max(gaps) if gaps else None,
        "alert_days": len(active_days),
    }


def _stages_for_period(
    bars: list[dict[str, float]],
    stage_rows: list[dict[str, Any]],
    trend_rows: list[dict[str, Any]],
    start: int,
    end: int,
) -> dict[str, int]:
    stage_sweeps = sum(start <= int(row["sweep_known_at"]) < end for row in stage_rows)
    stage_fvg = sum(
        row.get("fvg_epoch") is not None
        and start <= int(row["fvg_epoch"]) + BAR_SECONDS < end
        for row in stage_rows
    )
    stage_ifvg = sum(
        row.get("confirmation_epoch") is not None
        and start <= int(row["confirmation_epoch"]) < end
        for row in stage_rows
    )
    trend_counts = {1: 0, -1: 0, 0: 0}
    for row in trend_rows:
        if start <= int(row["known_at"]) < end:
            trend_counts[int(row["direction"])] += 1
    candle_count = sum(start <= int(bar["epoch"]) + BAR_SECONDS < end for bar in bars)
    return {
        "completed_m5_bars": candle_count,
        "m30_bull_trend_bars": trend_counts[1],
        "m30_bear_trend_bars": trend_counts[-1],
        "m30_neutral_or_warmup_bars": trend_counts[0],
        "m5_sweeps": stage_sweeps,
        "sweeps_with_opposing_fvg": stage_fvg,
        "sweeps_with_confirmed_ifvg": stage_ifvg,
    }


def _simulate_period(
    events: list[dict[str, Any]],
    bars: list[dict[str, float]],
    variant: str,
    spread: dict[str, float] | None,
    tick_size: float,
    ticks_by_epoch: dict[int, list[float]],
    window_start: int,
    window_end: int,
    cost_multiplier: float = 1.0,
    slippage_ticks_per_side: float = 1.0,
) -> tuple[dict[str, Any], set[int]]:
    # Leave a full maximum setup/trade lifetime at the end so the evaluation
    # period never counts unresolved look-forward outcomes.
    safe_end = window_end - MAX_SETUP_LIFETIME_BARS * BAR_SECONDS
    eligible = [event for event in events if window_start <= int(event["alert_epoch"]) < safe_end]
    sent_alerts: list[dict[str, Any]] = []
    trades: list[dict[str, Any]] = []
    ambiguous_epochs: set[int] = set()
    blocked_by_active = 0
    busy_until_index = -1
    costs_available = spread is not None
    bars_by_epoch = {int(bar["epoch"]): index for index, bar in enumerate(bars)}
    for event in eligible:
        confirmation_index = int(event["bar_index"])
        if confirmation_index <= busy_until_index:
            blocked_by_active += 1
            continue
        sent_alerts.append({
            "symbol": event["symbol"],
            "direction": event["direction"],
            "alert_epoch": int(event["alert_epoch"]),
            "dedupe_key": event["dedupe_key"],
            "payload": make_alert_payload(event, variant),
        })
        trade = entry_and_outcome(
            event,
            bars,
            variant,
            spread_pct=float(spread["target_spread_pct"]) if spread else 0.0,
            tick_size=tick_size,
            min_spread=float(spread["min_spread"]) if spread else 0.0,
            spread_multiplier=cost_multiplier,
            slippage_ticks_per_side=slippage_ticks_per_side,
            ticks_by_epoch=ticks_by_epoch,
        )
        trade.update({"symbol": event["symbol"], "direction": event["direction"], "cost_valid": costs_available})
        trade["dedupe_key"] = event["dedupe_key"]
        ambiguous_epochs.update(int(epoch) for epoch in trade.get("ambiguous_epochs", []))
        trades.append(trade)
        if trade.get("status") == "closed":
            exit_bar_epoch = int(trade["exit_epoch"]) - BAR_SECONDS
            busy_until_index = max(busy_until_index, bars_by_epoch.get(exit_bar_epoch, confirmation_index))
        elif variant == "midpoint_retest":
            busy_until_index = max(busy_until_index, confirmation_index + DEFAULT_CONFIG.midpoint_retest_bars)
        else:
            busy_until_index = max(busy_until_index, confirmation_index + 1)
    return {
        "variant": variant,
        "alert_cadence": _cadence([int(row["alert_epoch"]) for row in sent_alerts], window_start, window_end),
        "closed_trade_gross": _metric_summary(trades, use_net=False),
        "closed_trade_net": _metric_summary(trades, use_net=True) if costs_available else None,
        "cost_coverage": "available" if costs_available else "missing official spread row",
        "costs_consume_winners": sum(
            float(row.get("gross_r", 0)) > 0 and float(row.get("net_r", 0)) <= 0
            for row in trades if row.get("status") == "closed" and costs_available
        ) if costs_available else None,
        "alerts_suppressed_while_active": blocked_by_active,
        "not_filled_count": sum(row.get("status") != "closed" for row in trades),
        "not_filled_reasons": _count_reasons(trades),
        "alerts": sent_alerts,
        "trades": trades,
    }, ambiguous_epochs


def _count_reasons(trades: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for trade in trades:
        if trade.get("status") != "closed":
            reason = str(trade.get("reason", "unknown"))
            counts[reason] = counts.get(reason, 0) + 1
    return counts


def _rollup_group(
    symbol_results: list[dict[str, Any]],
    period_name: str,
    variant: str,
    start: int,
    end: int,
    category: str | None,
) -> dict[str, Any]:
    members = [
        row for row in symbol_results
        if row["history"]["reliable_coverage"] and (category is None or row["category"] == category)
    ]
    alerts: list[dict[str, Any]] = []
    trades: list[dict[str, Any]] = []
    stages = {key: 0 for key in (
        "completed_m5_bars", "m30_bull_trend_bars", "m30_bear_trend_bars",
        "m30_neutral_or_warmup_bars", "m5_sweeps", "sweeps_with_opposing_fvg",
        "sweeps_with_confirmed_ifvg",
    )}
    for row in members:
        period = row["period"][period_name]
        result = period["variants"][variant]
        alerts.extend(result["alerts"])
        trades.extend(result["trades"])
        for key, value in period["stages"].items():
            stages[key] += int(value)
    cost_coverage_complete = bool(members) and all(row["spread_cost"] is not None for row in members)
    alert_epochs = [int(row["alert_epoch"]) for row in alerts]
    return {
        "category": category or "all",
        "reliable_symbols_included": len(members),
        "symbols_with_public_spread_rows": sum(row["spread_cost"] is not None for row in members),
        "spread_cost_coverage_complete": cost_coverage_complete,
        "stage_counts": stages,
        "alert_cadence": _cadence(alert_epochs, start, end),
        "gross_trade_metrics": _metric_summary(trades, use_net=False),
        "net_trade_metrics": _metric_summary(trades, use_net=True) if cost_coverage_complete else None,
        "cost_coverage_note": None if cost_coverage_complete else "Net watchlist/group metrics withheld because one or more reliable symbols lacks a current public spread row.",
    }


def _write_artifacts(report: dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    with (out_dir / "symbol-results.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["symbol", "display_name", "category", "history_coverage_pct", "spread_cost_status", "period", "variant", "alerts", "alerts_per_week", "days_zero_alerts", "longest_gap_hours", "gross_trades", "gross_win_rate_pct", "gross_avg_r", "net_trades", "net_win_rate_pct", "net_avg_r", "net_drawdown_r", "tick_resolved_trades", "tick_fallback_trades"])
        for item in report["symbols"]:
            for period_name, period in item["period"].items():
                for variant, result in period["variants"].items():
                    gross, net = result["closed_trade_gross"], result["closed_trade_net"] or {}
                    writer.writerow([
                        item["symbol"], item["display_name"], item["category"], item["history"]["coverage_pct"], item["spread_row_status"], period_name, variant,
                        result["alert_cadence"]["alert_count"], result["alert_cadence"]["alerts_per_week"], result["alert_cadence"]["days_with_zero_alerts"], result["alert_cadence"]["longest_gap_hours"],
                        gross["trade_count"], gross["win_rate_pct"], gross["average_r_per_trade"], net.get("trade_count"), net.get("win_rate_pct"), net.get("average_r_per_trade"), net.get("max_realized_drawdown_r"), result.get("tick_resolved_trade_count"), result.get("tick_fallback_trade_count"),
                    ])
    with (out_dir / "dry-run-alerts.jsonl").open("w", encoding="utf-8") as handle:
        for item in report["symbols"]:
            for period_name, period in item["period"].items():
                for variant, result in period["variants"].items():
                    for alert in result["alerts"]:
                        handle.write(json.dumps({"period": period_name, "variant": variant, **alert}, separators=(",", ":")) + "\n")


async def run_validation(period_days: int = DATA_DAYS, development_days: int = DEVELOPMENT_DAYS) -> dict[str, Any]:
    if period_days > 59 or period_days < 30:
        raise RuntimeError("This validation runner accepts 30–59 history days to remain inside the normal Deriv history bucket.")
    timeout = aiohttp.ClientTimeout(total=60, connect=20, sock_read=45)
    connector = aiohttp.TCPConnector(limit=8, ttl_dns_cache=300)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        manifest_error = None
        try:
            instruments = await fetch_manifest(session)
            manifest_source = "current_worker_manifest"
        except RuntimeError as exc:
            manifest_error = str(exc)
            instruments = []
            manifest_source = "historical_handover_catalogue_fallback"
        spread_table, spread_source = await fetch_spread_table(session)
        now = int(time.time())
        data_end = now - now % BAR_SECONDS
        data_start = data_end - period_days * 86400
        warmup_end = data_start + WARMUP_DAYS * 86400
        dev_end = warmup_end + development_days * 86400
        if dev_end >= data_end:
            raise RuntimeError("Development window leaves no later holdout window.")
        windows = {
            "development": {"window_start": warmup_end, "window_end": dev_end},
            "evaluation": {"window_start": dev_end, "window_end": data_end},
        }
        expected_bars = int((data_end - data_start) / BAR_SECONDS)
        socket_errors: dict[str, str] = {}
        histories: dict[str, list[dict[str, float]]] = {}
        spreads: dict[str, dict[str, float] | None] = {}
        active_symbols: set[str] = set()
        async with session.ws_connect(DERIV_PUBLIC_WS_URL, heartbeat=25, receive_timeout=45) as ws:
            socket = DerivSocket(ws)
            active_response = await socket.request({"active_symbols": "full"}, pace=False)
            active_rows = active_response.get("active_symbols", [])
            active_by_symbol = {
                str(row.get("underlying_symbol") or row.get("symbol") or ""): row
                for row in active_rows
                if row.get("underlying_symbol") or row.get("symbol")
            }
            active_symbols = set(active_by_symbol)
            if not instruments:
                for baseline in HANDOVER_CATALOGUE:
                    row = active_by_symbol.get(baseline["symbol"])
                    if not row:
                        instruments.append({
                            **baseline,
                            "display_name": baseline["symbol"],
                            "pip_size": None,
                        })
                        continue
                    instruments.append({
                        **baseline,
                        "display_name": str(row.get("underlying_symbol_name") or row.get("display_name") or baseline["symbol"]),
                        "pip_size": row.get("pip_size", row.get("pip")),
                    })
            elif len(instruments) != 25:
                print(f"NOTICE: current worker manifest has {len(instruments)} enabled instruments (expected 25). Testing returned manifest exactly.")
            for instrument in instruments:
                symbol = str(instrument.get("symbol") or "")
                if not symbol:
                    socket_errors["<manifest-row>"] = "worker manifest entry had no symbol"
                    continue
                if symbol not in active_symbols:
                    socket_errors[symbol] = "not returned by Deriv active_symbols at validation time"
                    continue
                active_meta = active_by_symbol[symbol]
                tick_size = float(
                    instrument.get("pip_size")
                    or active_meta.get("pip_size")
                    or active_meta.get("pip")
                    or 0.0
                )
                if not math.isfinite(tick_size) or tick_size <= 0:
                    socket_errors[symbol] = "Deriv active_symbols did not provide a usable pip_size"
                    continue
                instrument["pip_size"] = tick_size
                rows, errors = await fetch_candles(socket, symbol, data_start, data_end)
                histories[symbol] = rows
                if errors:
                    socket_errors[symbol] = "; ".join(errors)
                print(f"history {symbol}: {len(rows)} M5 bars / {expected_bars} expected" + (f"; {len(errors)} fetch issue(s)" if errors else ""))
                spreads[symbol] = _spread_for(instrument, spread_table)

            all_events: dict[str, list[dict[str, Any]]] = {}
            scanned: dict[str, dict[str, Any]] = {}
            for instrument in instruments:
                symbol = str(instrument.get("symbol") or "")
                bars = histories.get(symbol, [])
                if not bars:
                    all_events[symbol] = []
                    scanned[symbol] = {"events": [], "diagnostics": {}, "stage_rows": [], "trend_rows": []}
                    continue
                tick_size = float(instrument["pip_size"])
                events, diagnostics = scan_setups(
                    bars,
                    symbol,
                    str(instrument.get("display_name") or symbol),
                    tick_size,
                )
                # Rebuild indicator timeline for period-stage attribution.
                from max_candidate_strategy import m30_trend
                _, trend_rows = m30_trend(bars)
                all_events[symbol] = events
                scanned[symbol] = {
                    "events": events,
                    "diagnostics": {key: value for key, value in diagnostics.items() if key != "stage_rows"},
                    "stage_rows": diagnostics.get("stage_rows", []),
                    "trend_rows": trend_rows,
                }

            symbol_results: list[dict[str, Any]] = []
            ambiguous_by_symbol: dict[str, set[int]] = {}
            for instrument in instruments:
                symbol = str(instrument.get("symbol") or "")
                bars = histories.get(symbol, [])
                if not bars:
                    continue
                tick_size = float(instrument["pip_size"])
                spread = spreads.get(symbol)
                period_result: dict[str, Any] = {}
                for period_name, window in windows.items():
                    period_result[period_name] = {
                        "window_start": window["window_start"],
                        "window_end": window["window_end"],
                        "stages": _stages_for_period(
                            bars,
                            scanned[symbol]["stage_rows"],
                            scanned[symbol]["trend_rows"],
                            window["window_start"],
                            window["window_end"],
                        ),
                        "variants": {},
                    }
                    for variant in ("market_next_open", "midpoint_retest"):
                        summary, ambiguous = _simulate_period(
                            all_events[symbol], bars, variant, spread, tick_size, {},
                            window["window_start"], window["window_end"],
                        )
                        period_result[period_name]["variants"][variant] = summary
                        ambiguous_by_symbol.setdefault(symbol, set()).update(ambiguous)
                expected = expected_bars
                got = len(bars)
                coverage = got / expected if expected else 0.0
                symbol_results.append({
                    "symbol": symbol,
                    "display_name": str(instrument.get("display_name") or symbol),
                    "category": str(instrument.get("category") or "other"),
                    "pip_size": tick_size,
                    "history": {
                        "bar_count": got,
                        "expected_bars": expected,
                        "coverage_pct": round(100 * coverage, 3),
                        "first_epoch": int(bars[0]["epoch"]),
                        "last_closed_bar_epoch": int(bars[-1]["epoch"]),
                        "fetch_error": socket_errors.get(symbol),
                        "reliable_coverage": coverage >= 0.95,
                    },
                    "spread_cost": spread,
                    "spread_row_status": "available" if spread else "missing from public specifications table",
                    "scan_diagnostics": scanned[symbol]["diagnostics"],
                    "period": period_result,
                })

            # Resolve every stop/target double-touch with tick history where
            # possible, then rerun results using those first-touch paths.
            needed_ticks = [(symbol, epoch) for symbol, epochs in ambiguous_by_symbol.items() for epoch in sorted(epochs)]
            tick_data: dict[str, dict[int, list[float]]] = {}
            tick_errors: list[dict[str, Any]] = []
            print(f"tick resolution requests: {len(needed_ticks)} ambiguous bars")
            for symbol, epoch in needed_ticks:
                prices, error = await fetch_ticks(socket, symbol, epoch)
                if prices:
                    tick_data.setdefault(symbol, {})[epoch] = prices
                elif error:
                    tick_errors.append({"symbol": symbol, "epoch": epoch, "error": error})

            for instrument in instruments:
                symbol = str(instrument.get("symbol") or "")
                bars = histories.get(symbol, [])
                if not bars:
                    continue
                target = next((row for row in symbol_results if row["symbol"] == symbol), None)
                if target is None:
                    continue
                tick_size = float(instrument["pip_size"])
                spread = spreads.get(symbol)
                for period_name, window in windows.items():
                    for variant in ("market_next_open", "midpoint_retest"):
                        baseline, _ = _simulate_period(
                            all_events[symbol], bars, variant, spread, tick_size,
                            tick_data.get(symbol, {}), window["window_start"], window["window_end"],
                        )
                        stress, _ = _simulate_period(
                            all_events[symbol], bars, variant, spread, tick_size,
                            tick_data.get(symbol, {}), window["window_start"], window["window_end"],
                            cost_multiplier=2.0, slippage_ticks_per_side=2.0,
                        )
                        baseline["tick_ambiguous_bar_count"] = len({
                            epoch for trade in baseline["trades"] for epoch in trade.get("ambiguous_epochs", [])
                        })
                        baseline["tick_resolved_trade_count"] = sum(
                            trade.get("ambiguous_resolution") == "ticks" for trade in baseline["trades"]
                        )
                        baseline["tick_fallback_trade_count"] = sum(
                            trade.get("ambiguous_resolution") == "stop_first_or_no_target" for trade in baseline["trades"]
                        )
                        baseline["trade_count_gross"] = baseline["closed_trade_gross"]["trade_count"]
                        baseline["trade_count_net"] = baseline["closed_trade_net"]["trade_count"] if baseline["closed_trade_net"] else None
                        baseline["stress_2x_costs_net"] = stress["closed_trade_net"]
                        target["period"][period_name]["variants"][variant] = baseline

    groups: dict[str, Any] = {}
    for period_name, window in windows.items():
        groups[period_name] = {}
        for group_name in ("all", "step", "volatility", "other"):
            category = None if group_name == "all" else group_name
            groups[period_name][group_name] = {
                variant: _rollup_group(symbol_results, period_name, variant, window["window_start"], window["window_end"], category)
                for variant in ("market_next_open", "midpoint_retest")
            }

    # The report records dry-run alert payloads; no customer-facing delivery
    # route is called. The local Modal entrypoint writes the downloadable files.
    report = {
        "project": "Pinky Signals",
        "candidate": "MAX-inspired M30/M5 sweep → IFVG",
        "live_monitor_modified_or_deployed": False,
        "live_signal_or_notification_endpoint_called": False,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "data_source": f"{manifest_source} + Deriv public active_symbols and ticks_history M5 candles/ticks",
        "period": {
            "start_epoch": data_start,
            "end_epoch": data_end,
            "start_utc": datetime.fromtimestamp(data_start, timezone.utc).isoformat(),
            "end_utc": datetime.fromtimestamp(data_end, timezone.utc).isoformat(),
            "days": period_days,
            "warmup_days": WARMUP_DAYS,
            "development_days": development_days,
            "evaluation_days": (data_end - dev_end) / 86400.0,
            "development_window": {"start": windows["development"]["window_start"], "end": windows["development"]["window_end"]},
            "evaluation_window": {"start": windows["evaluation"]["window_start"], "end": windows["evaluation"]["window_end"]},
        },
        "strategy_rules": {
            "trend": "Only complete M30 bars. EMA20>EMA50 and close>EMA20 for buys; inverse for sells; otherwise neutral.",
            "sweep": "M5 wick breaches the prior 12 completed-bar high/low by at least max(2 ticks, 0.05 ATR14), then closes back through that level, against M30 trend.",
            "ifvg": "After the sweep, a >=0.10 ATR opposing three-candle FVG forms. A later completed M5 close through its far edge confirms the inverse FVG in M30 trend direction.",
            "entry_market": "Alert at IFVG close; backtest fills next M5 open only if within ±0.25 ATR of confirmation close.",
            "entry_midpoint": "Alert at IFVG close with the IFVG midpoint as limit; wait at most 6 M5 bars for retest.",
            "stop": "Sweep wick extreme plus/minus max(0.10 ATR14 at sweep, one instrument pip_size).",
            "target": "1.5R; R is chart-price distance from entry fill to stop.",
            "expiry": "A setup expires after 12 M5 bars after fill; midpoint order expires after 6 bars. One active setup per symbol, one alert per sweep candle.",
            "stale_info": "The live alert reference/zone is based only on completed candles. A market entry is skipped if next open is outside the stated zone.",
        },
        "cost_assumptions": {
            "baseline": "For spread rows found on Deriv's current public CFD specifications, charge max(minimum spread in price units, target-spread percentage × entry price); add 1 pip_size slippage at entry and exit; no commission or swap.",
            "stress": "2× spread estimate and 2 pip_size slippage per side.",
            "limitation": "This is a current spread proxy, not historical bid/ask spread. The official page notes the figures reflect recent data and may differ by trade scenario. Missing spread rows are excluded from net results.",
            "spread_source": spread_source,
        },
        "manifest": {
            "source": manifest_source,
            "current_manifest_error": manifest_error,
            "enabled_instrument_count": len(instruments),
            "active_on_deriv_count": len(active_symbols),
            "configured_symbols_missing_from_deriv_active": [str(row.get("symbol")) for row in instruments if str(row.get("symbol")) not in active_symbols],
            "category_counts": {key: sum(str(row.get("category")) == key for row in instruments) for key in ("step", "volatility", "other")},
            "instruments": [{"symbol": row.get("symbol"), "display_name": row.get("display_name"), "category": row.get("category"), "pip_size": row.get("pip_size") or active_by_symbol.get(str(row.get("symbol") or ""), {}).get("pip_size") or active_by_symbol.get(str(row.get("symbol") or ""), {}).get("pip")} for row in instruments],
        },
        "tick_resolution": {
            "ambiguous_bar_requests": len(needed_ticks),
            "bars_with_returned_ticks": sum(len(rows) > 0 for by_epoch in tick_data.values() for rows in by_epoch.values()),
            "errors": tick_errors,
        },
        "history_errors": socket_errors,
        "group_results": groups,
        "symbols": symbol_results,
    }
    return report


@app.function(image=image, secrets=[monitor_secret], timeout=7200, cpu=2, memory=8192)
async def run_validation_remote(period_days: int = DATA_DAYS, development_days: int = DEVELOPMENT_DAYS) -> dict[str, Any]:
    return await run_validation(period_days, development_days)


@app.local_entrypoint()
def main(period_days: int = DATA_DAYS, development_days: int = DEVELOPMENT_DAYS) -> None:
    result = run_validation_remote.remote(period_days, development_days)
    out_dir = Path(os.environ.get("MAX_VALIDATION_OUTPUT", ".max-script-validation"))
    _write_artifacts(result, out_dir)
    summary = {
        "status": "completed",
        "enabled_instrument_count": result.get("manifest", {}).get("enabled_instrument_count"),
        "history_error_count": len(result.get("history_errors", {})),
        "symbol_count": len(result.get("symbols", [])),
        "spread_rows_read": result.get("cost_assumptions", {}).get("spread_source", {}).get("rows_read"),
        "artifact_directory": str(out_dir),
    }
    print(json.dumps(summary, separators=(",", ":")))
