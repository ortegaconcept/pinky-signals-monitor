"""Long-running, restartable Deriv market monitor for Pinky Signals."""
from __future__ import annotations

import asyncio
import json
import logging
import math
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

DEFAULT_ZONE_ATR_MULTIPLIER = 0.25
STRUCTURE_TIMEFRAME_SECONDS = 1800
EXECUTION_TIMEFRAME_SECONDS = 300
STRUCTURE_LOOKBACK_CANDLES = 48
MIN_TARGET_SPACING_R = 0.10
MAX_CHASE_DISTANCE_ATR = 0.75
MIN_SETUP_CONFLUENCE_SCORE = 6
MIN_SETUP_EVIDENCE_GROUPS = 1


def effective_zone_atr_multiplier(configured: Any) -> float:
    """Use configured POI width while preserving the working 0.25 ATR default."""
    return float(configured or DEFAULT_ZONE_ATR_MULTIPLIER)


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


def analyze(candles: list[dict[str, float]], price: float, strength: int, zone_multiplier: float) -> dict[str, Any]:
    """Summarize closed-candle swing structure and ATR-sized points of interest."""
    bars = candles[-1000:]
    if len(bars) < max(2 * strength + 8, 20):
        return {"bias": "neutral", "reason": "Waiting for enough closed candles to confirm swing structure.", "major_high": None, "major_low": None, "upper_zone": None, "lower_zone": None, "atr": None, "near": None, "high_pivots": [], "low_pivots": []}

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
        "high_pivots": [value for _, value in highs[-30:]],
        "low_pivots": [value for _, value in lows[-30:]],
    }


def analyze_major_structure(
    candles: list[dict[str, float]], price: float, strength: int, zone_multiplier: float,
) -> dict[str, Any]:
    """Return trailing 24-hour M30 extremes and confirmed swing context."""
    bars = candles[-(STRUCTURE_LOOKBACK_CANDLES + 1):]
    summary = analyze(bars, price, max(2, strength), zone_multiplier)
    closed = bars[:-1]
    if len(closed) < STRUCTURE_LOOKBACK_CANDLES:
        return summary
    recent = closed[-STRUCTURE_LOOKBACK_CANDLES:]
    major_high = max(float(bar["high"]) for bar in recent)
    major_low = min(float(bar["low"]) for bar in recent)
    atr = summary.get("atr")
    if atr is None or float(atr) <= 0 or major_low >= major_high:
        return summary
    radius = max(float(atr) * zone_multiplier, float(atr) * 0.05)
    near_candidates = []
    if abs(price - major_high) <= radius:
        near_candidates.append((abs(price - major_high), "near_major_high"))
    if abs(price - major_low) <= radius:
        near_candidates.append((abs(price - major_low), "near_major_low"))
    summary.update({
        "major_high": major_high, "major_low": major_low,
        "upper_zone": major_high - radius, "lower_zone": major_low + radius,
        "near": min(near_candidates)[1] if near_candidates else None,
        "structure_timeframe_seconds": STRUCTURE_TIMEFRAME_SECONDS,
        "structure_lookback_candles": len(recent),
    })
    return summary

def candle_patterns(bars: list[dict[str, float]], bias: str) -> list[str]:
    """Recognize common reversal/continuation patterns from completed OHLC bars."""
    if not bars:
        return []
    current = bars[-1]
    op, close = float(current["open"]), float(current["close"])
    high, low = float(current["high"]), float(current["low"])
    body = abs(close - op)
    span = max(high - low, 1e-12)
    effective_body = max(body, span * 0.02)
    upper_wick = high - max(op, close)
    lower_wick = min(op, close) - low
    names: list[str] = []
    if bias == "buyer":
        if close >= op and lower_wick >= 2.0 * effective_body and upper_wick <= 0.8 * effective_body:
            names.append("hammer")
        if close >= op and upper_wick >= 2.0 * effective_body and lower_wick <= 0.8 * effective_body:
            names.append("inverted hammer")
        if len(bars) >= 2:
            previous = bars[-2]
            previous_open, previous_close = float(previous["open"]), float(previous["close"])
            if previous_close < previous_open and close > op and op <= previous_close and close >= previous_open:
                names.append("bullish engulfing")
        if len(bars) >= 3:
            first, middle = bars[-3], bars[-2]
            first_open, first_close = float(first["open"]), float(first["close"])
            middle_open, middle_close = float(middle["open"]), float(middle["close"])
            first_body = abs(first_close - first_open)
            middle_body = abs(middle_close - middle_open)
            if first_close < first_open and first_body >= (float(first["high"]) - float(first["low"])) * 0.45 and middle_body <= first_body * 0.4 and close > op and close >= (first_open + first_close) / 2:
                names.append("morning star")
        if len(bars) >= 3:
            mother, inside = bars[-3], bars[-2]
            if float(inside["high"]) < float(mother["high"]) and float(inside["low"]) > float(mother["low"]) and close > op and close > float(inside["high"]):
                names.append("inside-bar bullish breakout")
    elif bias == "seller":
        if close <= op and upper_wick >= 2.0 * effective_body and lower_wick <= 0.8 * effective_body:
            names.append("shooting star")
        if close <= op and lower_wick >= 2.0 * effective_body and upper_wick <= 0.8 * effective_body:
            names.append("hanging man")
        if len(bars) >= 2:
            previous = bars[-2]
            previous_open, previous_close = float(previous["open"]), float(previous["close"])
            if previous_close > previous_open and close < op and op >= previous_close and close <= previous_open:
                names.append("bearish engulfing")
        if len(bars) >= 3:
            first, middle = bars[-3], bars[-2]
            first_open, first_close = float(first["open"]), float(first["close"])
            middle_open, middle_close = float(middle["open"]), float(middle["close"])
            first_body = abs(first_close - first_open)
            middle_body = abs(middle_close - middle_open)
            if first_close > first_open and first_body >= (float(first["high"]) - float(first["low"])) * 0.45 and middle_body <= first_body * 0.4 and close < op and close <= (first_open + first_close) / 2:
                names.append("evening star")
        if len(bars) >= 3:
            mother, inside = bars[-3], bars[-2]
            if float(inside["high"]) < float(mother["high"]) and float(inside["low"]) > float(mother["low"]) and close < op and close < float(inside["low"]):
                names.append("inside-bar bearish breakout")
    return names


def find_order_block(
    bars: list[dict[str, float]], bias: str, atr: float, poi_low: float, poi_high: float,
) -> dict[str, float] | None:
    """Find a displacement-backed opposing candle overlapping the structural POI."""
    if atr <= 0 or len(bars) < 4:
        return None
    start = max(0, len(bars) - 30)
    for index in range(len(bars) - 2, start - 1, -1):
        candle = bars[index]
        op, close = float(candle["open"]), float(candle["close"])
        if bias == "buyer":
            if close >= op:
                continue
            block_low, block_high = float(candle["low"]), op
        else:
            if close <= op:
                continue
            block_low, block_high = op, float(candle["high"])
        if block_high < poi_low - atr * 0.15 or block_low > poi_high + atr * 0.15:
            continue
        follow_through = bars[index + 1:min(index + 4, len(bars))]
        if bias == "buyer":
            displaced = any(float(item["close"]) >= float(candle["high"]) + atr * 0.5 for item in follow_through)
        else:
            displaced = any(float(item["close"]) <= float(candle["low"]) - atr * 0.5 for item in follow_through)
        if displaced:
            return {"low": block_low, "high": block_high}
    return None


def find_m30_pois(
    candles: list[dict[str, float]], major: dict[str, Any], zone_multiplier: float,
) -> list[dict[str, Any]]:
    """Collect 24-hour M30 extreme, displacement-backed order-block, and active FVG zones."""
    closed = candles[:-1]
    atr = float(major.get("atr") or 0)
    major_high, major_low = major.get("major_high"), major.get("major_low")
    if atr <= 0 or major_high is None or major_low is None:
        return []
    radius = max(atr * zone_multiplier, atr * 0.05)
    pois: list[dict[str, Any]] = [
        {"bias": "buyer", "low": float(major_low), "high": float(major_low) + radius,
         "source": "M30 major low", "quality": 3},
        {"bias": "seller", "low": float(major_high) - radius, "high": float(major_high),
         "source": "M30 major high", "quality": 3},
    ]
    recent = closed[-STRUCTURE_LOOKBACK_CANDLES:]
    if len(recent) < 4:
        return pois
    # Recent displacement-backed order blocks; discard blocks invalidated by a later close.
    for index in range(len(recent) - 2, max(-1, len(recent) - 25), -1):
        bar = recent[index]
        op, close = float(bar["open"]), float(bar["close"])
        following = recent[index + 1:min(index + 4, len(recent))]
        if close < op:
            low, high = float(bar["low"]), op
            displaced = any(float(item["close"]) >= float(bar["high"]) + atr * 0.20 for item in following)
            invalidated = any(float(item["close"]) < low for item in recent[index + 1:])
            bias, source = "buyer", "M30 bullish order block"
        elif close > op:
            low, high = op, float(bar["high"])
            displaced = any(float(item["close"]) <= float(bar["low"]) - atr * 0.20 for item in following)
            invalidated = any(float(item["close"]) > high for item in recent[index + 1:])
            bias, source = "seller", "M30 bearish order block"
        else:
            continue
        if displaced and not invalidated and low < high:
            pois.append({"bias": bias, "low": low, "high": high, "source": source, "quality": 2})
            if sum(1 for poi in pois if poi["source"] == source) >= 3:
                break
    # Three-candle gaps remain candidates unless a later M30 close filled through them.
    for index in range(max(0, len(recent) - 24), len(recent) - 2):
        first, third = recent[index], recent[index + 2]
        if float(third["low"]) > float(first["high"]):
            low, high, bias = float(first["high"]), float(third["low"]), "buyer"
            invalidated = any(float(item["close"]) < low for item in recent[index + 3:])
            source = "M30 bullish fair value gap"
        elif float(third["high"]) < float(first["low"]):
            low, high, bias = float(third["high"]), float(first["low"]), "seller"
            invalidated = any(float(item["close"]) > high for item in recent[index + 3:])
            source = "M30 bearish fair value gap"
        else:
            continue
        if not invalidated and low < high:
            pois.append({"bias": bias, "low": low, "high": high, "source": source, "quality": 1})
    return pois

def liquidity_pool_count(pivots: list[float], reference: float, tolerance: float) -> int:
    """Count confirmed fractal levels clustered near a possible equal-high/low pool."""
    if not pivots or tolerance <= 0:
        return 0
    return sum(1 for value in pivots[-20:] if abs(float(value) - reference) <= tolerance)


def structure_key(bias: str, major_high: float, major_low: float, pip_size: float) -> str:
    step = max(abs(float(pip_size or 0)), 1e-8)
    return f"{bias}:{round(major_low / step)}:{round(major_high / step)}"


def make_trade_setup(
    bias: str, major_high: float, major_low: float, poi_low: float, poi_high: float,
    atr: float, reaction_close: float, timeframe: int, patterns: list[str], swept: bool,
    poi_source: str, reaction_level: float,
    diagnostics: dict[str, int] | None = None,
) -> dict[str, Any] | None:
    """Build M5 execution levels after a closed-candle reaction at an M30 point of interest."""
    def reject(reason: str) -> None:
        if diagnostics is not None:
            diagnostics[reason] = diagnostics.get(reason, 0) + 1
        return None

    if atr <= 0 or poi_low >= poi_high or not (patterns or swept):
        return reject("invalid_or_unconfirmed_poi")
    buffer = atr * 0.20
    if bias == "buyer":
        stop = poi_low - buffer
        risk = poi_high - stop
        if risk <= 0:
            return reject("nonpositive_risk")
        target_1 = poi_high + risk
        target_2 = min(major_high, poi_high + 2.0 * risk)
        if target_2 < target_1 + MIN_TARGET_SPACING_R * risk:
            return reject("insufficient_target_spacing")
        if reaction_close > poi_high + MAX_CHASE_DISTANCE_ATR * atr:
            return reject("chased_price")
        reward_risk = (target_2 - poi_high) / risk
        zone_level = poi_low
    else:
        stop = poi_high + buffer
        risk = stop - poi_low
        if risk <= 0:
            return reject("nonpositive_risk")
        target_1 = poi_low - risk
        target_2 = max(major_low, poi_low - 2.0 * risk)
        if target_2 > target_1 - MIN_TARGET_SPACING_R * risk:
            return reject("insufficient_target_spacing")
        if reaction_close < poi_low - MAX_CHASE_DISTANCE_ATR * atr:
            return reject("chased_price")
        reward_risk = (poi_low - target_2) / risk
        zone_level = poi_high

    score = 6  # M30 structure, qualified POI, and closed M5 break confirmation
    if patterns:
        score += 2
    if swept:
        score += 2
    score = min(score, 10)
    evidence_groups = 1 + int(bool(patterns)) + int(swept)
    if score < MIN_SETUP_CONFLUENCE_SCORE or evidence_groups < MIN_SETUP_EVIDENCE_GROUPS:
        return reject("insufficient_confluence")
    evidence = [poi_source]
    if patterns:
        evidence.append(", ".join(patterns[:3]))
    if swept:
        evidence.append("liquidity sweep and reclaim")
    context = (
        f"{bias.title()} setup at {poi_source}; M30 structure with M5 reaction confirmed by a later closed candle "
        f"beyond {price_text(reaction_level)}. Confluence: {', '.join(evidence)}. "
        "Order blocks and fair value gaps are inferred from OHLC candles, not live order-book data."
    )
    message = (
        f"{bias.title()} setup confirmed: M30 structure, M5 execution. "
        f"Entry area on a retest {price_text(poi_low)}–{price_text(poi_high)}; invalidation {price_text(stop)}; "
        f"targets {price_text(target_1)} and {price_text(target_2)}; confluence {score}/10. "
        "Do not chase outside the entry area; verify the levels and risk before acting."
    )
    return {
        "bias": bias, "price": reaction_close, "zone_price": zone_level,
        "entry_low": poi_low, "entry_high": poi_high, "stop_loss": stop,
        "target_1": target_1, "target_2": target_2, "risk_reward": reward_risk,
        "confluence_score": score, "evidence_groups": evidence_groups,
        "timeframe_seconds": timeframe, "entry_tolerance": atr * 0.20,
        "setup_context": context[:500], "message": message[:500],
    }

def make_continuation_setup(
    bias: str, broken_level: float, retest_low: float, retest_high: float,
    atr: float, confirmation_close: float, timeframe: int,
    diagnostics: dict[str, int] | None = None,
) -> dict[str, Any] | None:
    """Build a trend-continuation setup after a closed-candle break, held retest, and follow-through."""
    def reject(reason: str) -> None:
        if diagnostics is not None:
            key = f"continuation_{reason}"
            diagnostics[key] = diagnostics.get(key, 0) + 1
        return None

    if atr <= 0 or retest_low >= retest_high:
        return reject("invalid_geometry")

    entry_low = broken_level - atr * 0.10
    entry_high = broken_level + atr * 0.10
    buffer = atr * 0.20
    if bias == "buyer":
        stop = min(retest_low, broken_level) - buffer
        risk = entry_high - stop
        if risk <= 0:
            return reject("nonpositive_risk")
        if confirmation_close > entry_high + MAX_CHASE_DISTANCE_ATR * atr:
            return reject("chased_price")
        target_1 = entry_high + risk
        target_2 = entry_high + 1.5 * risk
    else:
        stop = max(retest_high, broken_level) + buffer
        risk = stop - entry_low
        if risk <= 0:
            return reject("nonpositive_risk")
        if confirmation_close < entry_low - MAX_CHASE_DISTANCE_ATR * atr:
            return reject("chased_price")
        target_1 = entry_low - risk
        target_2 = entry_low - 1.5 * risk

    score = 8  # aligned structure, displacement break, held retest, and later close confirmation
    context = (
        f"{bias.title()} continuation: confirmed structure; closed candle broke the swing level "
        f"{price_text(broken_level)} with displacement; price held a retest, then a later closed candle "
        "confirmed follow-through. Levels are derived from OHLC candles and do not guarantee an outcome."
    )
    message = (
        f"{bias.title()} continuation confirmed on the {max(1, timeframe // 60)}-minute chart. "
        f"Entry area on a retest {price_text(entry_low)}–{price_text(entry_high)}; "
        f"invalidation {price_text(stop)}; targets {price_text(target_1)} and {price_text(target_2)}; "
        f"confluence {score}/10. Wait for the entry area; do not chase outside it."
    )
    return {
        "bias": bias, "price": confirmation_close, "zone_price": broken_level,
        "entry_low": entry_low, "entry_high": entry_high, "stop_loss": stop,
        "target_1": target_1, "target_2": target_2, "risk_reward": 1.5,
        "confluence_score": score, "evidence_groups": 2, "timeframe_seconds": timeframe,
        "setup_context": context[:500], "message": message[:500],
    }


def setup_already_resolved(setup: dict[str, Any], live_price: float) -> str | None:
    """Reject stale setups outside the entry band or already at their stop/first target."""
    if not math.isfinite(live_price):
        return None
    bias = str(setup.get("bias") or "").lower()
    stop = float(setup.get("stop_loss") or 0)
    target_1 = float(setup.get("target_1") or 0)
    entry_low = float(setup.get("entry_low") or 0)
    entry_high = float(setup.get("entry_high") or 0)
    tolerance = float(setup.get("entry_tolerance") or 0)
    if live_price < entry_low - tolerance or live_price > entry_high + tolerance:
        return "entry_zone_missed"
    if bias == "buyer":
        if live_price <= stop:
            return "invalidation"
        if live_price >= target_1:
            return "target_1"
    elif bias == "seller":
        if live_price >= stop:
            return "invalidation"
        if live_price <= target_1:
            return "target_1"
    return None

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
        "user_id": int(trade["user_id"]),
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
def update_live_candle(
    candles: list[dict[str, float]], price: float, epoch: int, timeframe: int, max_candles: int,
) -> tuple[list[dict[str, float]], dict[str, float] | None, bool]:
    """Update a live candle from a quote and return the bar that just closed, if any."""
    candle_epoch = epoch - epoch % timeframe
    closed_bar = None
    skipped_gap = False
    if candles and int(candles[-1]["epoch"]) == candle_epoch:
        current = candles[-1]
        current["high"] = max(float(current["high"]), price)
        current["low"] = min(float(current["low"]), price)
        current["close"] = price
    else:
        if candles:
            closed_bar = dict(candles[-1])
            skipped_gap = candle_epoch - int(closed_bar["epoch"]) > timeframe * 2
        candles.append({"epoch": candle_epoch, "open": price, "high": price, "low": price, "close": price})
        candles = candles[-max_candles:]
    return candles, closed_bar, skipped_gap

async def load_candle_histories(
    ws: aiohttp.ClientWebSocketResponse,
    instruments: list[dict],
) -> tuple[dict[str, dict[int, list[dict[str, float]]]], dict[str, str]]:
    """Load M5 execution and M30 structure candles for each enabled market."""
    pending: dict[int, tuple[str, int]] = {}
    histories: dict[str, dict[int, list[dict[str, float]]]] = {}
    errors: dict[str, str] = {}
    for instrument in instruments:
        symbol = str(instrument["symbol"])
        requested_m5 = min(1000, max(120, int(instrument.get("lookback_candles") or 120)))
        requests = (
            (EXECUTION_TIMEFRAME_SECONDS, requested_m5),
            (STRUCTURE_TIMEFRAME_SECONDS, max(STRUCTURE_LOOKBACK_CANDLES + 8, min(120, (requested_m5 + 5) // 6))),
        )
        for timeframe, count in requests:
            req_id = secrets.randbelow(1_000_000_000) + 1
            while req_id in pending:
                req_id = secrets.randbelow(1_000_000_000) + 1
            pending[req_id] = (symbol, timeframe)
            await ws.send_json({
                "ticks_history": symbol, "count": count, "end": "latest",
                "style": "candles", "granularity": timeframe, "req_id": req_id,
            })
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
        symbol, timeframe = pending.pop(req_id)
        if response.get("error"):
            errors[f"{symbol}:{timeframe}"] = str(response["error"].get("message", "ticks_history failed"))[:450]
            continue
        raw_candles = response.get("candles") or response.get("history", {}).get("candles") or []
        try:
            histories.setdefault(symbol, {})[timeframe] = [{
                "epoch": int(item["epoch"]), "open": float(item["open"]), "high": float(item["high"]),
                "low": float(item["low"]), "close": float(item["close"]),
            } for item in raw_candles]
        except (KeyError, TypeError, ValueError) as exc:
            errors[f"{symbol}:{timeframe}"] = f"Invalid Deriv candle history: {exc}"[:450]
    for symbol, timeframe in pending.values():
        errors[f"{symbol}:{timeframe}"] = "Deriv did not return candle history within 90 seconds."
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
    open_trades_by_symbol: dict[str, list[dict]],
) -> None:
    """Monitor M30 structure and confirm actionable reversals on closed M5 candles."""
    diagnostics: dict[str, dict[str, int]] = {}

    def count_diagnostic(symbol: str, reason: str) -> None:
        counts = diagnostics.setdefault(symbol, {})
        counts[reason] = counts.get(reason, 0) + 1

    async def log_detector_diagnostics() -> None:
        while True:
            await asyncio.sleep(900)
            snapshot = {symbol: dict(counts) for symbol, counts in diagnostics.items() if counts}
            for counts in diagnostics.values():
                counts.clear()
            if snapshot:
                LOG.info("M30/M5 detector diagnostics (last 15 minutes): %s",
                         json.dumps(snapshot, sort_keys=True, separators=(",", ":")))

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
                histories, history_errors = await load_candle_histories(ws, candidates)
                active: dict[str, dict] = {}
                runtime: dict[str, dict[str, Any]] = {}
                for instrument in candidates:
                    instrument_id, symbol = int(instrument["id"]), str(instrument["symbol"])
                    symbol_history = histories.get(symbol, {})
                    m5, m30 = symbol_history.get(EXECUTION_TIMEFRAME_SECONDS, []), symbol_history.get(STRUCTURE_TIMEFRAME_SECONDS, [])
                    error = history_errors.get(f"{symbol}:{EXECUTION_TIMEFRAME_SECONDS}") or history_errors.get(f"{symbol}:{STRUCTURE_TIMEFRAME_SECONDS}")
                    if error or len(m5) < 20 or len(m30) < STRUCTURE_LOOKBACK_CANDLES + 1:
                        reason = error or f"Insufficient history: M5={len(m5)}, M30={len(m30)}; need at least 20 and {STRUCTURE_LOOKBACK_CANDLES + 1} candles."
                        state_by_id[instrument_id].update({"status": "error", "last_error": reason[:490]})
                        continue
                    active[symbol] = instrument
                    runtime[symbol] = {
                        "m5": m5, "m30": m30, "pending_reaction": None,
                        "structure_key": None, "last_closed_m5_epoch": 0, "sent_slots": set(),
                    }
                if not active:
                    raise RuntimeError("No enabled instruments returned sufficient M5 and M30 candle history.")

                await ws.send_json({
                    "ticks": list(active.keys()), "subscribe": 1,
                    "req_id": secrets.randbelow(1_000_000_000) + 1,
                })
                LOG.info("M30 structure + M5 execution active for %d of %d enabled instruments", len(active), len(candidates))
                backoff = 2
                signal_tasks: set[asyncio.Task] = set()

                def log_signal_failure(finished: asyncio.Task) -> None:
                    if not finished.cancelled() and finished.exception():
                        error = finished.exception()
                        LOG.error("Signal delivery task failed: %s", error, exc_info=(type(error), error, error.__traceback__))

                def queue_signal(instrument: dict, key: str, setup: dict[str, Any], live_price: float) -> bool:
                    resolved = setup_already_resolved(setup, live_price)
                    if resolved:
                        count_diagnostic(str(instrument["symbol"]), f"signal_not_sent_{resolved}")
                        LOG.info("Ignoring non-actionable M5 confirmation: symbol=%s reason=%s",
                                 instrument["symbol"], resolved)
                        return False
                    task = asyncio.create_task(emit_signal(api, instrument, key, setup))
                    signal_tasks.add(task)
                    task.add_done_callback(signal_tasks.discard)
                    task.add_done_callback(log_signal_failure)
                    return True

                first_tick_symbols: set[str] = set()
                keepalive_task = asyncio.create_task(keep_deriv_alive(ws), name="deriv-app-ping")
                diagnostics_task = asyncio.create_task(log_detector_diagnostics(), name="detector-diagnostics")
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
                            runtime[symbol]["pending_reaction"] = None
                            continue

                        # Record outcomes only for trades the user explicitly marked executed.
                        for trade in list(open_trades_by_symbol.get(symbol, [])):
                            bias = str(trade.get("bias") or "").lower()
                            if bias not in ("buyer", "seller"):
                                continue
                            stop_loss = float(trade.get("stop_loss") or 0)
                            target_1 = float(trade.get("target_1") or 0)
                            target_2 = float(trade.get("target_2") or 0)
                            stop_reached = price <= stop_loss if bias == "buyer" else price >= stop_loss
                            if stop_reached:
                                try:
                                    completed, _ = await record_trade_outcome(api, trade, "stop_hit", price)
                                    if completed and trade in open_trades_by_symbol.get(symbol, []):
                                        open_trades_by_symbol[symbol].remove(trade)
                                except Exception:
                                    LOG.exception("Could not record stop outcome for signal %s", trade.get("signal_id"))
                                continue
                            target_1_reached = price >= target_1 if bias == "buyer" else price <= target_1
                            target_2_reached = price >= target_2 if bias == "buyer" else price <= target_2
                            if target_1_reached and not bool(trade.get("target_1_hit")):
                                try:
                                    completed, _ = await record_trade_outcome(api, trade, "target_1_hit", price)
                                    if completed:
                                        trade["target_1_hit"] = True
                                except Exception:
                                    LOG.exception("Could not record target 1 outcome for signal %s", trade.get("signal_id"))
                            if target_2_reached and bool(trade.get("target_1_hit")):
                                try:
                                    completed, _ = await record_trade_outcome(api, trade, "target_2_hit", price)
                                    if completed and trade in open_trades_by_symbol.get(symbol, []):
                                        open_trades_by_symbol[symbol].remove(trade)
                                except Exception:
                                    LOG.exception("Could not record target 2 outcome for signal %s", trade.get("signal_id"))

                        track = runtime[symbol]
                        track["m5"], closed_m5, gap_m5 = update_live_candle(
                            track["m5"], price, epoch, EXECUTION_TIMEFRAME_SECONDS, 240
                        )
                        track["m30"], _, gap_m30 = update_live_candle(
                            track["m30"], price, epoch, STRUCTURE_TIMEFRAME_SECONDS, 100
                        )
                        major = analyze_major_structure(
                            track["m30"], price, int(instrument.get("swing_strength") or 3),
                            effective_zone_atr_multiplier(instrument.get("zone_atr_multiplier")),
                        )
                        state_by_id[instrument_id].update({
                            "instrument_id": instrument_id, "symbol": symbol, "status": "connected",
                            "price": price, "price_time": mysql_datetime(epoch), "last_tick_epoch": epoch,
                            "bias": major["bias"], "bias_reason": major["reason"],
                            "major_high": major["major_high"], "major_low": major["major_low"],
                            "upper_zone": major["upper_zone"], "lower_zone": major["lower_zone"],
                            "atr": major["atr"], "last_error": None,
                        })
                        if closed_m5 is None or int(closed_m5["epoch"]) <= track["last_closed_m5_epoch"]:
                            continue
                        track["last_closed_m5_epoch"] = int(closed_m5["epoch"])
                        count_diagnostic(symbol, "closed_m5_bars")
                        if gap_m5 or gap_m30:
                            count_diagnostic(symbol, "candle_gap_reset")
                            track["pending_reaction"] = None
                            continue
                        major_high, major_low = major.get("major_high"), major.get("major_low")
                        if major_high is None or major_low is None or major.get("atr") is None:
                            count_diagnostic(symbol, "waiting_for_m30_structure")
                            track["pending_reaction"] = None
                            continue
                        major_high, major_low = float(major_high), float(major_low)
                        range_key = structure_key("M30", major_high, major_low, float(instrument.get("pip_size") or 1e-8))
                        if range_key != track["structure_key"]:
                            track["structure_key"] = range_key
                            track["pending_reaction"] = None
                            track["sent_slots"] = set()
                        if len(track["sent_slots"]) > 96:
                            track["sent_slots"].clear()

                        m5_closed = track["m5"][:-1]
                        execution = analyze(track["m5"], price, 2, 0.25)
                        atr = float(execution.get("atr") or 0)
                        if atr <= 0:
                            atr = float(major["atr"]) * 0.15
                        if atr <= 0:
                            count_diagnostic(symbol, "invalid_m5_atr")
                            track["pending_reaction"] = None
                            continue
                        pois = find_m30_pois(
                            track["m30"], major,
                            effective_zone_atr_multiplier(instrument.get("zone_atr_multiplier")),
                        )
                        if not pois:
                            count_diagnostic(symbol, "no_m30_poi")
                            track["pending_reaction"] = None
                            continue

                        bar = closed_m5
                        current_bar = closed_m5[-1]
                        recent_bars = closed_m5[-3:]
                        patterns_by_bias = {
                            side: candle_patterns(recent_bars, side) for side in ("buyer", "seller")
                        }
                        candidates_now = []
                        for poi in pois:
                            side = str(poi["bias"])
                            touched = any(
                                float(item["low"]) <= float(poi["high"])
                                and float(item["high"]) >= float(poi["low"])
                                for item in recent_bars
                            )
                            if touched and patterns_by_bias[side]:
                                candidates_now.append(poi)
                        # Reversal at a POI is eligible in range markets too; the M30 bias remains visible
                        # context, while the M5 close decides the entry direction.
                        swept_buyer = float(current_bar["low"]) < major_low and float(current_bar["close"]) > major_low
                        swept_seller = float(current_bar["high"]) > major_high and float(current_bar["close"]) < major_high
                        pending = track["pending_reaction"]
                        if pending:
                            pending["bars_waited"] += 1
                            side = pending["bias"]
                            invalidated = (
                                float(current_bar["close"]) < pending["poi_low"] - atr * 0.10
                                if side == "buyer" else
                                float(current_bar["close"]) > pending["poi_high"] + atr * 0.10
                            )
                            if invalidated or pending["structure_key"] != range_key:
                                count_diagnostic(symbol, "pending_reaction_invalidated")
                                track["pending_reaction"] = None
                                pending = None
                            else:
                                if any(float(item["low"]) <= pending["poi_high"] and float(item["high"]) >= pending["poi_low"] for item in recent_bars):
                                    pending["patterns"] = sorted(set(pending["patterns"] + patterns_by_bias[side]))
                                    pending["swept"] = pending["swept"] or (swept_buyer if side == "buyer" else swept_seller)
                                    if pending["patterns"] or pending["swept"]:
                                        pending["trigger_high"] = float(current_bar["high"])
                                        pending["trigger_low"] = float(current_bar["low"])
                                confirmed = (
                                    float(current_bar["close"]) > float(pending["trigger_high"])
                                    and float(current_bar["close"]) > float(current_bar["open"])
                                    if side == "buyer" else
                                    float(current_bar["close"]) < float(pending["trigger_low"])
                                    and float(current_bar["close"]) < float(current_bar["open"])
                                )
                                if confirmed:
                                    reaction_level = float(pending["trigger_high"] if side == "buyer" else pending["trigger_low"])
                                    setup = make_trade_setup(
                                        side, major_high, major_low, float(pending["poi_low"]),
                                        float(pending["poi_high"]), atr, float(current_bar["close"]),
                                        EXECUTION_TIMEFRAME_SECONDS, pending["patterns"], pending["swept"],
                                        str(pending["source"]), reaction_level,
                                        diagnostics=diagnostics.setdefault(symbol, {}),
                                    )
                                    slot = f"{range_key}:{side}:{pending['source']}:{int(current_bar['epoch']) // 3600}"
                                    track["pending_reaction"] = None
                                    if setup and slot not in track["sent_slots"]:
                                        if queue_signal(instrument, slot, setup, price):
                                            track["sent_slots"].add(slot)
                                            count_diagnostic(symbol, "setup_queued")
                                        else:
                                            count_diagnostic(symbol, "setup_rejected_as_stale")
                                    elif slot in track["sent_slots"]:
                                        count_diagnostic(symbol, "hourly_poi_deduplicated")
                                    continue
                                if pending["bars_waited"] >= 3:
                                    count_diagnostic(symbol, "m5_reaction_expired")
                                    track["pending_reaction"] = None
                                    pending = None
                                else:
                                    count_diagnostic(symbol, "awaiting_later_m5_close")
                                    continue

                        if not candidates_now:
                            count_diagnostic(symbol, "no_confirmed_m5_reversal_at_poi")
                            continue
                        current_open, current_close = float(current_bar["open"]), float(current_bar["close"])
                        candidates_now.sort(key=lambda poi: (-int(poi.get("quality", 0)), abs((float(poi["low"]) + float(poi["high"])) / 2 - current_close)))
                        poi = candidates_now[0]
                        side = str(poi["bias"])
                        favorable_close = current_close > current_open if side == "buyer" else current_close < current_open
                        swept = swept_buyer if side == "buyer" else swept_seller
                        if not favorable_close and not swept:
                            count_diagnostic(symbol, "poi_pattern_without_directional_close")
                            continue
                        track["pending_reaction"] = {
                            "structure_key": range_key, "bias": side, "source": str(poi["source"]),
                            "poi_low": float(poi["low"]), "poi_high": float(poi["high"]),
                            "trigger_high": float(current_bar["high"]), "trigger_low": float(current_bar["low"]),
                            "bars_waited": 0, "patterns": patterns_by_bias[side], "swept": swept,
                        }
                        count_diagnostic(symbol, "m30_poi_m5_reaction_started")
                finally:
                    keepalive_task.cancel()
                    diagnostics_task.cancel()
                    await asyncio.gather(keepalive_task, diagnostics_task, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("Shared Deriv monitor reconnecting after error: %s", exc)
            for instrument in instruments:
                instrument_id = int(instrument["id"])
                state_by_id[instrument_id].update({"status": "error", "last_error": str(exc)[:490]})
            await asyncio.sleep(backoff + secrets.randbelow(1000) / 1000)
            backoff = min(backoff * 2, 60)

async def emit_signal(api: Api, instrument: dict, key: str, setup: dict[str, Any]) -> None:
    symbol = str(instrument["symbol"])
    dedupe = f"{symbol}:setup_confirmed:{key}"[:190]
    LOG.info("Submitting confirmed setup to Signals API: symbol=%s bias=%s", symbol, setup["bias"])
    result = await api.request("worker_signal", "POST", {
        "symbol": symbol, "signal_type": "setup_confirmed", "bias": setup["bias"], "dedupe_key": dedupe,
        "price": f"{setup['price']:.10f}", "zone_price": f"{setup['zone_price']:.10f}",
        "entry_low": f"{setup['entry_low']:.10f}", "entry_high": f"{setup['entry_high']:.10f}",
        "stop_loss": f"{setup['stop_loss']:.10f}", "target_1": f"{setup['target_1']:.10f}",
        "target_2": f"{setup['target_2']:.10f}", "risk_reward": f"{setup['risk_reward']:.4f}",
        "confluence_score": setup["confluence_score"], "evidence_groups": setup["evidence_groups"],
        "timeframe_seconds": setup["timeframe_seconds"],
        "entry_tolerance": f"{setup['entry_tolerance']:.10f}",
        "setup_context": setup["setup_context"], "message": setup["message"],
    })
    if result.get("skipped"):
        LOG.info("Confirmed setup skipped by Signals API: symbol=%s reason=%s", symbol, result["skipped"])
        return
    if result.get("signal_id"):
        LOG.info("Confirmed setup saved: signal_id=%s symbol=%s", result["signal_id"], symbol)
        await deliver_push(api, int(result["signal_id"]), int(instrument["id"]), setup["message"], str(instrument["display_name"]))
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
                    for item in stream_items:
                        item["zone_atr_multiplier"] = effective_zone_atr_multiplier(item.get("zone_atr_multiplier"))
                    new_signature = json.dumps(stream_items, sort_keys=True, separators=(",", ":"))
                    if new_signature != stream_signature:
                        if stream_task:
                            stream_task.cancel()
                            await asyncio.gather(stream_task, return_exceptions=True)
                            stream_task = None
                        stream_signature = new_signature
                        LOG.info("M30 major-high/low structure + M5 closed-candle execution active for %d markets", len(stream_items))
                        LOG.info("POI sources: M30 extremes, displacement-backed order blocks, and unfilled fair value gaps; signals are entry-band and freshness gated")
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
                            trade["target_1_hit"] = bool(int(trade.get("target_1_hit") or 0))
                            refreshed.setdefault(symbol, []).append(trade)
                    open_trades_by_symbol.clear()
                    open_trades_by_symbol.update(refreshed)
                except Exception:
                    LOG.exception("Could not refresh open user-marked trades")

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

