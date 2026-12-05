"""Isolated M30/M5 sweep-to-inverse-FVG research candidate.

This module is deliberately not imported by the live monitor. Its rules are
Pinky research rules inspired by the unavailable MAX SCRIPT publication, not
a transcription of that author's Pine source.
"""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
import math
from typing import Any

M5_SECONDS = 300
M30_SECONDS = 1800


@dataclass(frozen=True)
class Config:
    trend_fast_ema: int = 20
    trend_slow_ema: int = 50
    sweep_lookback: int = 12
    sweep_min_atr: float = 0.05
    fvg_min_atr: float = 0.10
    max_bars_sweep_to_confirmation: int = 12
    midpoint_retest_bars: int = 6
    trade_expiry_bars: int = 12
    stop_buffer_atr: float = 0.10
    target_r: float = 1.50
    market_entry_tolerance_atr: float = 0.25


DEFAULT_CONFIG = Config()


def clean_bars(bars: list[dict[str, Any]]) -> list[dict[str, float]]:
    """Sort bars, discard invalid OHLC and keep the last row for duplicate epochs."""
    by_epoch: dict[int, dict[str, float]] = {}
    for row in bars:
        try:
            epoch = int(row["epoch"])
            o, h, low, c = (float(row[key]) for key in ("open", "high", "low", "close"))
        except (KeyError, TypeError, ValueError):
            continue
        if not all(math.isfinite(value) for value in (o, h, low, c)):
            continue
        if h < max(o, c, low) or low > min(o, c, h):
            continue
        by_epoch[epoch] = {"epoch": epoch, "open": o, "high": h, "low": low, "close": c}
    return [by_epoch[epoch] for epoch in sorted(by_epoch)]


def aggregate_m30(m5: list[dict[str, float]]) -> list[dict[str, float]]:
    """Aggregate only six complete, consecutive M5 candles into a closed M30 bar."""
    groups: dict[int, list[dict[str, float]]] = {}
    for bar in m5:
        start = int(bar["epoch"])
        groups.setdefault(start - start % M30_SECONDS, []).append(bar)
    out = []
    for epoch, rows in sorted(groups.items()):
        rows = sorted(rows, key=lambda item: int(item["epoch"]))
        if len(rows) != 6 or [int(row["epoch"]) for row in rows] != list(range(epoch, epoch + M30_SECONDS, M5_SECONDS)):
            continue
        out.append({
            "epoch": epoch,
            "open": float(rows[0]["open"]),
            "high": max(float(row["high"]) for row in rows),
            "low": min(float(row["low"]) for row in rows),
            "close": float(rows[-1]["close"]),
        })
    return out


def _ema(values: list[float], length: int) -> list[float | None]:
    result: list[float | None] = [None] * len(values)
    if len(values) < length:
        return result
    current = sum(values[:length]) / length
    result[length - 1] = current
    alpha = 2.0 / (length + 1.0)
    for index in range(length, len(values)):
        current = values[index] * alpha + current * (1.0 - alpha)
        result[index] = current
    return result


def m30_trend(m5: list[dict[str, float]], cfg: Config = DEFAULT_CONFIG) -> tuple[list[int], list[dict[str, Any]]]:
    """Return close-time trend timeline: +1 bullish, -1 bearish, 0 neutral/unready."""
    bars = aggregate_m30(m5)
    closes = [float(bar["close"]) for bar in bars]
    fast = _ema(closes, cfg.trend_fast_ema)
    slow = _ema(closes, cfg.trend_slow_ema)
    timeline: list[dict[str, Any]] = []
    for index, bar in enumerate(bars):
        direction = 0
        if fast[index] is not None and slow[index] is not None:
            if fast[index] > slow[index] and closes[index] > float(fast[index]):
                direction = 1
            elif fast[index] < slow[index] and closes[index] < float(fast[index]):
                direction = -1
        timeline.append({
            "known_at": int(bar["epoch"]) + M30_SECONDS,
            "direction": direction,
            "close": closes[index],
            "ema_fast": fast[index],
            "ema_slow": slow[index],
        })
    return [int(item["known_at"]) for item in timeline], timeline


def atr_series(bars: list[dict[str, float]], length: int = 14) -> list[float | None]:
    """SMA ATR using the current closed candle and preceding close only."""
    tr: list[float] = []
    for index, bar in enumerate(bars):
        high, low = float(bar["high"]), float(bar["low"])
        if index == 0:
            tr.append(high - low)
        else:
            prev_close = float(bars[index - 1]["close"])
            tr.append(max(high - low, abs(high - prev_close), abs(low - prev_close)))
    result: list[float | None] = [None] * len(bars)
    for index in range(length - 1, len(bars)):
        result[index] = sum(tr[index - length + 1:index + 1]) / length
    return result


def scan_setups(
    raw_m5: list[dict[str, Any]],
    symbol: str,
    display_name: str,
    tick_size: float,
    cfg: Config = DEFAULT_CONFIG,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Discover causal setup events, timestamped only when the IFVG close confirms."""
    bars = clean_bars(raw_m5)
    trend_times, trend_rows = m30_trend(bars, cfg)
    trend_values = [int(row["direction"]) for row in trend_rows]
    atr = atr_series(bars)
    diagnostics = {
        "m5_bars": len(bars), "trend_bull_bars": 0, "trend_bear_bars": 0,
        "trend_neutral_bars": 0, "sweeps": 0, "sweeps_with_fvg": 0,
        "sweeps_with_ifvg": 0, "fvg_zones_examined": 0,
        "trend_flip_expiries": 0, "stage_rows": [],
    }
    events: list[dict[str, Any]] = []
    sweep_index = cfg.sweep_lookback
    for index in range(len(bars)):
        close_time = int(bars[index]["epoch"]) + M5_SECONDS
        tpos = bisect_right(trend_times, close_time) - 1
        trend = trend_values[tpos] if tpos >= 0 else 0
        if trend == 1:
            diagnostics["trend_bull_bars"] += 1
        elif trend == -1:
            diagnostics["trend_bear_bars"] += 1
        else:
            diagnostics["trend_neutral_bars"] += 1
        if index < sweep_index or atr[index] is None or trend == 0:
            continue

        previous = bars[index - cfg.sweep_lookback:index]
        atr_now = float(atr[index])
        penetration = max(2.0 * max(float(tick_size), 0.0), cfg.sweep_min_atr * atr_now)
        direction = "buy" if trend == 1 else "sell"
        if direction == "buy":
            reference = min(float(item["low"]) for item in previous)
            swept = float(bars[index]["low"]) < reference - penetration and float(bars[index]["close"]) > reference
            extreme = float(bars[index]["low"])
            stop = extreme - max(cfg.stop_buffer_atr * atr_now, max(float(tick_size), 0.0))
        else:
            reference = max(float(item["high"]) for item in previous)
            swept = float(bars[index]["high"]) > reference + penetration and float(bars[index]["close"]) < reference
            extreme = float(bars[index]["high"])
            stop = extreme + max(cfg.stop_buffer_atr * atr_now, max(float(tick_size), 0.0))
        if not swept:
            continue

        diagnostics["sweeps"] += 1
        stage = {
            "sweep_epoch": int(bars[index]["epoch"]),
            "sweep_known_at": int(bars[index]["epoch"]) + M5_SECONDS,
            "fvg_epoch": None,
            "confirmation_epoch": None,
            "direction": direction,
        }
        final_index = min(len(bars) - 1, index + cfg.max_bars_sweep_to_confirmation)
        event = None
        saw_gap = False
        flipped = False
        # The gap must form after the sweep candle. A later, completed candle
        # must close through the far boundary to invert it.
        # Require all three FVG candles to print after the sweep is confirmed;
        # the sweep candle itself cannot be reused as the FVG's first candle.
        for gap_index in range(index + 3, final_index + 1):
            if atr[gap_index] is None:
                continue
            left, right = bars[gap_index - 2], bars[gap_index]
            if direction == "buy":
                gap_low, gap_high = float(right["high"]), float(left["low"])
                gap_is_opposing = gap_high > gap_low and gap_high - gap_low >= cfg.fvg_min_atr * float(atr[gap_index])
            else:
                gap_low, gap_high = float(left["high"]), float(right["low"])
                gap_is_opposing = gap_high > gap_low and gap_high - gap_low >= cfg.fvg_min_atr * float(atr[gap_index])
            if not gap_is_opposing:
                continue
            saw_gap = True
            if stage["fvg_epoch"] is None:
                stage["fvg_epoch"] = int(bars[gap_index]["epoch"])
            diagnostics["fvg_zones_examined"] += 1
            for confirm_index in range(gap_index + 1, final_index + 1):
                confirm_time = int(bars[confirm_index]["epoch"]) + M5_SECONDS
                confirmed_trend_pos = bisect_right(trend_times, confirm_time) - 1
                confirmed_trend = trend_values[confirmed_trend_pos] if confirmed_trend_pos >= 0 else 0
                if confirmed_trend != trend:
                    if confirmed_trend == -trend:
                        diagnostics["trend_flip_expiries"] += 1
                    break
                close = float(bars[confirm_index]["close"])
                inverted = close > gap_high if direction == "buy" else close < gap_low
                if not inverted:
                    continue
                diagnostics["sweeps_with_ifvg"] += 1
                stage["confirmation_epoch"] = int(bars[confirm_index]["epoch"]) + M5_SECONDS
                gap_mid = (gap_low + gap_high) / 2.0
                confirm_atr = float(atr[confirm_index] or atr_now)
                trigger_close = close
                tolerance = cfg.market_entry_tolerance_atr * confirm_atr
                event = {
                    "symbol": symbol,
                    "display_name": display_name,
                    "direction": direction,
                    "sweep_epoch": int(bars[index]["epoch"]),
                    "sweep_known_at": int(bars[index]["epoch"]) + M5_SECONDS,
                    "confirmation_epoch": int(bars[confirm_index]["epoch"]),
                    "alert_epoch": confirm_time,
                    "sweep_reference": reference,
                    "sweep_extreme": extreme,
                    "stop": stop,
                    "fvg_epoch": int(bars[gap_index]["epoch"]),
                    "fvg_low": gap_low,
                    "fvg_high": gap_high,
                    "midpoint": gap_mid,
                    "trigger_close": trigger_close,
                    "atr_at_confirmation": confirm_atr,
                    "market_entry_low": trigger_close - tolerance,
                    "market_entry_high": trigger_close + tolerance,
                    "conditions": [
                        "completed M30 close: EMA20 above EMA50 and close above EMA20" if direction == "buy" else "completed M30 close: EMA20 below EMA50 and close below EMA20",
                        f"closed M5 sweep below prior {cfg.sweep_lookback}-bar low; wick exceeded by at least max(2 ticks, {cfg.sweep_min_atr:.2f} ATR)" if direction == "buy" else f"closed M5 sweep above prior {cfg.sweep_lookback}-bar high; wick exceeded by at least max(2 ticks, {cfg.sweep_min_atr:.2f} ATR)",
                        "opposing M5 FVG formed after sweep and was inverted by a later closed M5 candle",
                    ],
                    "dedupe_key": f"{symbol}:{direction}:{int(bars[index]['epoch'])}:{int(bars[gap_index]['epoch'])}",
                    "bar_index": confirm_index,
                    "sweep_index": index,
                }
                flipped = True
                break
            if flipped:
                break
        if saw_gap:
            diagnostics["sweeps_with_fvg"] += 1
        diagnostics["stage_rows"].append(stage)
        if event:
            # One eligible alert per sweep. The first valid IFVG close wins.
            events.append(event)
    events.sort(key=lambda item: (int(item["alert_epoch"]), item["dedupe_key"]))
    # A single sweep that created several opposing gaps still contributes only
    # one alert; de-duplicate by the swept M5 candle, not by individual gap.
    unique: list[dict[str, Any]] = []
    seen_sweeps: set[tuple[str, int]] = set()
    for event in events:
        key = (str(event["symbol"]), int(event["sweep_epoch"]))
        if key in seen_sweeps:
            continue
        seen_sweeps.add(key)
        unique.append(event)
    return unique, diagnostics


def _hits(direction: int, bar: dict[str, float], stop: float, target: float) -> tuple[bool, bool]:
    if direction == 1:
        return float(bar["low"]) <= stop, float(bar["high"]) >= target
    return float(bar["high"]) >= stop, float(bar["low"]) <= target


def _tick_exit(
    direction: int,
    prices: list[float] | None,
    stop: float,
    target: float,
    fill_level: float | None = None,
) -> str | None:
    """Return first tick-resolved exit; None means no tick confirms either level."""
    if not prices:
        return None
    filled = fill_level is None
    for price in prices:
        if not filled:
            filled = price <= fill_level if direction == 1 else price >= fill_level
            if not filled:
                continue
        if direction == 1:
            if price <= stop:
                return "stop"
            if price >= target:
                return "target"
        else:
            if price >= stop:
                return "stop"
            if price <= target:
                return "target"
    return None


def simulate_event(
    event: dict[str, Any],
    bars: list[dict[str, float]],
    variant: str,
    spread_pct: float,
    tick_size: float,
    min_spread: float = 0.0,
    spread_multiplier: float = 1.0,
    slippage_ticks_per_side: float = 1.0,
    ticks_by_epoch: dict[int, list[float]] | None = None,
    cfg: Config = DEFAULT_CONFIG,
) -> dict[str, Any]:
    """Simulate market-next-open or IFVG-midpoint-retet entry with conservative exits."""
    ticks_by_epoch = ticks_by_epoch or {}
    direction = 1 if event["direction"] == "buy" else -1
    confirm_index = int(event["bar_index"])
    stop = float(event["stop"])
    entry_index: int | None = None
    entry_raw: float | None = None
    entry_level: float | None = None
    reason = "unfilled"
    ambig: set[int] = set()

    if variant == "market_next_open":
        entry_index = confirm_index + 1
        if entry_index >= len(bars):
            return {"status": "not_filled", "reason": "history_ends_before_next_open", "ambiguous_epochs": []}
        entry_raw = float(bars[entry_index]["open"])
        if abs(entry_raw - float(event["trigger_close"])) > cfg.market_entry_tolerance_atr * float(event["atr_at_confirmation"]):
            return {"status": "not_filled", "reason": "next_open_outside_entry_zone", "ambiguous_epochs": []}
        if direction * (entry_raw - stop) <= 0:
            return {"status": "not_filled", "reason": "next_open_at_or_beyond_invalidation", "ambiguous_epochs": []}
    elif variant == "midpoint_retest":
        entry_level = float(event["midpoint"])
        last_entry_index = min(len(bars) - 1, confirm_index + cfg.midpoint_retest_bars)
        for index in range(confirm_index + 1, last_entry_index + 1):
            bar = bars[index]
            open_price = float(bar["open"])
            if direction == 1:
                touched = open_price <= entry_level or float(bar["low"]) <= entry_level <= float(bar["high"])
                candidate = min(open_price, entry_level) if touched and open_price <= entry_level else entry_level
            else:
                touched = open_price >= entry_level or float(bar["low"]) <= entry_level <= float(bar["high"])
                candidate = max(open_price, entry_level) if touched and open_price >= entry_level else entry_level
            if not touched:
                continue
            if direction * (candidate - stop) <= 0:
                return {"status": "not_filled", "reason": "midpoint_gap_at_or_beyond_invalidation", "ambiguous_epochs": []}
            entry_index, entry_raw = index, candidate
            break
        if entry_index is None:
            return {"status": "not_filled", "reason": "midpoint_not_retested_before_expiry", "ambiguous_epochs": []}
    else:
        raise ValueError(f"Unknown entry variant: {variant}")

    assert entry_index is not None and entry_raw is not None
    reason = "filled_next_m5_open" if variant == "market_next_open" else "filled_ifvg_midpoint_retest"
    risk = abs(entry_raw - stop)
    if risk <= max(float(tick_size), 1e-12):
        return {"status": "not_filled", "reason": "risk_distance_too_small", "ambiguous_epochs": []}
    target = entry_raw + direction * cfg.target_r * risk
    exit_index = None
    exit_raw = None
    outcome = None
    ambiguous_resolution = None
    last_index = min(len(bars) - 1, entry_index + cfg.trade_expiry_bars - 1)

    for index in range(entry_index, last_index + 1):
        bar = bars[index]
        open_price = float(bar["open"])
        # An adverse gap through the stop gets the worse open, not the stop price.
        if (direction == 1 and open_price <= stop) or (direction == -1 and open_price >= stop):
            outcome, exit_index, exit_raw = "stop", index, open_price
            break
        stop_hit, target_hit = _hits(direction, bar, stop, target)
        if not stop_hit and not target_hit:
            continue
        epoch = int(bar["epoch"])
        entry_bar_with_limit = variant == "midpoint_retest" and index == entry_index
        if (stop_hit and target_hit) or entry_bar_with_limit:
            ambig.add(epoch)
            resolved = _tick_exit(direction, ticks_by_epoch.get(epoch), stop, target, entry_level if entry_bar_with_limit else None)
            if resolved:
                outcome = resolved
                ambiguous_resolution = "ticks"
                exit_index = index
                exit_raw = stop if resolved == "stop" else target
                break
            # No usable ticks: assume stop first if both exits trade. For a
            # limit-entry candle, never award a target that may have printed
            # before the entry; stop is the conservative result if touched.
            if stop_hit:
                outcome, exit_index, exit_raw = "stop", index, stop
                ambiguous_resolution = "stop_first_or_no_target"
                break
            if target_hit and not entry_bar_with_limit:
                outcome, exit_index, exit_raw = "target", index, target
                break
            if entry_bar_with_limit:
                continue
        elif stop_hit:
            outcome, exit_index, exit_raw = "stop", index, (open_price if (direction == 1 and open_price < stop) or (direction == -1 and open_price > stop) else stop)
            break
        elif target_hit:
            outcome, exit_index, exit_raw = "target", index, target
            break

    if outcome is None:
        exit_index = last_index
        exit_raw = float(bars[last_index]["close"])
        outcome = "time_expired"

    assert exit_index is not None and exit_raw is not None
    spread = max(max(0.0, float(min_spread)), max(0.0, float(entry_raw) * max(0.0, float(spread_pct)) / 100.0))
    spread *= max(0.0, float(spread_multiplier))
    slippage_round_turn = 2.0 * max(float(tick_size), 0.0) * max(0.0, float(slippage_ticks_per_side))
    gross_pnl = direction * (exit_raw - entry_raw)
    gross_r = gross_pnl / risk
    net_r = (gross_pnl - spread - slippage_round_turn) / risk
    return {
        "status": "closed",
        "reason": reason,
        "variant": variant,
        "alert_epoch": int(event["alert_epoch"]),
        "entry_epoch": int(bars[entry_index]["epoch"]),
        "exit_epoch": int(bars[exit_index]["epoch"]) + M5_SECONDS,
        "entry_price": entry_raw,
        "entry_level": entry_level,
        "stop": stop,
        "target": target,
        "exit_price": exit_raw,
        "outcome": outcome,
        "ambiguous_resolution": ambiguous_resolution,
        "risk_distance": risk,
        "spread_cost_price": spread,
        "slippage_cost_price": slippage_round_turn,
        "gross_r": gross_r,
        "net_r": net_r,
        "holding_bars": exit_index - entry_index + 1,
        "ambiguous_epochs": sorted(ambig),
    }


def entry_and_outcome(
    event: dict[str, Any],
    bars: list[dict[str, float]],
    variant: str,
    spread_pct: float,
    tick_size: float,
    min_spread: float = 0.0,
    spread_multiplier: float = 1.0,
    slippage_ticks_per_side: float = 1.0,
    ticks_by_epoch: dict[int, list[float]] | None = None,
    cfg: Config = DEFAULT_CONFIG,
) -> dict[str, Any]:
    return simulate_event(
        event, bars, variant, spread_pct, tick_size, min_spread,
        spread_multiplier, slippage_ticks_per_side, ticks_by_epoch, cfg,
    )


def make_alert_payload(event: dict[str, Any], variant: str, cfg: Config = DEFAULT_CONFIG) -> dict[str, Any]:
    """Reviewable candidate alert payload; it is never sent to subscribers."""
    if variant == "midpoint_retest":
        entry = {
            "type": "IFVG midpoint retest limit zone",
            "low": float(event["midpoint"]) - 0.10 * float(event["atr_at_confirmation"]),
            "high": float(event["midpoint"]) + 0.10 * float(event["atr_at_confirmation"]),
            "reference": float(event["midpoint"]),
            "expires_after_m5_bars": cfg.midpoint_retest_bars,
        }
        risk_reference = float(event["midpoint"])
    else:
        entry = {
            "type": "market after IFVG close; use first quote within the zone",
            "low": float(event["market_entry_low"]),
            "high": float(event["market_entry_high"]),
            "reference": float(event["trigger_close"]),
            "fill_rule": "next M5 open in backtest; live fill is the first executable quote after alert",
        }
        risk_reference = float(event["trigger_close"])
    direction = 1 if event["direction"] == "buy" else -1
    stop = float(event["stop"])
    risk = abs(risk_reference - stop)
    return {
        "symbol": event["symbol"],
        "display_name": event["display_name"],
        "direction": event["direction"],
        "entry": entry,
        "stop": stop,
        "target_1_5R_reference": risk_reference + direction * cfg.target_r * risk,
        "conditions": list(event["conditions"]),
        "alert_epoch": int(event["alert_epoch"]),
        "expires_after_m5_bars": cfg.trade_expiry_bars,
        "dedupe_key": event["dedupe_key"],
    }
