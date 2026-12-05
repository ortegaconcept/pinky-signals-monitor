# MAX SCRIPT candidate validation

## Scope and source fidelity

TradingView's public listing for [MAX SCRIPT](https://www.tradingview.com/script/PcYAVBGX-MAX-SCRIPT/) describes liquidity sweeps, IFVGs, and a midpoint line. It also carries the author's 80% win-rate and £350,000-in-three-months claim. That is an unverified author claim, not a Pinky result. The Pine source could not be retrieved for this validation: the live publication was unavailable in the user's browser, while the indexed TradingView page only exposes the short description. Therefore the author's exact sweep tests, IFVG construction, midpoint plotting, pivot confirmation, and repainting behavior remain unverified.

Everything below is a separate Pinky research candidate. It does not copy or claim fidelity to MAX SCRIPT and is not imported by `monitor.py`.

## Candidate rules fixed before evaluation

1. **M30 direction:** aggregate six consecutive, completed M5 candles into a completed M30 candle. A buy regime requires EMA20 > EMA50 and the M30 close > EMA20. A sell regime is the inverse. Otherwise the M5 setup scan is neutral. No developing M30 candle is read.
2. **M5 sweep against that direction:** inspect only the prior 12 completed M5 candles. In a buy regime, the current completed candle's low must breach the prior 12-bar low by at least `max(2 × pip_size, 0.05 × ATR14)` and close back above that low. In a sell regime, require the mirrored high sweep and close back below.
3. **Opposing FVG:** after the sweep, require three later completed M5 candles to create an opposing three-candle fair-value gap at least 0.10 × ATR14 wide. The sweep candle is not reused as an FVG candle.
4. **IFVG confirmation:** a still later completed M5 candle must close through the far edge of that opposing gap in the M30 trend direction. The alert timestamp is that candle's close time; there are no pivot markers plotted backward in time.
5. **Entry variants:** compare (a) alert on the IFVG close, simulated at the next M5 open only when that open is within ±0.25 ATR14 of the confirmation close, and (b) an IFVG-midpoint retest limit that expires after six M5 bars. The retest candle is tick-resolved when possible; otherwise a stop-first/no-target fallback is used where fill and exit ordering is ambiguous.
6. **Risk and expiry:** stop beyond the sweep wick by `max(0.10 × ATR14 at the sweep, one pip_size)`. Target is 1.5R from simulated fill. Close after 12 M5 bars if neither stop nor target is reached. One active setup per symbol; one alert per sweep candle; a subsequent event is suppressed until the prior trade/entry window expires.
7. **Alert record:** dry-run output includes side, entry zone/reference, stop, 1.5R target reference, M30 trend, swept level, FVG bounds/midpoint, and the closed-candle conditions. No signal API, subscriber push, email, or live engine write is called.

These rules are Pinky's additions, not rules verified from the unavailable MAX Pine source. This first pass fixes the parameters before looking at the later evaluation window; no parameter optimization is applied to that holdout.

## Backtest design and limits

- The runner requests 59 days of M5 candles and uses the first 2 days for warmup, then 42 development days and the remaining 15 days as a later holdout. It uses Deriv's unauthenticated `active_symbols` and `ticks_history` endpoints and stays below the documented 60-day old-history rate-limit boundary.
- Current instrument settings come from Pinky's authenticated `worker_manifest`. If that endpoint is unavailable, the runner falls back to the complete 25-symbol catalogue recorded in the 2 December project handover and labels it as historical. A fallback is not evidence that today's private catalogue is the same.
- A valid public Deriv spread-table row is required before net results are reported for a symbol. Baseline cost is the greater of the table's minimum spread and target-spread percentage at entry, plus one `pip_size` of slippage on each side. No commission or swap is assumed. A stress pass doubles the spread proxy and uses two ticks of slippage per side. These are cost proxies, not historical bid/ask observations.
- When M5 OHLC touches both stop and target, the runner fetches ticks for that bar and uses first-touch order. If ticks are unavailable, it records a conservative stop-first outcome. Tick data is requested only for ambiguous bars.
- Symbol rows with under 95% of expected M5 candles are excluded from group rollups and marked unreliable. Missing spread rows withhold net results rather than substitute estimated costs.
- The report compares per-symbol Step and Volatility results, the full watchlist cadence, development versus holdout, market versus midpoint entry, stage funnel counts, zero-alert days, longest gaps, costs, and drawdown. Dry-run alert examples are emitted separately as JSONL.

## Run

Use **Actions → MAX SCRIPT candidate validation → Run workflow**. The workflow is manual only, does not deploy `monitor.py`, and does not send customer notifications. It writes `report.json`, `symbol-results.csv`, and `dry-run-alerts.jsonl` to an artifact named `max-script-validation`.

## Live service status at the time this candidate was prepared

The live monitor remains a separate Modal app, `pinky-signals-monitor`, and continues to use the existing deployed monitor version. The repository's main workflow only deploys it when the explicit `deploy_monitor` or `configure_vapid` task is selected. Current Modal logs reviewed for this work showed API calls returning nginx HTTP 405 for POSTs and HTML instead of JSON for GETs including `worker_manifest`; a direct unauthenticated request to the API path returned a security-check HTML page. Do not switch the live engine or call it healthy until those API requests return expected JSON and heartbeats are again confirmed.
