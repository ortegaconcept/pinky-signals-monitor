# Pinky Signals Modal monitor

This repository contains the Modal service for the Pinky Signals Deriv market monitor. It monitors every enabled instrument, records prices and market structure through the Pinky Signals PHP API controller (`/api.php`), and sends a single setup notification per confirmed structure only when the API confirms fresh data and active access. The monitor calls the controller directly because the shared host has returned web-server 405/HTML responses for some POST requests sent through the homepage front controller.

## Confirmed setup flow

The monitor requires fresh Deriv ticks and non-neutral swing structure. It defines a buyer point of interest from the confirmed major low and a seller point of interest from the confirmed major high, then checks the zone for completed-candle reversal evidence. The evidence rules recognize hammer/shooting-star shapes, bullish/bearish engulfing candles, morning/evening stars, inside-bar breaks, liquidity sweeps with reclaim, equal-fractal liquidity pools (double-bottom/top proxies), and a displacement-backed opposing-candle order-block proxy. A later completed candle must close through the reaction trigger, and at least two independent evidence groups must agree, before one setup is sent for that structure.

Setups include a POI entry area, invalidation level, two targets, timeframe, and a 0–10 confluence score. The score counts rule confluence; it is not a calibrated probability or a claim of win rate. “Order blocks” and liquidity pools are inferred from OHLC candles because the Deriv tick/candle feed does not expose hidden orders or a live order book. Stale data, neutral structure, unconfirmed reactions, and levels without adequate target room do not produce notifications.

## Modal workspace

Use the `ortegaconcept` workspace and the `main` environment. The Modal app is named `pinky-signals-monitor` and reads the Modal Secret named `pinky-signals-monitor`.

Create that Secret in the Modal dashboard before running the Deriv probe. For the probe, set:

- `SIGNALS_API_BASE_URL=https://signals.pinky.ng`
- `DERIV_APP_ID=1089` for the first connectivity check, or use the registered Deriv app ID

The Deriv-only probe does not call the Pinky Signals API, so it does not need `WORKER_TOKEN`.

## GitHub Actions deployment

In this repository, add these GitHub Actions repository secrets:

- `MODAL_TOKEN_ID`
- `MODAL_TOKEN_SECRET`

The manual workflow at **Actions → Pinky Signals Modal → Run workflow** offers:

- `deriv_probe`: checks Deriv symbol availability, historical candles, and live ticks. It does not deploy or start the scheduled monitor.
- `deploy_monitor`: deploys the scheduled monitor, then starts its first run immediately.

Only run `deploy_monitor` after the cPanel API is installed and the Modal Secret contains the matching `WORKER_TOKEN`. The same worker token must be in the app's private configuration outside the public web root and in the Modal Secret. Never commit it to GitHub or paste it into chat.

For Android push alerts, generate a VAPID pair with `modal/generate_vapid.py`. Store `VAPID_PRIVATE_KEY` only in the Modal Secret and enter the corresponding public key in Pinky Signals admin settings. Email alerts do not require VAPID.

## Source layout

- `modal/monitor.py` — shared Deriv WebSocket monitor, market structure analysis, heartbeat updates, and notifications
- `modal/requirements.txt` — Python dependencies
- `modal/generate_vapid.py` — creates the web-push key pair
- `.github/workflows/modal-monitor.yml` — manual Deriv probe and deployment workflow
