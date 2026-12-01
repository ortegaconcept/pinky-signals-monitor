# Pinky Signals Modal monitor

This repository contains the Modal service for the Pinky Signals Deriv market monitor. It monitors every enabled instrument, records prices and market structure through the Pinky Signals API, and sends customer alerts only when the API confirms active paid access.

## Modal workspace

Use the `ortegaconcept` workspace and the `main` environment. The Modal app is named `pinky-signals-monitor` and reads the Modal Secret named `pinky-signals-monitor`.

Create that Secret in the Modal dashboard before running the Deriv probe. For the probe, set:

- `SIGNALS_API_BASE_URL=https://signals.pinky.ng`
- The monitor uses Deriv’s public market-data WebSocket and does not require a Deriv app ID or account token. `DERIV_APP_ID`, if present from an earlier setup, is ignored.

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
