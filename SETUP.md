# Render Collector v2 — Basic Data Collector

Asinlyst Render Basic Collector v2. Basic-only fields (asin, marketplace, title, listPrice, offerPrice, bsr, boughtPastMonth, rating, reviewCount, category, stockStatus). No sellerCount / brand / manufacturer. No 999 sentinel. No queue claim.

## What it does

1. Reads Amazon discovery/bestseller pages for the assigned market
2. Extracts basic product fields from each /dp/ page visited
3. Batches up to 50 ASINs and POSTs to Edge `/worker-ingest` with `sourceChannel: render_basic`
4. Heartbeats every 5 min for admin monitoring

## Deploy to Render (free tier)

1. Create new **Web Service** on Render, connect this repo
2. Root Directory: `Render Collector/v2`
3. Build Command: (none needed)
4. Start Command: `node worker.mjs`
5. Instance type: Free
6. Region: Ohio / Frankfurt / Singapore (match target Amazon market for latency)

## Environment Variables (Render Dashboard → Environment)

| Env var | Required | Example | Meaning |
|---|---|---|---|
| `WORKER_MARKET` | Recommended | `US`, `UK`, `DE`, `FR`, `JP`, `CA`, `MX` | Pins this worker to one market. Overrides auto-ration. |
| `WORKER_SLOT` | Optional | `0` to `19` | 0-based worker index. Used for auto market ration when WORKER_MARKET is empty. |
| `WORKER_NAME` | Optional | `rnr-us-01` | Friendly ID in admin dashboard (`rnr-` prefix is enforced for the Render lane; a missing prefix is added automatically). |
| `PAUSE_WORKER` | Optional | `1` = paused, unset = active | Static pause switch (worker sleeps 60s and re-checks). |
| `PAUSE_WORKER_UNTIL` | Optional | `1766500000000` (epoch ms) | Timed pause; worker resumes automatically after this moment. |
| `WORKER_SECRET` | Required for Edge | per-worker secret | HMAC secret from `scripts/manage-worker-tokens.mjs` (`X-Worker-Id`, `X-Timestamp`, `X-Signature`). |
| `THROTTLE_MS` | Optional | `20000` | Overrides default delay between fetches (ms). |
| `DRY_RUN` | Optional | `1` | Parse but do not POST (testing). |
| `COLLECT_ONLY` | Optional | `1` | Product-page only mode (no discovery). |

## Market Ration Logic (20 workers)

Auto-ration when `WORKER_MARKET` is empty:

- 20 or more workers: first 10 = US, next 4 = UK, remaining 5 spread over DE, FR, JP, CA, MX
- Fewer than 20: first 5 = US, rest round-robin over UK, DE, FR, JP, CA, MX
- Explicit `WORKER_MARKET` env always wins

## Data flow

```
Render worker → POST /worker-ingest (sourceChannel: render_basic, trust: low)
             → Edge validates → R2 write (catalog + history)
             → No D1 catalog write (skipD1Catalog: true)
             → No queue claim ever
```

Same ASIN in multiple marketplaces: each marketplace row is stored separately (marketplace is part of the merge key). Review, rating, BSR, price are marketplace-specific and never cross markets.

## Monitoring

- `/health` endpoint shows status, collected count, captchas, pause deadline, last error
- Heartbeat every 5 min to Edge `/worker-ingest` (kind: `heartbeat`, `sourceChannel: render_basic`, status running/paused, marketplace, collected, captchas, runId, lastError)
- Remote pause from admin dashboard: `POST /api/admin/console` `{ "action": "pause_worker", "worker_id": "...", "minutes": 60 }` (clamped 5-480) or `resume_worker`. Stored in `app_settings` key `worker_controls`; paused workers poll `stale-queue?workerId=...&controls=1` every 60s and resume themselves when the deadline passes or on `resume_worker`.
- Static pause: `PAUSE_WORKER=1` or `PAUSE_WORKER_UNTIL` (epoch ms) in Render Dashboard.

## Git-URL deploy on Render

Public deploy mirror: `https://github.com/Asinlyst/asinlyst-render-worker` (branch `main`, only `Render Collector/v2` files, no secrets). Sync it after changing v2: `node scripts/render-mirror.mjs`. No GitHub connection is needed on any Render account because the mirror is public.

1. Render Dashboard -> New -> Web Service -> **Public Git repository**: `https://github.com/Asinlyst/asinlyst-render-worker` (manual URL deploy; for one command per account use `node scripts/render-deploy.mjs provision us01` with `RENDER_API_KEY` in `.env.render`).
2. Root Directory: empty (repo root)
3. Build Command: `npm install` (no dependencies today; safe if added later)
4. Start Command: `node worker.mjs`
5. Instance Type: Free
6. Env: `WORKER_MARKET`, `WORKER_SLOT`, `WORKER_NAME`, `WORKER_SECRET` (`provision` creates the R2 token and sets it automatically), optional `PAUSE_WORKER_UNTIL`.
7. After deploy, check `https://<service>.onrender.com/health` and the admin dashboard Active workers table for the heartbeat.
8. Rollout one account at a time: verify golden-set accuracy and captcha count before creating the next Render service.

## Accuracy check

Golden set of 30 to 50 known ASINs per market (US, UK first). Compare worker output against known-good data from PC worker and extension. Target: price ≥ 98%, BSR ≥ 98%, stock ≥ 95%. Threshold fail → auto-pause + admin alert.

## Version history

- v1: baseline copy of catalog-sync-render v4.1.30 (pc_worker channel, no market pin)
- v2: render_basic channel, market pin via WORKER_MARKET/WORKER_SLOT, batch size 50, strip sellerCount/brand/manufacturer, honest stock model
