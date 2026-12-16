# GOLDIE Institutional Intelligence — Data Engine Phase 1

## What is implemented
- Official BLS collector for headline CPI, PPI, total nonfarm payrolls, unemployment and average hourly earnings.
- Optional FRED/ALFRED collector for CPI, PPI, payrolls, unemployment, wages, PCE, GDP and retail sales history.
- SQLite persistence with source, series, observation period, value, unit, retrieval timestamp, vintage label and source URL.
- Idempotent observation upserts and a migration for the original Phase 1 database schema.
- Per-source last-check, last-success, status and diagnostic detail.
- Read-only observation endpoint: `GET /api/v1/intelligence/observations` (optional `event_code` and `limit`).
- Protected manual sync endpoint: `POST /api/v1/intelligence/sync`.
- Forecast generation remains disabled. A successful data fetch is not a forecast or a validated trading signal.

## Official data sources
- BLS Public Data API v1: no registration key required for its public limits; the collector requests ten years of monthly observations.
- FRED API: requires `GOLDIE_FRED_API_KEY`; the collector requests series observations with vintage output.
- BEA, Census, Federal Reserve releases, Treasury and CFTC remain listed research sources but are not yet active collectors in this release.

## Required Render environment variables
- `GOLDIE_DB_PATH` — persistent database path appropriate to the Render disk configuration.
- `GOLDIE_INTELLIGENCE_SYNC_KEY` — long random secret protecting manual sync.
- `GOLDIE_FRED_API_KEY` — required to enable FRED/ALFRED collector.
- `GOLDIE_BLS_API_KEY` — optional; public BLS API v1 is used without it.
- `GOLDIE_MT5_API_KEY` — existing MT5 integration secret; preserve its current value.

Never commit API keys or sync secrets to GitHub. Do not use the public API endpoint without HTTPS.

## Run a sync
1. Deploy the backend files (`main.py`, `intelligence.py`, `requirements.txt`) to the Render service root.
2. Add the environment variables above in Render and redeploy.
3. Open `/docs`, expand `POST /api/v1/intelligence/sync`, choose **Try it out**, and supply the `X-Goldie-Sync-Key` header value in the request header field if prompted by the API docs interface. Alternatively send an HTTPS POST with that header.
4. Check `GET /api/v1/intelligence/sources`, `GET /api/v1/intelligence/overview`, and `GET /api/v1/intelligence/observations`.

## Important limitations
- BLS data values are observations by reference period; the BLS endpoint does not provide the exact release timestamp in this response, so `published_at` remains null rather than being guessed.
- FRED realtime/vintage fields are preserved as returned; they are not interpreted as the original economic release timestamp.
- The current FRED request returns observations for the configured series and does not yet constitute a full ALFRED vintage reconstruction or a complete point-in-time research database.
- No live release calendar, BEA direct collector, Census direct collector, FOMC statement collector, CFTC positioning collector or EIA collector is included yet.
- Retail sales is currently mapped through the FRED series `RSAFS`.
- Source configuration is not treated as a successful sync. Only a successful fetch and persistence updates the source status.
- Forecast tables remain unused until the historical dataset is reviewed, point-in-time limitations are addressed, and out-of-sample model validation is completed.

## Existing features
The MT5 journal endpoints, root diagnostics, and existing Android app features are preserved. The Android UI's source labels now distinguish not checked, success, error and missing credentials.
