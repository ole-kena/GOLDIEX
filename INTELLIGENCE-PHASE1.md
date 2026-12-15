# GOLDIE Institutional Intelligence — Phase 1 Foundation

## Included
- Read-only API endpoints under `/api/v1/intelligence`.
- Initial nine-event catalogue: CPI, PPI, NFP, unemployment, wages, PCE, GDP, retail sales and FOMC.
- SQLite tables for economic observations, forecasts and source checks.
- Source configuration visibility for BLS, BEA, FRED/ALFRED, EIA, Treasury, Federal Reserve and CFTC.
- Android Intelligence tab with configurable HTTPS backend URL.

## Run the existing FastAPI backend
```bash
cd backend
python -m venv .venv
# Activate the virtual environment, then:
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

## Endpoints
- `GET /health`
- `GET /api/v1/intelligence/overview`
- `GET /api/v1/intelligence/events`
- `GET /api/v1/intelligence/sources`
- `GET /api/v1/intelligence/forecasts`

## Important limitations
This is the integration foundation, not a live forecasting release. The event catalogue is not a live economic calendar. Source configuration status does not prove a successful fetch. No collectors are represented as live until an actual fetch, validation and timestamped persistence are implemented. Forecast tables are empty until validated models are deployed. The Android app requires a publicly reachable HTTPS backend URL to connect. Do not expose the backend over plain HTTP on the public internet.

## Existing features
The original MT5 journal endpoints and notification implementation are retained. The original root web UI and Android packaged web UI are synchronized.
