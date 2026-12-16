
"""GOLDIE V3.2.4 Institutional Intelligence API.

Phase 1: Official BLS and FRED economic observations.
Phase 2: Data safety, observation validation and revision history.

No economic forecasts are generated until models are validated.
"""

import os
import json
import math
import re
import sqlite3
import urllib.parse
import urllib.request
import urllib.error

from datetime import datetime, timezone, date
from fastapi import APIRouter, Header, HTTPException


VERSION = "3.2.4-phase2-data-safety"

DB_PATH = os.getenv("GOLDIE_DB_PATH", "goldie_journal.sqlite3")

router = APIRouter(
    prefix="/api/v1/intelligence",
    tags=["Institutional Intelligence"]
)


EVENTS = [
    {"code": "CPI", "name": "Consumer Price Index", "category": "Inflation", "model_status": "not_started"},
    {"code": "PPI", "name": "Producer Price Index", "category": "Inflation", "model_status": "not_started"},
    {"code": "NFP", "name": "Nonfarm Payrolls", "category": "Employment", "model_status": "not_started"},
    {"code": "UNEMPLOYMENT", "name": "Unemployment Rate", "category": "Employment", "model_status": "not_started"},
    {"code": "WAGES", "name": "Average Hourly Earnings", "category": "Employment", "model_status": "not_started"},
    {"code": "PCE", "name": "Personal Consumption Expenditures", "category": "Inflation", "model_status": "not_started"},
    {"code": "GDP", "name": "Gross Domestic Product", "category": "Growth", "model_status": "not_started"},
    {"code": "RETAIL_SALES", "name": "Retail Sales", "category": "Consumption", "model_status": "not_started"},
    {"code": "FOMC", "name": "Federal Open Market Committee", "category": "Monetary Policy", "model_status": "not_started"},
]


SOURCES = [
    {
        "id": "bls",
        "name": "Bureau of Labor Statistics",
        "purpose": "CPI, PPI, payrolls, unemployment and wages",
        "website": "https://www.bls.gov/developers/",
        "credential_env": "GOLDIE_BLS_API_KEY",
        "key_required": False
    },
    {
        "id": "bea",
        "name": "Bureau of Economic Analysis",
        "purpose": "GDP, PCE, income and spending",
        "website": "https://apps.bea.gov/API/docs/",
        "credential_env": "GOLDIE_BEA_API_KEY",
        "key_required": True
    },
    {
        "id": "fred",
        "name": "FRED / ALFRED",
        "purpose": "Economic history, yields and data vintages",
        "website": "https://fred.stlouisfed.org/docs/api/fred/",
        "credential_env": "GOLDIE_FRED_API_KEY",
        "key_required": True
    },
    {
        "id": "eia",
        "name": "US Energy Information Administration",
        "purpose": "Energy and petroleum indicators",
        "website": "https://www.eia.gov/opendata/documentation.php",
        "credential_env": "GOLDIE_EIA_API_KEY",
        "key_required": True
    },
    {
        "id": "treasury",
        "name": "US Treasury Fiscal Data",
        "purpose": "Treasury and government financial data",
        "website": "https://fiscaldata.treasury.gov/api-documentation/",
        "credential_env": None,
        "key_required": False
    },
    {
        "id": "fed",
        "name": "Federal Reserve",
        "purpose": "FOMC statements, minutes and speeches",
        "website": "https://www.federalreserve.gov/",
        "credential_env": None,
        "key_required": False
    },
    {
        "id": "cftc",
        "name": "Commodity Futures Trading Commission",
        "purpose": "Commitments of Traders positioning reports",
        "website": "https://www.cftc.gov/MarketReports/CommitmentsofTraders/index.htm",
        "credential_env": None,
        "key_required": False
    }
]


BLS_SERIES = {
    "CUUR0000SA0": ("CPI", "index, 1982-84=100"),
    "WPUFD4": ("PPI", "index, 1982=100"),
    "CES0000000001": ("NFP", "thousands of persons"),
    "LNS14000000": ("UNEMPLOYMENT", "percent"),
    "CES0500000003": ("WAGES", "US dollars per hour"),
}


FRED_SERIES = {
    "CPIAUCSL": ("CPI", "index, 1982-84=100"),
    "PPIACO": ("PPI", "index, 1982=100"),
    "PAYEMS": ("NFP", "thousands of persons"),
    "UNRATE": ("UNEMPLOYMENT", "percent"),
    "CES0500000003": ("WAGES", "US dollars per hour"),
    "PCE": ("PCE", "billions of dollars"),
    "GDP": ("GDP", "billions of dollars"),
    "RSAFS": ("RETAIL_SALES", "millions of dollars"),
}


def _utc_now():
    return datetime.now(timezone.utc).isoformat()


def _connect():
    connection = sqlite3.connect(DB_PATH, timeout=30)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 30000")
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def _valid_observation_period(period):
    """Accept valid monthly YYYY-MM or daily YYYY-MM-DD periods."""

    if not isinstance(period, str):
        return False

    if re.fullmatch(r"\d{4}-\d{2}", period):
        try:
            datetime.strptime(period, "%Y-%m")
            return True
        except ValueError:
            return False

    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", period):
        try:
            date.fromisoformat(period)
            return True
        except ValueError:
            return False

    return False


def _http_json(url, method="GET", payload=None, headers=None, timeout=35):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None

    request_headers = {
        "Accept": "application/json",
        "User-Agent": "GOLDIE-Institutional-Intelligence/3.2.4"
    }

    if data is not None:
        request_headers["Content-Type"] = "application/json"

    if headers:
        request_headers.update(headers)

    request = urllib.request.Request(
        url,
        data=data,
        headers=request_headers,
        method=method
    )

    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            if response.status != 200:
                raise RuntimeError(f"HTTP {response.status}")

            return json.loads(response.read().decode("utf-8"))

    except urllib.error.HTTPError as exc:
        try:
            detail = exc.read().decode(
                "utf-8",
                errors="replace"
            )[:1000]
        except Exception:
            detail = str(exc)

        raise RuntimeError(
            f"HTTP {exc.code}: {detail}"
        ) from exc

    except urllib.error.URLError as exc:
        raise RuntimeError(
            f"Connection error: {exc.reason}"
        ) from exc

    except json.JSONDecodeError as exc:
        raise RuntimeError(
            "The data provider returned invalid JSON."
        ) from exc


def _save_observation(
    source_id,
    series_code,
    event_code,
    period,
    value,
    unit,
    published_at=None,
    vintage_date=None,
    source_url=None
):
    if value is None:
        return False

    if not _valid_observation_period(period):
        return False

    cleaned = str(value).strip().replace(",", "")

    missing_values = (
        "",
        ".",
        "-",
        "--",
        "(D)",
        "(Z)",
        "(NA)"
    )

    if cleaned in missing_values:
        return False

    try:
        numeric = float(cleaned)
    except (TypeError, ValueError):
        return False

    if not math.isfinite(numeric):
        return False

    with _connect() as connection:
        connection.execute(
            """
            INSERT INTO intelligence_observations (
                source_id,
                series_code,
                observation_period,
                value,
                unit,
                published_at,
                retrieved_at,
                vintage_date,
                source_url,
                event_code
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)

            ON CONFLICT(
                source_id,
                series_code,
                observation_period,
                COALESCE(vintage_date, '')
            )
            DO UPDATE SET
                value = excluded.value,
                unit = excluded.unit,
                published_at = excluded.published_at,
                retrieved_at = excluded.retrieved_at,
                source_url = excluded.source_url,
                event_code = excluded.event_code
            """,
            (
                source_id,
                series_code,
                period,
                numeric,
                unit,
                published_at,
                _utc_now(),
                vintage_date,
                source_url,
                event_code
            )
        )

    return True


def _record_source_check(source_id, status, detail):
    now = _utc_now()

    with _connect() as connection:
        connection.execute(
            """
            INSERT INTO intelligence_source_checks (
                source_id,
                last_checked_at,
                last_success_at,
                status,
                detail
            )
            VALUES (?, ?, ?, ?, ?)

            ON CONFLICT(source_id)
            DO UPDATE SET
                last_checked_at = excluded.last_checked_at,
                last_success_at = CASE
                    WHEN excluded.status = 'success'
                    THEN excluded.last_checked_at
                    ELSE intelligence_source_checks.last_success_at
                END,
                status = excluded.status,
                detail = excluded.detail
            """,
            (
                source_id,
                now,
                now if status == "success" else None,
                status,
                str(detail)[:500]
            )
        )


def _collect_bls(start_year, end_year):
    series_ids = list(BLS_SERIES)

    body = {
        "seriesid": series_ids,
        "startyear": str(start_year),
        "endyear": str(end_year)
    }

    key = os.getenv("GOLDIE_BLS_API_KEY", "").strip()

    if key:
        body["registrationkey"] = key

    payload = _http_json(
        "https://api.bls.gov/publicAPI/v1/timeseries/data/",
        method="POST",
        payload=body
    )

    if payload.get("status") != "REQUEST_SUCCEEDED":
        raise RuntimeError(
            "BLS returned: "
            + "; ".join(payload.get("message", []))
        )

    saved = 0

    for series in payload.get("Results", {}).get("series", []):
        series_id = series.get("seriesID")

        if series_id not in BLS_SERIES:
            continue

        event, unit = BLS_SERIES[series_id]

        for point in series.get("data", []):
            period_code = point.get("period", "")

            if not period_code.startswith("M"):
                continue

            if period_code == "M13":
                continue

            year = point.get("year")

            if not year:
                continue

            period = f"{year}-{period_code[1:]}"

            saved += int(
                _save_observation(
                    "bls",
                    series_id,
                    event,
                    period,
                    point.get("value"),
                    unit,
                    source_url=(
                        "https://api.bls.gov/publicAPI/v1/"
                        f"timeseries/data/{series_id}"
                    )
                )
            )

    if not saved:
        raise RuntimeError(
            "BLS request succeeded but returned no usable monthly observations."
        )

    return saved


def _collect_fred(start_date):
    key = os.getenv("GOLDIE_FRED_API_KEY", "").strip()

    if not key:
        raise RuntimeError(
            "GOLDIE_FRED_API_KEY is not configured."
        )

    saved = 0

    for series_id, (event, unit) in FRED_SERIES.items():

        query = urllib.parse.urlencode({
            "series_id": series_id,
            "api_key": key,
            "file_type": "json",
            "observation_start": start_date,
            "sort_order": "asc",
            "output_type": 1
        })

        url = (
            "https://api.stlouisfed.org/fred/series/observations?"
            + query
        )

        payload = _http_json(url)

        if "error_code" in payload:
            raise RuntimeError(
                "FRED API error: "
                + str(payload.get("error_message", payload["error_code"]))
            )

        for point in payload.get("observations", []):
            value = point.get("value")

            if value in (None, "", "."):
                continue

            saved += int(
                _save_observation(
                    "fred",
                    series_id,
                    event,
                    point.get("date"),
                    value,
                    unit,
                    vintage_date=point.get("realtime_start"),
                    source_url=(
                        "https://fred.stlouisfed.org/series/"
                        + series_id
                    )
                )
            )

    if not saved:
        raise RuntimeError(
            "FRED returned no usable observations."
        )

    return saved


def initialize_intelligence_db():
    with _connect() as connection:

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS intelligence_observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_id TEXT NOT NULL,
                series_code TEXT NOT NULL,
                observation_period TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT,
                published_at TEXT,
                retrieved_at TEXT NOT NULL,
                vintage_date TEXT,
                source_url TEXT,
                event_code TEXT
            )
            """
        )

        columns = {
            row[1]
            for row in connection.execute(
                "PRAGMA table_info(intelligence_observations)"
            ).fetchall()
        }

        if "event_code" not in columns:
            connection.execute(
                """
                ALTER TABLE intelligence_observations
                ADD COLUMN event_code TEXT
                """
            )

        connection.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS
            idx_intel_observation_identity
            ON intelligence_observations(
                source_id,
                series_code,
                observation_period,
                COALESCE(vintage_date, '')
            )
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS intelligence_observation_revisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                observation_id INTEGER NOT NULL,
                source_id TEXT NOT NULL,
                series_code TEXT NOT NULL,
                observation_period TEXT NOT NULL,
                previous_value REAL,
                previous_unit TEXT,
                previous_published_at TEXT,
                previous_retrieved_at TEXT,
                previous_vintage_date TEXT,
                changed_at TEXT NOT NULL
            )
            """
        )

        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS
            idx_intel_revision_observation
            ON intelligence_observation_revisions(observation_id)
            """
        )

        connection.execute(
            """
            CREATE TRIGGER IF NOT EXISTS
            trg_intel_observation_revision
            AFTER UPDATE ON intelligence_observations
            WHEN
                OLD.value IS NOT NEW.value
                OR OLD.unit IS NOT NEW.unit
                OR OLD.published_at IS NOT NEW.published_at
                OR OLD.vintage_date IS NOT NEW.vintage_date
            BEGIN
                INSERT INTO intelligence_observation_revisions (
                    observation_id,
                    source_id,
                    series_code,
                    observation_period,
                    previous_value,
                    previous_unit,
                    previous_published_at,
                    previous_retrieved_at,
                    previous_vintage_date,
                    changed_at
                )
                VALUES (
                    OLD.id,
                    OLD.source_id,
                    OLD.series_code,
                    OLD.observation_period,
                    OLD.value,
                    OLD.unit,
                    OLD.published_at,
                    OLD.retrieved_at,
                    OLD.vintage_date,
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS intelligence_forecasts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_code TEXT NOT NULL,
                target_period TEXT NOT NULL,
                model_version TEXT NOT NULL,
                forecast_value REAL,
                created_at TEXT NOT NULL,
                validation_status TEXT NOT NULL DEFAULT 'pending',
                evidence_json TEXT NOT NULL DEFAULT '[]'
            )
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS intelligence_source_checks (
                source_id TEXT PRIMARY KEY,
                last_checked_at TEXT,
                last_success_at TEXT,
                status TEXT NOT NULL DEFAULT 'not_checked',
                detail TEXT
            )
            """
        )

        connection.commit()


@router.post("/sync")
def sync_intelligence(
    x_goldie_sync_key: str = Header(default="")
):
    expected = os.getenv(
        "GOLDIE_INTELLIGENCE_SYNC_KEY",
        ""
    ).strip()

    if not expected or x_goldie_sync_key != expected:
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing intelligence sync key"
        )

    end_year = datetime.now(timezone.utc).year
    start_year = end_year - 9

    results = {}

    try:
        count = _collect_bls(start_year, end_year)

        results["bls"] = {
            "status": "success",
            "observations_saved": count
        }

        _record_source_check(
            "bls",
            "success",
            f"Saved {count} observations from {start_year}-{end_year}"
        )

    except Exception as exc:
        results["bls"] = {
            "status": "error",
            "detail": str(exc)[:500]
        }

        _record_source_check(
            "bls",
            "error",
            str(exc)
        )

    try:
        count = _collect_fred(
            f"{start_year}-01-01"
        )

        results["fred"] = {
            "status": "success",
            "observations_saved": count
        }

        _record_source_check(
            "fred",
            "success",
            f"Saved {count} observations from {start_year}-01-01"
        )

    except Exception as exc:
        state = (
            "credential_needed"
            if "not configured" in str(exc).lower()
            else "error"
        )

        results["fred"] = {
            "status": state,
            "detail": str(exc)[:500]
        }

        _record_source_check(
            "fred",
            state,
            str(exc)
        )

    return {
        "sync_completed_at": _utc_now(),
        "results": results,
        "note": (
            "Only successfully fetched and validated observations "
            "are stored. Forecasting remains disabled."
        )
    }


@router.get("/observations")
def intelligence_observations(
    event_code: str | None = None,
    limit: int = 100
):
    limit = max(1, min(limit, 500))

    with _connect() as connection:

        if event_code:
            rows = connection.execute(
                """
                SELECT
                    source_id,
                    series_code,
                    event_code,
                    observation_period,
                    value,
                    unit,
                    published_at,
                    retrieved_at,
                    vintage_date,
                    source_url
                FROM intelligence_observations
                WHERE event_code = ?
                ORDER BY observation_period DESC, retrieved_at DESC
                LIMIT ?
                """,
                (event_code.upper(), limit)
            ).fetchall()

        else:
            rows = connection.execute(
                """
                SELECT
                    source_id,
                    series_code,
                    event_code,
                    observation_period,
                    value,
                    unit,
                    published_at,
                    retrieved_at,
                    vintage_date,
                    source_url
                FROM intelligence_observations
                ORDER BY observation_period DESC, retrieved_at DESC
                LIMIT ?
                """,
                (limit,)
            ).fetchall()

    return {
        "observations": [dict(row) for row in rows],
        "count": len(rows)
    }


@router.get("/overview")
def intelligence_overview():

    with _connect() as connection:

        observation_count = connection.execute(
            "SELECT COUNT(*) FROM intelligence_observations"
        ).fetchone()[0]

        forecast_count = connection.execute(
            "SELECT COUNT(*) FROM intelligence_forecasts"
        ).fetchone()[0]

        latest = connection.execute(
            "SELECT MAX(retrieved_at) FROM intelligence_observations"
        ).fetchone()[0]

    return {
        "product": "GOLDIE Institutional Intelligence",
        "phase": "data_safety_phase_2",
        "status": "connected",
        "market": "XAUUSD",
        "timezone": "Africa/Addis_Ababa",
        "observation_count": observation_count,
        "forecast_count": forecast_count,
        "latest_observation_retrieved_at": latest,
        "forecasting_status": (
            "not_available_until_validated_models_are_deployed"
        ),
        "generated_at": datetime.now(timezone.utc).isoformat()
    }


@router.get("/quality")
def intelligence_quality():

    with _connect() as connection:
        total = connection.execute(
            "SELECT COUNT(*) FROM intelligence_observations"
        ).fetchone()[0]

        missing_published = connection.execute(
            """
            SELECT COUNT(*) FROM intelligence_observations
            WHERE published_at IS NULL OR published_at = ''
            """
        ).fetchone()[0]

        missing_vintage = connection.execute(
            """
            SELECT COUNT(*) FROM intelligence_observations
            WHERE vintage_date IS NULL OR vintage_date = ''
            """
        ).fetchone()[0]

        invalid_values = connection.execute(
            """
            SELECT COUNT(*) FROM intelligence_observations
            WHERE value IS NULL
               OR typeof(value) NOT IN ('integer', 'real')
               OR value > 1.7976931348623157e308
               OR value < -1.7976931348623157e308
            """
        ).fetchone()[0]

        revisions = connection.execute(
            "SELECT COUNT(*) FROM intelligence_observation_revisions"
        ).fetchone()[0]

        periods = connection.execute(
            "SELECT observation_period FROM intelligence_observations"
        ).fetchall()

    invalid_periods = sum(
        1 for row in periods
        if not _valid_observation_period(row["observation_period"])
    )

    return {
        "phase": "data_safety_phase_2",
        "status": "checked",
        "observation_count": total,
        "missing_published_at": missing_published,
        "missing_vintage_date": missing_vintage,
        "invalid_values": invalid_values,
        "invalid_periods": invalid_periods,
        "revision_count": revisions,
        "note": (
            "Missing publication dates are reported as unknown, "
            "not estimated."
        )
    }


@router.get("/revisions")
def intelligence_revisions(
    series_code: str | None = None,
    limit: int = 100
):
    limit = max(1, min(limit, 500))

    with _connect() as connection:

        if series_code:
            rows = connection.execute(
                """
                SELECT *
                FROM intelligence_observation_revisions
                WHERE series_code = ?
                ORDER BY changed_at DESC
                LIMIT ?
                """,
                (series_code.upper(), limit)
            ).fetchall()

        else:
            rows = connection.execute(
                """
                SELECT *
                FROM intelligence_observation_revisions
                ORDER BY changed_at DESC
                LIMIT ?
                """,
                (limit,)
            ).fetchall()

    return {
        "revisions": [dict(row) for row in rows],
        "count": len(rows)
    }


@router.get("/events")
def intelligence_events():
    return {
        "events": EVENTS,
        "count": len(EVENTS),
        "calendar_status": "not_connected",
        "note": (
            "This is the initial event catalogue, "
            "not a live release calendar."
        )
    }


@router.get("/sources")
def intelligence_sources():

    items = []

    with _connect() as connection:
        checks = {
            row["source_id"]: dict(row)
            for row in connection.execute(
                "SELECT * FROM intelligence_source_checks"
            ).fetchall()
        }

    for source in SOURCES:

        env_name = source["credential_env"]

        configured = (
            bool(os.getenv(env_name, "").strip())
            if env_name
            else True
        )

        check = checks.get(source["id"], {})

        status = check.get("status") or (
            "credential_needed"
            if source["key_required"] and not configured
            else "not_checked"
        )

        items.append({
            "id": source["id"],
            "name": source["name"],
            "purpose": source["purpose"],
            "website": source["website"],
            "credential_required": source["key_required"],
            "credential_configured": configured,
            "status": status,
            "last_checked_at": check.get("last_checked_at"),
            "last_success_at": check.get("last_success_at"),
            "detail": check.get("detail"),
            "note": (
                "A source is marked successful only after "
                "a real fetch and validated persistence."
            )
        })

    return {
        "sources": items,
        "count": len(items)
    }


@router.get("/forecasts")
def intelligence_forecasts():

    with _connect() as connection:
        rows = connection.execute(
            """
            SELECT
                event_code,
                target_period,
                model_version,
                forecast_value,
                created_at,
                validation_status,
                evidence_json
            FROM intelligence_forecasts
            ORDER BY created_at DESC
            LIMIT 50
            """
        ).fetchall()

    return {
        "forecasts": [
            {
                **dict(row),
                "evidence": json.loads(row["evidence_json"])
            }
            for row in rows
        ],
        "count": len(rows),
        "note": (
            "No forecast is published until a model passes validation."
        )
    }
