"""GOLDIE Institutional Intelligence foundation API.

Phase 1 exposes truthful system/source status and the initial event catalogue.
No economic forecasts are generated until validated observations and model history exist.
"""
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from fastapi import APIRouter

DB_PATH = os.getenv("GOLDIE_DB_PATH", "goldie_journal.sqlite3")
router = APIRouter(prefix="/api/v1/intelligence", tags=["Institutional Intelligence"])

EVENTS = [
    {"code":"CPI", "name":"Consumer Price Index", "category":"Inflation", "model_status":"not_started"},
    {"code":"PPI", "name":"Producer Price Index", "category":"Inflation", "model_status":"not_started"},
    {"code":"NFP", "name":"Nonfarm Payrolls", "category":"Employment", "model_status":"not_started"},
    {"code":"UNEMPLOYMENT", "name":"Unemployment Rate", "category":"Employment", "model_status":"not_started"},
    {"code":"WAGES", "name":"Average Hourly Earnings", "category":"Employment", "model_status":"not_started"},
    {"code":"PCE", "name":"Personal Consumption Expenditures", "category":"Inflation", "model_status":"not_started"},
    {"code":"GDP", "name":"Gross Domestic Product", "category":"Growth", "model_status":"not_started"},
    {"code":"RETAIL_SALES", "name":"Retail Sales", "category":"Consumption", "model_status":"not_started"},
    {"code":"FOMC", "name":"Federal Open Market Committee", "category":"Monetary Policy", "model_status":"not_started"},
]

SOURCES = [
    {"id":"bls", "name":"Bureau of Labor Statistics", "purpose":"CPI, PPI, payrolls, unemployment and wages", "website":"https://www.bls.gov/developers/", "credential_env":"GOLDIE_BLS_API_KEY", "key_required":False},
    {"id":"bea", "name":"Bureau of Economic Analysis", "purpose":"GDP, PCE, income and spending", "website":"https://apps.bea.gov/API/docs/", "credential_env":"GOLDIE_BEA_API_KEY", "key_required":True},
    {"id":"fred", "name":"FRED / ALFRED", "purpose":"Economic history, yields and data vintages", "website":"https://fred.stlouisfed.org/docs/api/fred/", "credential_env":"GOLDIE_FRED_API_KEY", "key_required":True},
    {"id":"eia", "name":"US Energy Information Administration", "purpose":"Energy and petroleum indicators", "website":"https://www.eia.gov/opendata/documentation.php", "credential_env":"GOLDIE_EIA_API_KEY", "key_required":True},
    {"id":"treasury", "name":"US Treasury Fiscal Data", "purpose":"Treasury and government financial data", "website":"https://fiscaldata.treasury.gov/api-documentation/", "credential_env":None, "key_required":False},
    {"id":"fed", "name":"Federal Reserve", "purpose":"FOMC statements, minutes and speeches", "website":"https://www.federalreserve.gov/", "credential_env":None, "key_required":False},
    {"id":"cftc", "name":"Commodity Futures Trading Commission", "purpose":"Commitments of Traders positioning reports", "website":"https://www.cftc.gov/MarketReports/CommitmentsofTraders/index.htm", "credential_env":None, "key_required":False},
]

def _connect():
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c

def initialize_intelligence_db():
    with _connect() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS intelligence_observations (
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
            UNIQUE(source_id, series_code, observation_period, vintage_date)
        )""")
        c.execute("""CREATE TABLE IF NOT EXISTS intelligence_forecasts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_code TEXT NOT NULL,
            target_period TEXT NOT NULL,
            model_version TEXT NOT NULL,
            forecast_value REAL,
            created_at TEXT NOT NULL,
            validation_status TEXT NOT NULL DEFAULT 'pending',
            evidence_json TEXT NOT NULL DEFAULT '[]'
        )""")
        c.execute("""CREATE TABLE IF NOT EXISTS intelligence_source_checks (
            source_id TEXT PRIMARY KEY,
            last_checked_at TEXT,
            last_success_at TEXT,
            status TEXT NOT NULL DEFAULT 'not_checked',
            detail TEXT
        )""")
        c.commit()

@router.get("/overview")
def intelligence_overview():
    with _connect() as c:
        observation_count = c.execute("SELECT COUNT(*) FROM intelligence_observations").fetchone()[0]
        forecast_count = c.execute("SELECT COUNT(*) FROM intelligence_forecasts").fetchone()[0]
        latest = c.execute("SELECT MAX(retrieved_at) FROM intelligence_observations").fetchone()[0]
    return {
        "product":"GOLDIE Institutional Intelligence",
        "phase":"foundation",
        "status":"connected",
        "market":"XAUUSD",
        "timezone":"Africa/Addis_Ababa",
        "observation_count":observation_count,
        "forecast_count":forecast_count,
        "latest_observation_retrieved_at":latest,
        "forecasting_status":"not_available_until_validated_models_are_deployed",
        "generated_at":datetime.now(timezone.utc).isoformat(),
    }

@router.get("/events")
def intelligence_events():
    return {"events":EVENTS, "count":len(EVENTS), "calendar_status":"not_connected", "note":"This is the initial event catalogue, not a live release calendar."}

@router.get("/sources")
def intelligence_sources():
    items=[]
    for source in SOURCES:
        env_name=source["credential_env"]
        configured=bool(os.getenv(env_name, "").strip()) if env_name else True
        items.append({
            "id":source["id"], "name":source["name"], "purpose":source["purpose"],
            "website":source["website"], "credential_required":source["key_required"],
            "credential_configured":configured,
            "status":"configuration_available" if configured else "credential_needed",
            "last_success_at":None,
            "note":"Configured does not mean a successful data sync; last-success timestamps are recorded only after a verified fetch."
        })
    return {"sources":items, "count":len(items)}

@router.get("/forecasts")
def intelligence_forecasts():
    with _connect() as c:
        rows=c.execute("SELECT event_code,target_period,model_version,forecast_value,created_at,validation_status,evidence_json FROM intelligence_forecasts ORDER BY created_at DESC LIMIT 50").fetchall()
    import json
    return {"forecasts":[{**dict(r),"evidence":json.loads(r["evidence_json"])} for r in rows], "count":len(rows), "note":"No forecast is published until a model passes validation."}
