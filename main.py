
"""GOLDIE V3.2.4 Institutional Intelligence API.

Phase 2: Data safety and database reliability.
Adds protected database health checks and downloadable backups.
Existing MT5 journal and intelligence endpoints are preserved.
"""

import os
import sqlite3
import tempfile
import hmac

from contextlib import closing
from datetime import datetime, timezone
from starlette.background import BackgroundTask
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

from intelligence import (
    router as intelligence_router,
    initialize_intelligence_db,
)


VERSION = "3.2.4-phase2-data-safety"
DB_PATH = os.getenv("GOLDIE_DB_PATH", "goldie_journal.sqlite3")
API_KEY = os.getenv("GOLDIE_MT5_API_KEY", "")
BACKUP_KEY = os.getenv("GOLDIE_BACKUP_KEY", "")

app = FastAPI(
    title="GOLDIE Institutional Intelligence API",
    version=VERSION,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

app.include_router(intelligence_router)


class TradeEvent(BaseModel):
    event_id: str
    deal_ticket: str
    position_id: str
    symbol: str
    entry: str
    direction: str
    price: float
    volume: float
    profit: float = 0
    commission: float = 0
    swap: float = 0
    deal_time_msc: int
    sl_at_entry: float | None = None
    tp_at_entry: float | None = None
    initial_risk_usd: float | None = None


def connect():
    c = sqlite3.connect(
        DB_PATH,
        timeout=30,
    )
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("PRAGMA foreign_keys=ON")
    c.execute("PRAGMA synchronous=FULL")
    return c


def require_backup_key(provided_key: str):
    if not BACKUP_KEY:
        raise HTTPException(
            status_code=503,
            detail="Database protection key is not configured",
        )

    if not hmac.compare_digest(
        provided_key,
        BACKUP_KEY,
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid database protection key",
        )


@app.on_event("startup")
def startup():
    with closing(connect()) as c:
        c.execute("PRAGMA journal_mode=WAL")

        c.execute(
            '''CREATE TABLE IF NOT EXISTS mt5_events (
                event_id TEXT PRIMARY KEY,
                deal_ticket TEXT NOT NULL,
                position_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                entry TEXT NOT NULL,
                direction TEXT NOT NULL,
                price REAL NOT NULL,
                volume REAL NOT NULL,
                profit REAL NOT NULL,
                commission REAL NOT NULL,
                swap REAL NOT NULL,
                deal_time_msc INTEGER NOT NULL,
                sl_at_entry REAL,
                tp_at_entry REAL,
                initial_risk_usd REAL,
                received_at TEXT NOT NULL
            )'''
        )
        c.commit()

    initialize_intelligence_db()


@app.get("/", include_in_schema=False)
def root():
    return {
        "service": "GOLDIE Institutional Intelligence API",
        "status": "online",
        "version": VERSION,
        "health": "/health",
        "route_inventory": "/__routes",
        "api_docs": "/docs",
    }


@app.get("/health")
def health():
    return {
        "service": "GOLDIE Institutional Intelligence API",
        "status": "ok",
        "version": VERSION,
        "database": "initialized",
    }


@app.get("/__routes")
def route_inventory():
    return {
        "service": "GOLDIE Institutional Intelligence API",
        "version": VERSION,
        "routes": sorted({
            route.path
            for route in app.routes
            if hasattr(route, "path")
        }),
    }


@app.get("/admin/database-health")
def database_health(
    x_goldie_backup_key: str = Header(default=""),
):
    require_backup_key(x_goldie_backup_key)

    with closing(connect()) as c:
        integrity = c.execute(
            "PRAGMA integrity_check"
        ).fetchone()[0]

        journal_mode = c.execute(
            "PRAGMA journal_mode"
        ).fetchone()[0]

        tables = {
            row["name"]
            for row in c.execute(
                "SELECT name FROM sqlite_master "
                "WHERE type='table'"
            ).fetchall()
        }

        def count_table(name):
            if name not in tables:
                return 0

            return c.execute(
                f'SELECT COUNT(*) FROM "{name}"'
            ).fetchone()[0]

        return {
            "service": "GOLDIE Institutional Intelligence API",
            "version": VERSION,
            "database_integrity": integrity,
            "database_healthy": integrity == "ok",
            "journal_mode": journal_mode,
            "tables": {
                "mt5_events": count_table("mt5_events"),
                "intelligence_observations": count_table(
                    "intelligence_observations"
                ),
                "intelligence_forecasts": count_table(
                    "intelligence_forecasts"
                ),
                "intelligence_source_checks": count_table(
                    "intelligence_source_checks"
                ),
                "observation_revisions": count_table(
                    "intelligence_observation_revisions"
                ),
            },
            "checked_at": datetime.now(
                timezone.utc
            ).isoformat(),
        }


@app.get("/admin/backup")
def download_database_backup(
    x_goldie_backup_key: str = Header(default=""),
):
    require_backup_key(x_goldie_backup_key)

    backup_path = None

    try:
        fd, backup_path = tempfile.mkstemp(
            prefix="goldie-backup-",
            suffix=".sqlite3",
        )
        os.close(fd)

        with closing(connect()) as source:
            with closing(
                sqlite3.connect(backup_path)
            ) as destination:
                source.backup(destination)

        filename = (
            "GOLDIE-backup-"
            + datetime.now(timezone.utc).strftime(
                "%Y%m%d-%H%M%S"
            )
            + ".sqlite3"
        )

        return FileResponse(
            path=backup_path,
            media_type="application/octet-stream",
            filename=filename,
            background=BackgroundTask(
                os.remove,
                backup_path,
            ),
        )

    except Exception:
        if backup_path and os.path.exists(backup_path):
            os.remove(backup_path)

        raise HTTPException(
            status_code=500,
            detail="Database backup failed",
        )


@app.post("/mt5/event")
def receive_event(
    event: TradeEvent,
    x_goldie_key: str = Header(default=""),
):
    if not API_KEY or x_goldie_key != API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Invalid API key",
        )

    if not event.symbol.startswith("XAUUSD"):
        raise HTTPException(
            status_code=422,
            detail="Only XAUUSD symbols are accepted",
        )

    with closing(connect()) as c:
        cur = c.execute(
            '''INSERT OR IGNORE INTO mt5_events
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
            (
                event.event_id,
                event.deal_ticket,
                event.position_id,
                event.symbol,
                event.entry,
                event.direction,
                event.price,
                event.volume,
                event.profit,
                event.commission,
                event.swap,
                event.deal_time_msc,
                event.sl_at_entry,
                event.tp_at_entry,
                event.initial_risk_usd,
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        c.commit()

        return {
            "accepted": True,
            "duplicate": cur.rowcount == 0,
            "deal_ticket": event.deal_ticket,
        }


def classify_window(ts_msc: int):
    """Classify an event using New York wall time (DST-aware)
    and return Addis display time.
    """

    from zoneinfo import ZoneInfo

    dt = datetime.fromtimestamp(
        ts_msc / 1000,
        timezone.utc,
    )

    ny = dt.astimezone(
        ZoneInfo("America/New_York")
    )

    addis = dt.astimezone(
        ZoneInfo("Africa/Addis_Ababa")
    )

    minute = ny.hour * 60 + ny.minute

    windows = [
        ("Asian Killzone", 19 * 60, 22 * 60),
        ("London Open", 2 * 60, 5 * 60),
        ("New York AM", 7 * 60, 10 * 60),
        ("London Close", 10 * 60, 12 * 60),
        ("New York PM", 13 * 60, 16 * 60),
    ]

    sessions = [
        ("Asian Session", 18 * 60, 24 * 60),
        ("London Session", 60, 12 * 60),
        ("New York AM Session", 8 * 60, 12 * 60),
        ("New York PM Session", 13 * 60, 16 * 60 + 30),
    ]

    def match(items):
        for name, start, end in items:
            if start <= minute < end:
                return name
        return "Outside"

    return {
        "killzone": match(windows),
        "session": match(sessions),
        "addis_time": addis.isoformat(timespec="seconds"),
    }


@app.get("/api/journal")
def journal():
    """Aggregate MT5 deal events by position identifier.
    R is omitted when initial risk is unknown.
    """

    with closing(connect()) as c:
        rows = c.execute(
            '''SELECT * FROM mt5_events
            WHERE symbol LIKE "XAUUSD%"
            ORDER BY deal_time_msc ASC'''
        ).fetchall()

    grouped = {}

    for row in rows:
        e = dict(row)
        key = e["position_id"]

        t = grouped.setdefault(
            key,
            {
                "position_id": key,
                "symbol": e["symbol"],
                "direction": e["direction"],
                "events": [],
                "net_pnl": 0.0,
                "volume_in": 0.0,
                "volume_out": 0.0,
                "initial_risk_usd": None,
                "entry_time_msc": None,
                "close_time_msc": None,
                "status": "OPEN",
                "entry_price": None,
                "entry_sl": None,
                "entry_tp": None,
            },
        )

        t["events"].append(e)

        t["net_pnl"] += (
            float(e["profit"])
            + float(e["commission"])
            + float(e["swap"])
        )

        if e["entry"] == "IN":
            t["volume_in"] += float(e["volume"])

            if t["entry_time_msc"] is None:
                t["entry_time_msc"] = e["deal_time_msc"]
                t["entry_price"] = e["price"]
                t["entry_sl"] = e["sl_at_entry"]
                t["entry_tp"] = e["tp_at_entry"]
                t["initial_risk_usd"] = e["initial_risk_usd"]

        elif e["entry"] in ("OUT", "OUT_BY", "INOUT"):
            t["volume_out"] += float(e["volume"])
            t["close_time_msc"] = e["deal_time_msc"]

    trades = []

    for t in grouped.values():
        t["net_pnl"] = round(t["net_pnl"], 2)

        if (
            t["close_time_msc"] is not None
            and t["volume_out"] >= t["volume_in"] - 1e-8
        ):
            t["status"] = "CLOSED"

        risk = t["initial_risk_usd"]

        t["r_multiple"] = (
            round(t["net_pnl"] / risk, 2)
            if risk
            and risk > 0
            and t["status"] == "CLOSED"
            else None
        )

        stamp = (
            t["entry_time_msc"]
            or (
                t["events"][0]["deal_time_msc"]
                if t["events"]
                else 0
            )
        )

        t.update(
            classify_window(stamp)
            if stamp
            else {
                "killzone": "Unknown",
                "session": "Unknown",
                "addis_time": None,
            }
        )

        t["event_count"] = len(t["events"])
        t.pop("events", None)

        trades.append(t)

    trades.sort(
        key=lambda x: x["entry_time_msc"] or 0,
        reverse=True,
    )

    closed = [
        t for t in trades
        if t["status"] == "CLOSED"
    ]

    wins = [
        t for t in closed
        if t["net_pnl"] > 0
    ]

    known_r = [
        t["r_multiple"]
        for t in closed
        if t["r_multiple"] is not None
    ]

    return {
        "trades": trades[:200],
        "event_count": len(rows),
        "stats": {
            "closed_trades": len(closed),
            "net_pnl": round(
                sum(t["net_pnl"] for t in closed),
                2,
            ),
            "win_rate": (
                round(100 * len(wins) / len(closed), 1)
                if closed
                else None
            ),
            "average_r": (
                round(sum(known_r) / len(known_r), 2)
                if known_r
                else None
            ),
            "trades_with_known_r": len(known_r),
        },
        "note": (
            "R is shown only when original risk was captured "
            "at entry. Partial closes are grouped by MT5 position ID."
        ),
    }
@app.get("/admin/revision-self-test")
def revision_tracking_self_test(
    x_goldie_backup_key: str = Header(default=""),
):
    require_backup_key(x_goldie_backup_key)

    with closing(connect()) as c:
        try:
            c.execute("BEGIN IMMEDIATE")

            c.execute(
                """
                INSERT INTO intelligence_observations (
                    source_id, series_code, observation_period,
                    value, unit, published_at, retrieved_at,
                    vintage_date, source_url, event_code
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "__goldie_revision_self_test__",
                    "GOLDIE_REVISION_TEST",
                    "2099-12",
                    123.45,
                    "test-unit",
                    None,
                    datetime.now(timezone.utc).isoformat(),
                    None,
                    "internal-self-test",
                    "SELF_TEST",
                ),
            )

            test_id = c.execute(
                "SELECT last_insert_rowid()"
            ).fetchone()[0]

            c.execute(
                """
                UPDATE intelligence_observations
                SET value = ?
                WHERE id = ?
                """,
                (678.90, test_id),
            )

            revision = c.execute(
                """
                SELECT previous_value
                FROM intelligence_observation_revisions
                WHERE observation_id = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (test_id,),
            ).fetchone()

            passed = (
                revision is not None
                and float(revision["previous_value"]) == 123.45
            )

            return {
                "test": "live_revision_trigger",
                "status": "passed" if passed else "failed",
                "previous_value_captured": (
                    revision["previous_value"] if revision else None
                ),
                "production_observations_changed": False,
                "test_data": "rolled_back",
            }

        finally:
            c.rollback()
