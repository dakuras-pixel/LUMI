from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Query
from pydantic import BaseModel

TOKEN = os.environ.get("MOTHER_CLOUD_TOKEN", "")
DB_PATH = Path(os.environ.get("MOTHER_CLOUD_DB", "/data/mother-cloud.db"))
MAX_EVENT_BYTES = int(os.environ.get("MOTHER_CLOUD_MAX_BYTES", "5000000"))

app = FastAPI(title="Project LUMI Mother Cloud Bridge", version="0.8.7")


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def auth(authorization: str | None):
    if not TOKEN:
        raise HTTPException(503, "MOTHER_CLOUD_TOKEN is not configured.")
    if authorization != f"Bearer {TOKEN}":
        raise HTTPException(401, "Unauthorized")


def conn():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH)
    c.execute("""CREATE TABLE IF NOT EXISTS events(
        revision INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT UNIQUE NOT NULL,
        event_type TEXT NOT NULL,
        source TEXT NOT NULL,
        created_at TEXT NOT NULL,
        payload TEXT NOT NULL
    )""")
    c.commit()
    return c


class Event(BaseModel):
    event_id: str
    event_type: str
    source: str
    created_at: str
    reason: str = "state_change"
    state: dict


@app.get("/health")
def health():
    return {"status": "ok", "service": "mother-cloud-bridge", "version": "0.8.7"}


@app.post("/v1/events")
def post_event(event: Event, authorization: str | None = Header(default=None)):
    auth(authorization)
    payload = event.model_dump_json()
    if len(payload.encode("utf-8")) > MAX_EVENT_BYTES:
        raise HTTPException(413, "Event too large")

    with conn() as c:
        existing = c.execute(
            "SELECT revision FROM events WHERE event_id=?", (event.event_id,)
        ).fetchone()
        if existing:
            return {"status": "ok", "revision": existing[0], "deduplicated": True}

        cur = c.execute(
            """INSERT INTO events(event_id,event_type,source,created_at,payload)
               VALUES(?,?,?,?,?)""",
            (event.event_id, event.event_type, event.source, event.created_at, payload),
        )
        c.commit()
        revision = cur.lastrowid
    return {"status": "ok", "revision": revision, "deduplicated": False}


@app.get("/v1/events")
def get_events(
    after_revision: int = Query(default=0, ge=0),
    authorization: str | None = Header(default=None),
):
    auth(authorization)
    with conn() as c:
        rows = c.execute(
            """SELECT revision,payload FROM events
               WHERE revision>? ORDER BY revision ASC LIMIT 100""",
            (after_revision,),
        ).fetchall()
    return {
        "status": "ok",
        "events": [
            {"revision": revision, "event": json.loads(payload)}
            for revision, payload in rows
        ],
    }


@app.get("/v1/mother/latest")
def latest(authorization: str | None = Header(default=None)):
    auth(authorization)
    with conn() as c:
        row = c.execute(
            """SELECT revision,payload FROM events
               WHERE event_type='mother_state'
               ORDER BY revision DESC LIMIT 1"""
        ).fetchone()
    if not row:
        return {"status": "empty", "revision": 0}
    revision, payload = row
    event = json.loads(payload)
    return {
        "status": "ok",
        "revision": revision,
        "updated_at": event["created_at"],
        "event_id": event["event_id"],
        "state": event["state"],
    }
