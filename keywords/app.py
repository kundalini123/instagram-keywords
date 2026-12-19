"""One-account Instagram keyword replies, with durable ingress and outbox."""

from __future__ import annotations

import logging
import os
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

PREFIX = "/api/instagram-keywords"
log = logging.getLogger("instagram_keywords")


@dataclass(frozen=True)
class Settings:
    token: str
    app_secret: str
    verify_token: str
    account_id: str
    version: str = "v27.0"
    db_path: str = "/data/keywords.db"
    enabled: bool = True
    history: bool = False

    @classmethod
    def from_env(cls, role):
        import re

        def value(key):
            return os.getenv("INSTAGRAM_" + key, "").strip()

        def required(key):
            v = value(key)
            if not v or not v.isascii() or any(ch.isspace() for ch in v):
                raise RuntimeError(f"Missing or invalid INSTAGRAM_{key}")
            return v

        account = required("ACCOUNT_ID")
        version = value("GRAPH_VERSION") or "v27.0"
        if not re.fullmatch(r"[1-9][0-9]{0,29}", account):
            raise RuntimeError("INSTAGRAM_ACCOUNT_ID must be numeric")
        if not re.fullmatch(r"v[0-9]+[.][0-9]+", version):
            raise RuntimeError("Invalid INSTAGRAM_GRAPH_VERSION")
        if role == "ingress":
            verify = required("VERIFY_TOKEN")
            if not re.fullmatch(r"[A-Za-z0-9_-]{16,64}", verify):
                raise RuntimeError(
                    "Use 16–64 letters, digits, hyphens or underscores for INSTAGRAM_VERIFY_TOKEN"
                )
            return cls("", required("APP_SECRET"), verify, account, version)
        if len(required("OPS_TOKEN")) < 32:
            raise RuntimeError("INSTAGRAM_OPS_TOKEN must be at least 32 characters")
        return cls(
            required("ACCESS_TOKEN"),
            "",
            "",
            account,
            version,
            db_path=value("KEYWORDS_DB") or "/data/keywords.db",
            history=value("RECOVER_HISTORY").lower() == "true",
        )


def seconds(value):
    try:
        if isinstance(value, str) and not value.replace(".", "", 1).isdigit():
            return datetime.fromisoformat(value).timestamp()
        number = float(value)
        return number / 1000 if number > 100_000_000_000 else number
    except (ValueError, TypeError, OverflowError):
        return 0.0


class Store:
    def __init__(self, path, clock=time.time, *, recover=True):
        self.path, self.clock = path, clock
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY, kind TEXT NOT NULL, received REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS flows (
                    id TEXT PRIMARY KEY, source TEXT NOT NULL, source_id TEXT NOT NULL,
                    recipient TEXT NOT NULL, event_time REAL NOT NULL,
                    clicked INTEGER NOT NULL DEFAULT 0, scenario TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS outbox (
                    id INTEGER PRIMARY KEY, flow_id TEXT NOT NULL REFERENCES flows(id),
                    kind TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                    attempts INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL,
                    expires REAL NOT NULL, message_id TEXT, error TEXT, sent_at REAL,
                    UNIQUE(flow_id, kind));
            """)
            db.execute("INSERT OR IGNORE INTO meta VALUES ('activated_at',?)", (str(clock()),))
            # A process may have died after Meta accepted a message. Never resend blindly.
            if recover:
                db.execute(
                    "UPDATE outbox SET status='unknown', error='interrupted_send' WHERE status='sending'"
                )

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        try:
            with db:
                yield db
        finally:
            db.close()

    def delete_user(self, recipient):
        """Operator-only maintenance command. Not exposed as a public HTTP endpoint."""
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            flows = db.execute("SELECT id FROM flows WHERE recipient=?", (recipient,)).fetchall()
            db.execute(
                "DELETE FROM outbox WHERE flow_id IN (SELECT id FROM flows WHERE recipient=?)",
                (recipient,),
            )
            db.execute("DELETE FROM flows WHERE recipient=?", (recipient,))
            return len(flows)
