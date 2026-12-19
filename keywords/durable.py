"""Durable ingress, recipient preferences, account-wide budgets and safe sending."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import sqlite3
import time
import uuid
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

from .app import Store, log, seconds
from .scenarios import (
    SCENARIOS,
    STOP_WORDS,
    activation_key,
    match_scenario,
    payload_prefix,
)

REQUIRED_FIELDS = {"messages", "comments", "messaging_postbacks"}


def normalise(body, account):
    """Only requested keywords, button actions and refusal metadata leave memory."""
    if body.get("object") != "instagram":
        return []
    output = []
    for entry in body.get("entry", []):
        if str(entry.get("id")) != account:
            continue
        messages = list(entry.get("messaging", []))
        for change in entry.get("changes", []):
            if change.get("field") in {"messages", "messaging_postbacks"}:
                messages.append(change.get("value") or {})
        for item in messages:
            sender = str((item.get("sender") or {}).get("id") or "")
            if (
                not sender
                or sender == account
                or str((item.get("recipient") or {}).get("id")) != account
            ):
                continue
            msg, click = item.get("message") or {}, item.get("postback") or {}
            if (
                item.get("is_self")
                or msg.get("is_echo")
                or msg.get("is_deleted")
                or msg.get("is_unsupported")
            ):
                continue
            stamp = seconds(item.get("timestamp"))
            payload = click.get("payload", "")
            text = msg.get("text") if isinstance(msg.get("text"), str) else ""
            text = text.strip()
            scenario = match_scenario(text) or ""
            if isinstance(payload, str) and payload.startswith("kw:"):
                scenario, _, source = payload[3:].partition(":")
                if scenario not in SCENARIOS or not source or len(source) > 64:
                    continue
                kind = "click"
                key = f"click:{scenario}:{source}:{sender}:{stamp}"
            elif msg.get("mid") and text.upper() in STOP_WORDS:
                kind, source, key = "stop", str(msg["mid"]), "stop:" + str(msg["mid"])
            elif msg.get("mid") and scenario:
                kind, source, key = "dm", str(msg["mid"]), "dm:" + str(msg["mid"])
            else:
                continue
            output.append(
                {
                    "id": key,
                    "kind": kind,
                    "source_id": source,
                    "sender": sender,
                    "stamp": stamp,
                    "scenario": scenario,
                }
            )
        for change in entry.get("changes", []):
            if change.get("field") != "comments":
                continue
            value = change.get("value") or {}
            actor = value.get("from") or {}
            sender, source = str(actor.get("id") or ""), str(value.get("id") or "")
            text = value.get("text") if isinstance(value.get("text"), str) else ""
            text = text.strip()
            if (
                sender
                and source
                and sender != account
                and (match_scenario(text) or text.upper() in STOP_WORDS)
            ):
                kind = "comment" if match_scenario(text) else "stop"
                output.append(
                    {
                        "id": kind + ":" + source,
                        "kind": kind,
                        "source_id": source,
                        "sender": sender,
                        "stamp": seconds(value.get("timestamp") or entry.get("time")),
                        "scenario": match_scenario(text) or "",
                    }
                )
    return [e for e in output if math.isfinite(e["stamp"]) and e["stamp"] > 0]


def bind_account(database, account_id):
    """Refuse to deliver another account's saved events or outgoing queue."""
    table = "ingress_state" if isinstance(database, Inbox) else "meta"
    with database.connect() as db:
        db.execute(f"INSERT OR IGNORE INTO {table} VALUES ('account_id',?)", (account_id,))
        if (
            db.execute(f"SELECT value FROM {table} WHERE key='account_id'").fetchone()[0]
            != account_id
        ):
            raise RuntimeError("Account changed. Use separate volumes for each account.")


def prune(inbox, store):
    """Drop processed jobs and journal rows after 90 days. Keep opt-outs and deletion cutoffs."""
    now = store.clock()
    before = now - 90 * 86400
    with inbox.connect() as db:
        db.execute("DELETE FROM inbox WHERE done < ?", (before,))
    with store.connect() as db:
        db.execute("DELETE FROM rate_ledger WHERE at < ?", (now - 86400,))
        db.execute(
            "DELETE FROM event_actors WHERE event_id IN (SELECT id FROM events WHERE received < ?)",
            (before,),
        )
        db.execute("DELETE FROM events WHERE received < ?", (before,))
        db.execute(
            "DELETE FROM outbox WHERE expires < ? AND status NOT IN ('pending','sending')",
            (before,),
        )
        db.execute(
            "DELETE FROM flows WHERE event_time < ? AND NOT EXISTS (SELECT 1 FROM outbox WHERE flow_id=flows.id)",
            (before,),
        )
        store._set(db, "last_pruned", now)


class Inbox:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = path, clock
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS inbox (
                  id TEXT PRIMARY KEY, kind TEXT NOT NULL, source_id TEXT NOT NULL,
                  sender TEXT NOT NULL, stamp REAL NOT NULL, scenario TEXT NOT NULL, received REAL NOT NULL, done REAL,
                  next_attempt REAL NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS inbox_pending ON inbox(done,next_attempt,received);
                CREATE INDEX IF NOT EXISTS inbox_sender ON inbox(sender,kind);
                CREATE TABLE IF NOT EXISTS ingress_state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS deleted_users(sender TEXT PRIMARY KEY,at REAL NOT NULL);
            """)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=2)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        try:
            with db:
                yield db
        finally:
            db.close()

    def save(self, events):
        now, inserted = self.clock(), 0
        with self.connect() as db:
            for e in events:
                deleted = db.execute(
                    "SELECT at FROM deleted_users WHERE sender=?", (e["sender"],)
                ).fetchone()
                if deleted and e["stamp"] <= deleted[0]:
                    continue
                inserted += db.execute(
                    "INSERT OR IGNORE INTO inbox "
                    "(id,kind,source_id,sender,stamp,received,scenario) VALUES (?,?,?,?,?,?,?)",
                    (
                        *(e[k] for k in ("id", "kind", "source_id", "sender", "stamp")),
                        now,
                        e.get("scenario", ""),
                    ),
                ).rowcount
            db.execute(
                "INSERT INTO ingress_state VALUES ('last_receive',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(now),),
            )
        Path(self.path).chmod(0o600)
        return inserted

    def transfer(self, store, limit=200):
        with self.connect() as db:
            rows = [
                dict(r)
                for r in db.execute(
                    "SELECT * FROM inbox WHERE done IS NULL AND next_attempt<=? "
                    "ORDER BY received,id LIMIT ?",
                    (self.clock(), limit),
                )
            ]
        count = 0
        for row in rows:
            done = store.accept(row)
            with self.connect() as db:
                db.execute(
                    "UPDATE inbox SET done=?,next_attempt=? WHERE id=?",
                    (self.clock() if done else None, self.clock() + 5, row["id"]),
                )
            count += int(done)
        return count

    def delete_user(self, sender):
        with self.connect() as db:
            db.execute(
                "INSERT INTO deleted_users VALUES (?,?) ON CONFLICT(sender) DO UPDATE SET at=excluded.at",
                (sender, self.clock()),
            )
            db.execute("DELETE FROM inbox WHERE sender=?", (sender,))


class QueueStore(Store):
    def __init__(self, path, clock=time.time):
        super().__init__(path, clock, recover=False)
        with self.connect() as db:
            for scenario, config in SCENARIOS.items():
                # Older cards must never point to a different keyword.
                key = "keyword_hash:" + scenario
                fingerprint = hashlib.sha256(config.keyword.casefold().encode()).hexdigest()
                if self._get(db, key, fingerprint) != fingerprint:
                    raise RuntimeError("Keyword changed. Use a new scenario id for a new keyword.")
                self._set(db, key, fingerprint)
                db.execute(
                    "INSERT OR IGNORE INTO meta VALUES (?,?)",
                    (activation_key(scenario), str(clock())),
                )
            db.executescript("""
                CREATE INDEX IF NOT EXISTS flow_scenario_recipient ON flows(recipient,scenario,event_time);
                CREATE TABLE IF NOT EXISTS event_actors(event_id TEXT PRIMARY KEY,sender TEXT NOT NULL,stamp REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS preferences(sender TEXT PRIMARY KEY,blocked INTEGER NOT NULL,at REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS rate_ledger(id INTEGER PRIMARY KEY,at REAL NOT NULL,kind TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS rate_time ON rate_ledger(at,kind);
                CREATE TABLE IF NOT EXISTS deleted_users(sender TEXT PRIMARY KEY,at REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS flow_recipient ON flows(recipient,event_time);
                CREATE INDEX IF NOT EXISTS outbox_ready ON outbox(status,due,expires);
            """)

    @staticmethod
    def _set(db, key, value):
        db.execute(
            "INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )

    @staticmethod
    def _get(db, key, default=""):
        row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def set(self, key, value):
        with self.connect() as db:
            self._set(db, key, value)

    def get(self, key, default=""):
        with self.connect() as db:
            return self._get(db, key, default)

    def heartbeat(self, key):
        self.set(key, self.clock())

    def recover_inflight(self):
        # Only the process holding the sender's exclusive file lock may call this.
        with self.connect() as db:
            db.execute(
                "UPDATE outbox SET status='unknown',error='interrupted_send' WHERE status='sending'"
            )

    def accept(self, e):
        now = self.clock()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM events WHERE id=?", (e["id"],)).fetchone():
                return True
            deleted = db.execute(
                "SELECT at FROM deleted_users WHERE sender=?", (e["sender"],)
            ).fetchone()
            if deleted and e["stamp"] <= deleted[0]:
                return True
            db.execute(
                "INSERT OR IGNORE INTO event_actors VALUES (?,?,?)",
                (e["id"], e["sender"], e["stamp"]),
            )
            scenario = e.get("scenario", "")
            stop = e["kind"] == "stop"
            activated = float(
                self._get(db, "activated_at" if stop else activation_key(scenario), "0")
            )
            if (
                (not stop and scenario not in SCENARIOS)
                or e["stamp"] < activated
                or e["stamp"] > now + 300
            ):
                db.execute("INSERT INTO events VALUES (?,?,?)", (e["id"], e["kind"], now))
                return True
            if e["kind"] == "click":
                flow = db.execute(
                    "SELECT f.*,o.status FROM flows f JOIN outbox o ON o.flow_id=f.id "
                    "AND o.kind='card' WHERE f.id=?",
                    (e["source_id"],),
                ).fetchone()
                if not flow and now - e["stamp"] < 86400:
                    return False
                db.execute("INSERT INTO events VALUES (?,?,?)", (e["id"], e["kind"], now))
                blocked = db.execute(
                    "SELECT 1 FROM preferences WHERE sender=? AND blocked=1", (e["sender"],)
                ).fetchone()
                if (
                    not flow
                    or blocked
                    or flow["recipient"] != e["sender"]
                    or flow["scenario"] != scenario
                    or flow["clicked"]
                    or flow["status"] not in ("sent", "sending", "unknown")
                ):
                    return True
                db.execute("UPDATE flows SET clicked=1 WHERE id=?", (flow["id"],))
                db.execute(
                    "UPDATE outbox SET status='sent',error=NULL,sent_at=COALESCE(sent_at,?) "
                    "WHERE flow_id=? AND kind='card'",
                    (now, flow["id"]),
                )
                db.execute(
                    "INSERT OR IGNORE INTO outbox(flow_id,kind,due,expires,status,error) VALUES (?,?,?,?,?,?)",
                    (
                        flow["id"],
                        "reply",
                        now,
                        e["stamp"] + 86400,
                        "expired" if now >= e["stamp"] + 86400 else "pending",
                        "window_expired" if now >= e["stamp"] + 86400 else None,
                    ),
                )
                return True
            db.execute("INSERT INTO events VALUES (?,?,?)", (e["id"], e["kind"], now))
            if e["kind"] == "stop":
                db.execute(
                    "INSERT INTO preferences VALUES (?,1,?) ON CONFLICT(sender) DO UPDATE SET blocked=1,at=excluded.at",
                    (e["sender"], now),
                )
                db.execute(
                    "UPDATE outbox SET status='suppressed',error='recipient_opt_out' WHERE status='pending' "
                    "AND flow_id IN (SELECT id FROM flows WHERE recipient=?)",
                    (e["sender"],),
                )
                return True
            nonce = uuid.uuid4().hex
            expires = e["stamp"] + (604800 if e["kind"] == "comment" else 86400)
            status, reason = "pending", None
            if expires <= now:
                status, reason = "expired", "window_expired"
            elif db.execute(
                "SELECT 1 FROM preferences WHERE sender=? AND blocked=1", (e["sender"],)
            ).fetchone():
                status, reason = "suppressed", "recipient_opt_out"
            elif db.execute(
                "SELECT 1 FROM flows f JOIN outbox o ON o.flow_id=f.id AND o.kind='card' "
                "WHERE f.recipient=? AND f.scenario=? AND ((o.status='sent' AND o.sent_at>?) OR "
                "(o.status IN ('pending','sending','unknown') AND o.expires>?)) LIMIT 1",
                (e["sender"], scenario, now - 86400, now),
            ).fetchone():
                status, reason = "suppressed", "recipient_cooldown_24h"
            db.execute(
                "INSERT INTO flows(id,source,source_id,recipient,event_time,scenario) VALUES (?,?,?,?,?,?)",
                (nonce, e["kind"], e["source_id"], e["sender"], e["stamp"], scenario),
            )
            db.execute(
                "INSERT INTO outbox(flow_id,kind,status,due,expires,error) VALUES (?,'card',?,?,?,?)",
                (nonce, status, now, expires, reason),
            )
        return True

    def claim(self):
        now = self.clock()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if now - float(self._get(db, "sender_heartbeat", "0")) >= 5:
                self._set(db, "sender_heartbeat", now)
            db.execute(
                "UPDATE outbox SET status='expired',error='window_expired' WHERE status='pending' AND expires<=?",
                (now,),
            )
            if (
                self._get(db, "manual_pause") == "1"
                or self._get(db, "halt_reason")
                or float(self._get(db, "pause_until", "0")) > now
            ):
                return None
            slow = 2 if float(self._get(db, "slow_until", "0")) > now else 1
            last = db.execute("SELECT max(at) FROM rate_ledger").fetchone()[0]
            if last is not None and last + slow > now:
                return None
            recent = db.execute(
                "SELECT count(*),min(at),max(at) FROM rate_ledger WHERE kind='private' AND at>?",
                (now - 3600,),
            ).fetchone()
            blocked_private = (recent[0] >= 600) or (
                recent[2] is not None and recent[2] + 6 * slow > now
            )
            rows = db.execute(
                "SELECT o.*,f.source,f.source_id,f.recipient,f.event_time,f.scenario FROM outbox o "
                "JOIN flows f ON f.id=o.flow_id WHERE status='pending' AND due<=? "
                "AND NOT (? AND f.source='comment' AND o.kind='card') ORDER BY expires,o.id LIMIT 1",
                (now, blocked_private),
            ).fetchall()
            for row in rows:
                if row["scenario"] not in SCENARIOS:
                    db.execute(
                        "UPDATE outbox SET status='suppressed',error='scenario_removed' WHERE id=?",
                        (row["id"],),
                    )
                    return None
                if (
                    row["kind"] == "card"
                    and db.execute(
                        "SELECT 1 FROM flows f JOIN outbox o ON o.flow_id=f.id AND o.kind='card' WHERE f.recipient=? AND f.scenario=? AND o.id!=? AND o.status='sent' AND o.sent_at>? LIMIT 1",
                        (row["recipient"], row["scenario"], row["id"], now - 86400),
                    ).fetchone()
                ):
                    db.execute(
                        "UPDATE outbox SET status='suppressed',error='recipient_cooldown_24h' WHERE id=?",
                        (row["id"],),
                    )
                    return None
                private = row["source"] == "comment" and row["kind"] == "card"
                if private and (
                    (recent[0] >= 600) or (recent[2] is not None and recent[2] + 6 * slow > now)
                ):
                    continue
                reservation = db.execute(
                    "INSERT INTO rate_ledger(at,kind) VALUES (?,?)",
                    (now, "private" if private else "send"),
                ).lastrowid
                db.execute(
                    "UPDATE outbox SET status='sending',attempts=attempts+1 WHERE id=?",
                    (row["id"],),
                )
                return {**dict(row), "reservation": reservation}

    def finish(self, row, status, error=None, message_id=None, recipient=None, delay=0):
        now = self.clock()
        with self.connect() as db:
            db.execute(
                "UPDATE outbox SET status=?,error=?,message_id=COALESCE(?,message_id),due=?,sent_at=? WHERE id=?",
                (
                    status,
                    error,
                    message_id,
                    now + delay,
                    now if status == "sent" else None,
                    row["id"],
                ),
            )
            if recipient:
                db.execute("UPDATE flows SET recipient=? WHERE id=?", (recipient, row["flow_id"]))
            if status == "sent":
                self._set(db, "last_progress", now)
        if status not in ("sent", "pending"):
            log.warning("outbox=%s state=%s reason=%s", row["id"], status, error)

    def pause(self, reason, delay):
        with self.connect() as db:
            until = max(float(self._get(db, "pause_until", "0")), self.clock() + delay)
            self._set(db, "pause_until", until)
            self._set(db, "pause_reason", reason)

    def usage(self, headers):
        values = []

        def walk(v):
            if isinstance(v, dict):
                for k, x in v.items():
                    if k in {
                        "call_volume",
                        "call_count",
                        "cpu_time",
                        "total_time",
                        "total_cputime",
                    } and isinstance(x, (int, float)):
                        values.append(x)
                    elif isinstance(x, (dict, list)):
                        walk(x)
            elif isinstance(v, list):
                for x in v:
                    walk(x)

        for key in ("x-app-usage", "x-business-use-case-usage"):
            try:
                walk(json.loads(headers.get(key, "null")))
            except (ValueError, TypeError):
                pass
        if values:
            used = max(values)
            self.set("usage_percent", used)
            self.set("usage_seen", self.clock())
            if used >= 85:
                self.pause("usage_budget", 600)
                self.set("slow_until", self.clock() + 1200)
            elif used >= 70:
                self.set("slow_until", self.clock() + 600)

    def status(self):
        with self.connect() as db:
            counts = [
                dict(r)
                for r in db.execute("SELECT status,count(*) count FROM outbox GROUP BY status")
            ]
            state = dict(
                db.execute(
                    "SELECT key,value FROM meta WHERE key NOT LIKE 'keyword_hash:%' AND key NOT IN ('account_id','activated_at','recovery_cursor','recovery_deferred','recovery_page_cursors')"
                )
            )
            oldest = db.execute(
                "SELECT min(f.event_time) FROM flows f JOIN outbox o ON o.flow_id=f.id WHERE o.status='pending'"
            ).fetchone()[0]
            nearest = db.execute(
                "SELECT min(expires) FROM outbox WHERE status='pending'"
            ).fetchone()[0]
        return {
            "counts": counts,
            "state": state,
            "oldest_pending": oldest,
            "nearest_deadline": nearest,
            "at": self.clock(),
        }

    def jobs(self, offset=0, limit=50):
        with self.connect() as db:
            return [
                dict(r)
                for r in db.execute(
                    "SELECT o.id,f.source,f.source_id,f.recipient,f.event_time,f.clicked,f.scenario,"
                    "o.kind,o.status,o.attempts,o.expires,o.error,o.sent_at FROM outbox o JOIN flows f "
                    "ON f.id=o.flow_id ORDER BY o.id DESC LIMIT ? OFFSET ?",
                    (limit, offset),
                )
            ]

    def delete_user(self, recipient):
        with self.connect() as db:
            db.execute(
                "INSERT INTO deleted_users VALUES (?,?) ON CONFLICT(sender) DO UPDATE SET at=excluded.at",
                (recipient, self.clock()),
            )
            db.execute(
                "DELETE FROM events WHERE id IN (SELECT event_id FROM event_actors WHERE sender=?)",
                (recipient,),
            )
            db.execute("DELETE FROM event_actors WHERE sender=?", (recipient,))
        return super().delete_user(recipient)


def retry_after(headers, now):
    value = headers.get("retry-after", "")
    try:
        return max(0, float(value))
    except (ValueError, TypeError):
        try:
            return max(0, parsedate_to_datetime(value).timestamp() - now)
        except (ValueError, TypeError, OverflowError):
            return 60


class SafeWorker:
    def __init__(self, store, settings, client):
        self.store, self.settings, self.client = store, settings, client
        self.inbox = None

    def payload(self, row):
        config = SCENARIOS[row["scenario"]]
        recipient = {"id": row["recipient"]}
        if row["kind"] == "card":
            if row["source"] == "comment":
                recipient = {"comment_id": row["source_id"]}
            button = {
                "type": "postback",
                "title": config.button,
                "payload": payload_prefix(config.id) + row["flow_id"],
            }
            element = {"title": config.title, "buttons": [button]}
            message = {
                "attachment": {
                    "type": "template",
                    "payload": {"template_type": "generic", "elements": [element]},
                }
            }
        elif row["kind"] == "reply":
            message = {"text": config.reply}
        else:
            raise ValueError("Invalid job kind")
        return {"recipient": recipient, "message": message}

    async def verify_comment(self, row, base, headers):
        # Use the original creation time, not the webhook delivery time.
        try:
            result = await self.client.get(
                base + "/" + row["source_id"],
                params={"fields": "id,text,timestamp"},
                headers=headers,
            )
            self.store.usage(result.headers)
            if result.status_code != 200:
                self.handle_error(row, result, safe_read=True)
                return False
            comment = result.json()
            created = seconds(comment.get("timestamp"))
        except (httpx.HTTPError, ValueError, TypeError, AttributeError):
            self.retry(row, "comment_lookup_failed")
            return False
        activated = float(self.store.get(activation_key(row["scenario"]), "0"))
        if (
            not math.isfinite(created)
            or created < activated
            or created > self.store.clock() + 300
            or match_scenario(comment.get("text")) != row["scenario"]
        ):
            self.store.finish(row, "ignored", "old_or_changed_comment")
            return False
        row["expires"] = created + 604800
        with self.store.connect() as db:
            db.execute("UPDATE outbox SET expires=? WHERE id=?", (row["expires"], row["id"]))
            db.execute("UPDATE flows SET event_time=? WHERE id=?", (created, row["flow_id"]))
        return True

    async def ready(self, row, private):
        now = self.store.clock()
        slow = 2 if float(self.store.get("slow_until", "0")) > now else 1
        wait = max(
            float(self.store.get("last_actual_post", "0")) + slow - now,
            float(self.store.get("last_actual_private", "0")) + 6 * slow - now if private else 0,
            0,
        )
        if wait:
            await asyncio.sleep(wait)
        # A refusal arriving during the lookup or wait beats an older pending job.
        if self.inbox:
            with self.inbox.connect() as db:
                stop = db.execute(
                    "SELECT * FROM inbox WHERE kind='stop' AND sender=? ORDER BY stamp DESC LIMIT 1",
                    (row["recipient"],),
                ).fetchone()
            if stop:
                self.store.accept(dict(stop))
        with self.store.connect() as db:
            blocked = db.execute(
                "SELECT 1 FROM preferences WHERE sender=? AND blocked=1", (row["recipient"],)
            ).fetchone()
        if blocked:
            self.store.finish(row, "suppressed", "recipient_opt_out")
            return False
        now = self.store.clock()
        if row["expires"] <= now:
            self.store.finish(row, "expired", "window_expired")
            return False
        if (
            self.store.get("halt_reason")
            or self.store.get("manual_pause") == "1"
            or float(self.store.get("pause_until", "0")) > now
        ):
            self.retry(row, "account_paused_before_send")
            return False
        with self.store.connect() as db:
            db.execute("UPDATE rate_ledger SET at=? WHERE id=?", (now, row["reservation"]))
            self.store._set(db, "last_actual_post", now)
            if private:
                self.store._set(db, "last_actual_private", now)
        return True

    async def step(self):
        if not self.settings.enabled:
            return False
        row = self.store.claim()
        if not row:
            return False
        base = f"https://graph.instagram.com/{self.settings.version}"
        headers = {"Authorization": "Bearer " + self.settings.token}
        private = row["source"] == "comment" and row["kind"] == "card"
        if private and not await self.verify_comment(row, base, headers):
            return True
        if not await self.ready(row, private):
            return True
        try:
            result = await self.client.post(
                base + "/" + self.settings.account_id + "/messages",
                headers=headers,
                json=self.payload(row),
            )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            self.retry(row, "connection_not_established")
            return True
        except httpx.HTTPError:
            self.store.finish(row, "unknown", "send_transport_ambiguous")
            self.store.pause("ambiguous_transport", 60)
            return True
        if result.status_code != 200:
            self.handle_error(row, result)
            return True
        self.store.usage(result.headers)
        try:
            data = result.json()
            mid = data.get("message_id")
            if not mid:
                raise ValueError("missing confirmation")
        except (ValueError, TypeError, AttributeError):
            self.store.finish(row, "unknown", "missing_send_confirmation")
            return True
        self.store.finish(
            row,
            "sent",
            message_id=str(mid),
            recipient=str(data.get("recipient_id") or row["recipient"]),
        )
        return True

    def retry(self, row, reason, delay=0):
        # Temporary failures stay durable until their policy deadline; never abandon after five tries.
        self.store.finish(
            row, "pending", reason, delay=max(delay, min(3600, 2 ** min(row["attempts"] + 1, 12)))
        )
        if reason == "connection_not_established":
            self.store.pause("transport_error", 60)

    def handle_error(self, row, response, safe_read=False):
        self.store.usage(response.headers)
        try:
            error = response.json().get("error", {})
        except (ValueError, AttributeError):
            error = {}
        code, sub = error.get("code"), error.get("error_subcode")
        reason = f"http={response.status_code};code={code};subcode={sub}"
        if sub == 2534022:
            self.store.finish(row, "expired", "window_expired")
        elif code in (190, 368, 10, 200) or (
            response.status_code in (401, 403) and code not in (4, 17, 32, 613, 80004)
        ):
            self.store.set("halt_reason", reason)
            self.store.finish(row, "pending", reason, delay=300)
        elif response.status_code == 429 or code in (4, 17, 32, 613, 80004):
            delay = max(60, retry_after(response.headers, self.store.clock()))
            self.store.pause("instagram_rate_limit", delay)
            self.store.set("slow_until", self.store.clock() + delay + 600)
            self.retry(row, reason, delay)
        elif response.status_code < 500 and (code in (1, 2) or error.get("is_transient") is True):
            delay = max(60, retry_after(response.headers, self.store.clock()))
            self.store.pause("instagram_transient_rejection", delay)
            self.retry(row, reason, delay)
        elif response.status_code >= 500:
            self.store.pause("instagram_server_error", 120)
            if safe_read:
                self.retry(row, reason, 120)
            else:
                self.store.finish(row, "unknown", reason)
        else:
            self.store.finish(row, "failed", reason)
