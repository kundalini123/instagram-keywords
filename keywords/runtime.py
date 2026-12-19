"""Independent webhook receiver and single leased sender, with private operations API."""

import asyncio
import fcntl
import hashlib
import hmac
import json
import os
import sqlite3
import time
from contextlib import asynccontextmanager, contextmanager, suppress

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import PlainTextResponse

from .app import PREFIX, Settings
from .durable import Inbox, QueueStore, SafeWorker, bind_account, normalise, prune
from .recovery import Recovery
from .scenarios import SCENARIOS, load_scenarios


@contextmanager
def sender_lock(path):
    with open(str(path) + ".sender.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def create_app(
    role=None, settings=None, inbox_path=None, *, clock=time.time, transport=None, background=True
):
    role = role or os.getenv("INSTAGRAM_SERVICE_ROLE", "ingress")
    if role not in ("worker", "ingress"):
        raise RuntimeError("Unknown service role")
    if settings is None:
        settings = Settings.from_env(role)
        load_scenarios(os.getenv("INSTAGRAM_SCENARIOS_FILE", "scenarios.json"))
    if not SCENARIOS:
        raise RuntimeError("No scenarios loaded")
    if role == "ingress" and (not settings.app_secret or not settings.verify_token):
        raise RuntimeError("Ingress credentials are missing; values omitted")
    if role == "worker" and not settings.token:
        raise RuntimeError("Instagram token is missing; value omitted")
    inbox = Inbox(inbox_path or os.getenv("INSTAGRAM_INBOX_DB", "/inbox/inbox.db"), clock)
    store = QueueStore(settings.db_path, clock) if role == "worker" else None
    bind_account(inbox, settings.account_id)
    if store:
        bind_account(store, settings.account_id)
    ops_token = os.getenv("INSTAGRAM_OPS_TOKEN", "").strip()

    async def process_loop(client):
        worker = SafeWorker(store, settings, client)
        worker.inbox = inbox
        store.recover_inflight()
        last_pruned = float(store.get("last_pruned", "0"))
        last_heartbeat = 0
        while True:
            try:
                if clock() - last_pruned > 86400:
                    prune(inbox, store)
                    last_pruned = clock()
                inbox.transfer(store)
                if clock() - last_heartbeat >= 5:
                    store.heartbeat("processor_heartbeat")
                    last_heartbeat = clock()
                await worker.step()
            except Exception:  # noqa: BLE001 - never retry an uncertain send or expose a request in a traceback.
                store.set("processor_error", "iteration_failed")
                with store.connect() as db:
                    db.execute(
                        "UPDATE outbox SET status='unknown',error='worker_exception' WHERE status='sending'"
                    )
                await asyncio.sleep(1)
            await asyncio.sleep(0.1)

    @asynccontextmanager
    async def lifespan(app):
        tasks = []
        if role == "worker" and background:
            with sender_lock(settings.db_path):
                async with httpx.AsyncClient(timeout=20, transport=transport) as client:
                    recovery = Recovery(store, inbox, settings, client)
                    tasks = [
                        asyncio.create_task(process_loop(client)),
                        asyncio.create_task(recovery.run()),
                    ]
                    try:
                        yield
                    finally:
                        for task in tasks:
                            task.cancel()
                        for task in tasks:
                            with suppress(asyncio.CancelledError):
                                await task
        else:
            yield

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.inbox, app.state.store = inbox, store

    @app.get(PREFIX + "/health")
    def health():
        try:
            with inbox.connect() as db:
                db.execute("SELECT 1").fetchone()
        except sqlite3.Error:
            raise HTTPException(503, "Inbox unavailable") from None
        if (
            role == "worker"
            and background
            and clock() - float(store.get("processor_heartbeat", "0")) > 90
        ):
            raise HTTPException(503, "Worker heartbeat stale")
        return {"status": "ok", "role": role, "accepting": role == "ingress"}

    @app.get(PREFIX + "/webhook")
    def verify(request: Request):
        q = request.query_params
        if (
            role != "ingress"
            or q.get("hub.mode") != "subscribe"
            or not q.get("hub.challenge")
            or not hmac.compare_digest(
                q.get("hub.verify_token", "").encode(), settings.verify_token.encode()
            )
        ):
            raise HTTPException(403, "Invalid verification")
        return PlainTextResponse(q["hub.challenge"])

    @app.post(PREFIX + "/webhook")
    async def receive(request: Request):
        if role != "ingress":
            raise HTTPException(404)
        chunks = []
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > 16 * 1024 * 1024:
                raise HTTPException(413, "Webhook too large")
            chunks.append(chunk)
        raw = b"".join(chunks)
        signature = (
            "sha256=" + hmac.new(settings.app_secret.encode(), raw, hashlib.sha256).hexdigest()
        )
        if not hmac.compare_digest(
            request.headers.get("x-hub-signature-256", "").encode(), signature.encode()
        ):
            raise HTTPException(403, "Invalid signature")
        try:
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise TypeError()
            events = normalise(body, settings.account_id)
        except (ValueError, TypeError, AttributeError, KeyError):
            raise HTTPException(400, "Malformed webhook") from None
        try:
            # Never acknowledge a requested event before the separate journal commits.
            inbox.save(events)
        except (sqlite3.Error, OSError):
            raise HTTPException(503, "Durable inbox unavailable") from None
        return {"ok": True}

    def require_ops(request):
        if (
            role != "worker"
            or not ops_token
            or not hmac.compare_digest(
                request.headers.get("authorization", "").encode(), ("Bearer " + ops_token).encode()
            )
        ):
            raise HTTPException(403, "Operations access required")

    @app.get("/internal/ops/status")
    def status(request: Request):
        require_ops(request)
        result = store.status()
        result["scenario_count"] = len(SCENARIOS)
        with inbox.connect() as db:
            result["inbox_pending"] = db.execute(
                "SELECT count(*) FROM inbox WHERE done IS NULL"
            ).fetchone()[0]
        return result

    @app.get("/internal/ops/jobs")
    def jobs(request: Request, offset: int = 0):
        require_ops(request)
        return {"items": store.jobs(max(0, offset), 50)}

    @app.post("/internal/ops/action")
    async def action(request: Request):
        require_ops(request)
        body = await request.json()
        command = body.get("action")
        if command == "pause":
            store.set("manual_pause", "1")
        elif command == "resume":
            if store.get("halt_reason"):
                raise HTTPException(409, "Fix Instagram access and run recheck first")
            store.set("manual_pause", "0")
        elif command == "recheck":
            async with httpx.AsyncClient(timeout=15, transport=transport) as client:
                url = f"https://graph.instagram.com/{settings.version}/me"
                try:
                    response = await client.get(
                        url,
                        params={"fields": "user_id,username"},
                        headers={"Authorization": "Bearer " + settings.token},
                    )
                    data = response.json()
                except (httpx.HTTPError, ValueError):
                    raise HTTPException(502, "Instagram check failed") from None
                if response.status_code != 200 or str(data.get("user_id")) != settings.account_id:
                    raise HTTPException(409, "Instagram access is not restored")
            store.set("manual_pause", "1")
            store.set("halt_reason", "")
            store.set("force_subscription_check", "1")
        elif command == "retry":
            with store.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT * FROM outbox WHERE id=?", (body.get("id"),)).fetchone()
                if not row or row["status"] != "failed" or row["expires"] <= clock():
                    raise HTTPException(409, "Job cannot be retried safely")
                if row["kind"] == "card":
                    flow = db.execute(
                        "SELECT recipient,scenario FROM flows WHERE id=?", (row["flow_id"],)
                    ).fetchone()
                    recipient = flow["recipient"]
                    conflict = db.execute(
                        "SELECT 1 FROM flows f JOIN outbox o ON o.flow_id=f.id AND o.kind='card' WHERE f.recipient=? AND f.scenario=? AND o.id!=? AND ((o.status='sent' AND o.sent_at>?) OR (o.status IN ('pending','sending','unknown') AND o.expires>?)) LIMIT 1",
                        (recipient, flow["scenario"], row["id"], clock() - 86400, clock()),
                    ).fetchone()
                    if conflict:
                        raise HTTPException(409, "Recipient already has a card within the cooldown")
                db.execute(
                    "UPDATE outbox SET status='pending',due=?,error=NULL WHERE id=?",
                    (clock(), row["id"]),
                )
        else:
            raise HTTPException(422, "Unknown operation")
        return {"ok": True}

    return app
