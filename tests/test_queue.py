"""Queue, delivery, throttling and recovery tests. No network access required."""

import asyncio
import hashlib
import hmac
import json
import sqlite3
from dataclasses import replace

import httpx
import pytest
from fastapi.testclient import TestClient

from keywords.app import Settings
from keywords.durable import Inbox, QueueStore, SafeWorker, normalise, retry_after
from keywords.recovery import Recovery
from keywords.runtime import create_app
from keywords.scenarios import activation_key


class Clock:
    def __init__(self):
        self.now = 1800000000.0

    def __call__(self):
        return self.now

    def add(self, n):
        self.now += n


@pytest.fixture
def env(tmp_path):
    clock = Clock()
    store = QueueStore(str(tmp_path / "q.db"), clock)
    inbox = Inbox(str(tmp_path / "i.db"), clock)
    settings = Settings(
        token="token",
        app_secret="secret",
        verify_token="verify",
        account_id="12345",
        db_path=store.path,
        history=True,
    )
    return clock, store, inbox, settings


def event(clock, n=1, kind="dm", sender=None, stamp=None):
    return {
        "id": f"{kind}:{n}",
        "kind": kind,
        "source_id": str(n),
        "sender": sender or f"user{n}",
        "stamp": clock() if stamp is None else stamp,
        "scenario": "catalog" if kind != "stop" else "",
    }


def body(clock, n=1, text="КАТАЛОГ", sender="u"):
    return {
        "object": "instagram",
        "entry": [
            {
                "id": "12345",
                "messaging": [
                    {
                        "sender": {"id": sender},
                        "recipient": {"id": "12345"},
                        "timestamp": clock() * 1000,
                        "message": {"mid": str(n), "text": text},
                    }
                ],
            }
        ],
    }


def test_exact_keyword_and_event_filters(env):
    clock, *_ = env
    for text in ["КАТАЛОГ x", "hello", "КАТАЛОГИ", ""]:
        assert not normalise(body(clock, text=text), "12345")
    assert normalise(body(clock, text=" КАТАЛОГ \n"), "12345")[0]["kind"] == "dm"
    assert normalise(body(clock, text="стоп"), "12345")[0]["kind"] == "stop"
    assert not normalise(body(clock, sender="12345"), "12345")
    foreign = body(clock)
    foreign["entry"][0]["messaging"][0]["recipient"]["id"] = "other"
    assert not normalise(foreign, "12345")
    payload = body(clock)
    payload["entry"][0]["messaging"][0]["message"]["is_echo"] = True
    assert not normalise(payload, "12345")
    assert not normalise(body(clock), "other")


def test_receiver_1000_batch_pause_and_failed_disk(env):
    clock, store, inbox, settings = env
    app = create_app("ingress", settings, inbox.path, clock=clock, background=False)
    payload = body(clock)
    payload["entry"][0]["messaging"] = [
        body(clock, n, sender=str(n))["entry"][0]["messaging"][0] for n in range(1000)
    ]
    raw = json.dumps(payload).encode()
    headers = {
        "x-hub-signature-256": "sha256=" + hmac.new(b"secret", raw, hashlib.sha256).hexdigest()
    }
    with TestClient(app) as client:
        assert (
            client.post("/api/instagram-keywords/webhook", content=raw, headers=headers).status_code
            == 200
        )
        assert (
            client.post("/api/instagram-keywords/webhook", content=raw, headers=headers).status_code
            == 200
        )
        assert client.post("/api/instagram-keywords/webhook", content=raw).status_code == 403
        store.set("manual_pause", "1")
        with inbox.connect() as db:
            assert db.execute("SELECT count(*) FROM inbox").fetchone()[0] == 1000
        original = app.state.inbox.save

        def broken(events):
            raise sqlite3.OperationalError("disk full")

        app.state.inbox.save = broken
        assert (
            client.post("/api/instagram-keywords/webhook", content=raw, headers=headers).status_code
            == 503
        )
        app.state.inbox.save = original
        assert inbox.transfer(store) == 200
        assert store.claim() is None


def test_durable_replay_and_rate(env):
    clock, store, inbox, _settings = env
    events = [event(clock, n, kind="comment") for n in range(650)]
    assert inbox.save(events) == 650
    assert inbox.save(events) == 0
    assert inbox.transfer(store, 1000) == 650
    assert len(store.jobs(0, 1000)) == 650
    # A crash after main commit but before journal mark is harmless.
    with inbox.connect() as db:
        db.execute("UPDATE inbox SET done=NULL,next_attempt=0")
    assert inbox.transfer(store, 1000) == 650
    assert len(store.jobs(0, 1000)) == 650
    for _ in range(600):
        row = store.claim()
        assert row
        store.finish(row, "sent")
        assert store.claim() is None
        clock.add(6)
    # Rolling boundary frees only the first reservation.
    assert store.claim()
    clock.add(1)
    assert store.claim() is None
    reopened = QueueStore(store.path, clock)
    assert reopened.claim() is None
    with store.connect() as db:
        recent = db.execute(
            "SELECT count(*) FROM rate_ledger WHERE at>?", (clock() - 3600,)
        ).fetchone()
        assert recent[0] == 600


def test_cross_source_cooldown_optout_and_click(env):
    clock, store, *_ = env
    store.accept(event(clock, 1, "comment", "same"))
    store.accept(event(clock, 2, "dm", "same"))
    assert store.jobs()[0]["error"] == "recipient_cooldown_24h"
    row = store.claim()
    store.finish(row, "sent")
    click = event(clock, 3, "click", "same")
    click["source_id"] = row["flow_id"]
    store.accept(click)
    click["id"] = "click:again"
    store.accept(click)
    assert sum(job["kind"] == "reply" for job in store.jobs()) == 1
    store.accept(event(clock, 4, "stop", "same"))
    clock.add(86401)
    store.accept(event(clock, 5, "dm", "same"))
    assert store.jobs()[0]["error"] == "recipient_opt_out"
    assert store.claim() is None


def test_deadline_and_restart_ambiguity(env):
    clock, store, *_ = env
    store.set("activated_at", clock() - 800000)
    store.set(activation_key("catalog"), clock() - 800000)
    store.accept(event(clock, 1, "dm", stamp=clock() - 86401))
    assert store.jobs()[0]["status"] == "expired"
    store.accept(event(clock, 2))
    assert store.claim()
    reopened = QueueStore(store.path, clock)
    assert reopened.jobs()[0]["status"] == "sending"
    reopened.recover_inflight()
    assert reopened.jobs()[0]["status"] == "unknown"
    clock.add(5)
    assert not reopened.claim()


@pytest.mark.parametrize(
    "code,http,status",
    [
        (190, 400, "pending"),
        (368, 400, "pending"),
        (10, 403, "pending"),
        (4, 400, "pending"),
        (4, 403, "pending"),
        (2, 400, "pending"),
        (None, 429, "pending"),
        (None, 500, "unknown"),
    ],
)
def test_global_failures(env, code, http, status):
    clock, store, _inbox, settings = env
    store.accept(event(clock, 1))
    store.accept(event(clock, 2))
    worker = SafeWorker(store, settings, None)
    row = store.claim()
    response = httpx.Response(http, json={"error": {"code": code}}, headers={"retry-after": "7200"})
    worker.handle_error(row, response)
    assert next(job for job in store.jobs() if job["id"] == row["id"])["status"] == status
    clock.add(2)
    assert not store.claim()
    if code in (190, 368, 10):
        assert store.get("halt_reason")
    elif http == 429 or code == 4:
        assert not store.get("halt_reason")
        assert float(store.get("pause_until")) >= clock() + 7198


def test_usage_missing_and_rate_pause(env):
    clock, store, *_ = env
    store.usage({"x-app-usage": '{"call_volume":71,"cpu_time":1}'})
    assert float(store.get("slow_until")) > clock()
    store.usage({})
    assert store.get("usage_percent") == "71"
    store.usage({"x-app-usage": '{"call_volume":85}'})
    assert float(store.get("pause_until")) > clock()
    assert float(store.get("slow_until")) > float(store.get("pause_until"))
    assert retry_after({"retry-after": "72000"}, clock()) == 72000


def test_ambiguous_transport_no_blind_retry(env):
    clock, store, _inbox, settings = env
    store.accept(event(clock))

    async def exercise():
        def handler(request):
            raise httpx.ReadTimeout("ambiguous")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            assert await SafeWorker(store, settings, client).step()

    asyncio.run(exercise())
    assert store.jobs()[0]["status"] == "unknown"
    clock.add(120)
    assert not store.claim()


async def no_sleep(_seconds):
    """Use a controlled clock for recovery tests."""


def message_history(store, *, parents=None, **extra):
    cursor = {
        "phase": "messages",
        "since": store.clock() - 300,
        "parents": parents or ["conversation"],
        "parent_index": 0,
        **extra,
    }
    store.set("recovery_cursor", json.dumps(cursor))


def test_subscription_repair_and_backfill(env):
    clock, store, inbox, settings = env
    calls = []
    fields = []

    def handler(request):
        calls.append(request)
        if request.url.path.endswith("/subscribed_apps"):
            if request.method == "POST":
                fields.extend(["comments", "messages", "messaging_postbacks"])
                return httpx.Response(200, json={"success": True})
            return httpx.Response(
                200, json={"data": [{"id": "ourapp", "subscribed_fields": fields}]}
            )
        if request.url.path.endswith("/messages"):
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "history",
                            "message": "КАТАЛОГ",
                            "created_time": clock(),
                            "from": {"id": "historical"},
                        }
                    ]
                },
            )
        return httpx.Response(200, json={"data": []})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            assert await recovery.subscriptions()
            message_history(store)
            await recovery.backfill_step()
            await recovery.backfill_step()

    asyncio.run(exercise())
    assert store.get("subscriptions_state") == "ok"
    assert [request.method for request in calls] == ["GET", "POST", "GET", "GET"]
    assert inbox.transfer(store) == 1
    assert store.jobs()[0]["recipient"] == "historical"


def test_ops_rejects_uncertain_and_expired(env, monkeypatch):
    clock, store, inbox, settings = env
    monkeypatch.setenv("INSTAGRAM_OPS_TOKEN", "ops")
    store.accept(event(clock))
    row = store.claim()
    store.finish(row, "unknown")
    clock.add(1)
    store.accept(event(clock, 2))
    expired = store.claim()
    store.finish(expired, "failed")
    with store.connect() as db:
        db.execute("UPDATE outbox SET expires=? WHERE id=?", (clock() - 1, expired["id"]))
    with TestClient(
        create_app("worker", settings, inbox.path, clock=clock, background=False)
    ) as client:
        assert client.get("/internal/ops/status").status_code == 403
        auth = {"Authorization": "Bearer ops"}
        assert (
            client.post(
                "/internal/ops/action", json={"action": "retry", "id": row["id"]}, headers=auth
            ).status_code
            == 409
        )
        assert (
            client.post(
                "/internal/ops/action", json={"action": "retry", "id": expired["id"]}, headers=auth
            ).status_code
            == 409
        )
        assert (
            client.post("/internal/ops/action", json={"action": "pause"}, headers=auth).status_code
            == 200
        )
        assert (
            client.get("/internal/ops/status", headers=auth).json()["state"]["manual_pause"] == "1"
        )


def test_restart_preserves_sent(env):
    clock, store, *_ = env
    store.accept(event(clock))
    row = store.claim()
    store.finish(row, "sent", message_id="original")
    clock.add(10)
    store = QueueStore(store.path, clock)
    assert store.jobs()[0]["status"] == "sent"
    assert not store.claim()


def test_deletion_prevents_backfill_resurrection(env):
    clock, store, inbox, _settings = env
    event_data = event(clock)
    inbox.save([event_data])
    inbox.transfer(store)
    store.delete_user(event_data["sender"])
    inbox.delete_user(event_data["sender"])
    assert not inbox.save([event_data])
    assert store.accept(event_data)
    assert not store.jobs()


def test_private_budget_and_priority_not_starved(env):
    clock, store, *_ = env
    for n in range(110):
        store.accept(event(clock, n, "comment"))
    store.accept(event(clock, 999, "dm"))
    with store.connect() as db:
        db.executemany(
            "INSERT INTO rate_ledger(at,kind) VALUES (?,?)", [(clock() - 100, "private")] * 600
        )
    row = store.claim()
    assert row["source"] == "dm"
    store.finish(row, "sent")
    clock.add(5)
    assert not store.claim()


def test_stop_during_comment_lookup_prevents_send(env):
    clock, store, inbox, settings = env
    store.accept(event(clock, 1, "comment", "same"))
    calls = []

    def handler(request):
        calls.append(request.method)
        inbox.save([event(clock, 2, "stop", "same")])
        return httpx.Response(200, json={"id": "1", "text": "КАТАЛОГ", "timestamp": clock()})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            worker = SafeWorker(store, settings, client)
            worker.inbox = inbox
            await worker.step()

    asyncio.run(exercise())
    assert calls == ["GET"]
    assert store.jobs()[0]["status"] == "suppressed"


def test_atomic_claim_allows_one_sender(env):
    from concurrent.futures import ThreadPoolExecutor

    clock, store, *_ = env
    for n in range(3):
        store.accept(event(clock, n))
    other = QueueStore(store.path, clock)
    with ThreadPoolExecutor(2) as pool:
        rows = list(pool.map(lambda store: store.claim(), [store, other]))
    assert sum(row is not None for row in rows) == 1
    assert sum(job["status"] == "sending" for job in store.jobs()) == 1


def test_manual_retry_cannot_bypass_recipient_cooldown(env, monkeypatch):
    clock, store, inbox, settings = env
    monkeypatch.setenv("INSTAGRAM_OPS_TOKEN", "ops")
    store.accept(event(clock, 1, sender="same"))
    first = store.claim()
    store.finish(first, "failed")
    clock.add(2)
    store.accept(event(clock, 2, sender="same"))
    second = store.claim()
    store.finish(second, "sent")
    with TestClient(
        create_app("worker", settings, inbox.path, clock=clock, background=False)
    ) as client:
        assert (
            client.post(
                "/internal/ops/action",
                headers={"Authorization": "Bearer ops"},
                json={"action": "retry", "id": first["id"]},
            ).status_code
            == 409
        )


def test_history_pagination_checkpoint_overlap_and_restart(env):
    clock, store, inbox, settings = env
    seen = []

    def handler(request):
        after = request.url.params.get("after")
        seen.append(after)

        def row(n):
            return {
                "id": "h" + str(n),
                "message": "КАТАЛОГ",
                "created_time": clock(),
                "from": {"id": "hist" + str(n)},
            }

        if not after:
            return httpx.Response(
                200,
                json={
                    "data": [row(1)],
                    "paging": {"next": "opaque", "cursors": {"after": "page2"}},
                },
            )
        assert after == "page2"
        return httpx.Response(200, json={"data": [row(1), row(2)]})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            message_history(store)
            await Recovery(
                store, inbox, settings, client, no_sleep, history_interval=0
            ).backfill_step()
            assert json.loads(store.get("recovery_cursor"))["after"] == "page2"
            # New object simulates a process restart: only durable cursor and journal survive.
            await Recovery(
                QueueStore(store.path, clock),
                Inbox(inbox.path, clock),
                settings,
                client,
                no_sleep,
                history_interval=0,
            ).backfill_step()

    asyncio.run(exercise())
    assert seen == [None, "page2"]
    assert inbox.transfer(store) == 2
    assert len(store.jobs()) == 2


def test_subscription_check_has_priority_after_rate_pause(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        edge = request.url.path.rsplit("/", 1)[-1]
        calls.append(edge)
        if edge == "subscribed_apps":
            return httpx.Response(
                200,
                json={
                    "data": [{"subscribed_fields": ["messages", "comments", "messaging_postbacks"]}]
                },
            )
        return httpx.Response(403, json={"error": {"code": 4, "error_subcode": 1349210}})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            message_history(store)
            await recovery.tick()
            assert calls == ["subscribed_apps", "messages"]
            assert float(store.get("pause_until")) == clock() + 900
            for n in range(10):
                clock.add(5)
                await recovery.tick()
            assert len(calls) == 2
            clock.add(850)
            await recovery.tick()
            assert calls == ["subscribed_apps", "messages", "subscribed_apps"]
            assert float(store.get("last_subscription_check")) == clock()

    asyncio.run(exercise())


def test_history_honors_before_cursor_and_stops_pagination_cycle(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(dict(request.url.params))
        return httpx.Response(
            200,
            json={
                "data": [{"id": "m", "created_time": clock(), "from": {"id": "u"}}],
                "paging": {
                    "next": "https://graph.instagram.com/x/messages?before=B&access_token=must-not-forward",
                    "cursors": {"after": "wrong-direction"},
                },
            },
        )

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            message_history(store)
            await recovery.backfill_step()
            assert json.loads(store.get("recovery_cursor"))["after"] == {"before": "B"}
            await recovery.backfill_step()
            assert store.get("recovery_error") == "pagination_no_progress"
            assert calls[1]["before"] == "B"
            assert "after" not in calls[1] and "access_token" not in calls[1]
            for _ in range(10):
                await recovery.backfill_step()
            assert len(calls) == 2

    asyncio.run(exercise())


def test_empty_history_self_cursor_advances_without_a_loop(env):
    _clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(request.url.params.get("after"))
        return httpx.Response(
            200,
            json={
                "data": [],
                "paging": {"next": "https://graph.instagram.com/x/messages?after=repeat"},
            },
        )

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            message_history(store, parents=["a", "b"], after={"after": "repeat"})
            store.set("recovery_error", "pagination_no_progress")
            await recovery.backfill_step()
            cursor = json.loads(store.get("recovery_cursor"))
            assert cursor["parent_index"] == 1 and cursor["after"] is None
            assert store.get("recovery_empty_cursor_anomalies") == "1"
            assert not store.get("recovery_error")
            assert len(calls) == 1

    asyncio.run(exercise())


def test_inaccessible_history_is_deferred_and_retried_without_losing_progress(env):
    clock, store, inbox, settings = env
    calls = []
    available = {"value": False}

    def handler(request):
        path = request.url.path
        calls.append(path)
        if "/unavailable/messages" in path and not available["value"]:
            return httpx.Response(400, json={"error": {"code": 100, "error_subcode": 33}})
        return httpx.Response(200, json={"data": []})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            message_history(store, parents=["unavailable", "available"])
            await recovery.backfill_step()
            assert json.loads(store.get("recovery_cursor"))["parent_index"] == 1
            assert len(json.loads(store.get("recovery_deferred"))) == 1
            assert not store.get("last_recovery_complete")
            await recovery.backfill_step()  # The second conversation is still scanned.
            await recovery.backfill_step()  # Advance to media.
            await recovery.backfill_step()  # Empty media list.
            await recovery.backfill_step()  # Main scan ends; deferred retry waits.
            assert json.loads(store.get("recovery_cursor"))["phase"] == "deferred"
            assert not store.get("last_recovery_complete")
            before = len(calls)
            await recovery.backfill_step()
            assert len(calls) == before
            clock.add(21601)
            available["value"] = True
            await recovery.backfill_step()  # Restore deferred checkpoint.
            await recovery.backfill_step()  # Previously inaccessible parent succeeds.
            await recovery.backfill_step()  # Complete only once all deferred work is done.
            assert not json.loads(store.get("recovery_deferred"))
            assert (
                not store.get("recovery_cursor")
                and float(store.get("last_recovery_complete")) == clock()
            )

    asyncio.run(exercise())


def test_history_non_parent_access_error_is_backed_off(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(400, json={"error": {"code": 100, "error_subcode": 33}})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            store.set(
                "recovery_cursor", json.dumps({"phase": "conversations", "since": clock() - 300})
            )
            for _ in range(10):
                await recovery.backfill_step()
            assert len(calls) == 1
            assert float(store.get("history_retry_after")) == clock() + 21600
            assert not store.get("last_recovery_complete")

    asyncio.run(exercise())


def test_still_inaccessible_deferred_history_waits_before_retry(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(400, json={"error": {"code": 100, "error_subcode": 33}})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            item = {
                "phase": "messages",
                "parent": "unavailable",
                "after": None,
                "since": clock() - 300,
            }
            store.set("recovery_deferred", json.dumps([item]))
            store.set("recovery_cursor", json.dumps({"phase": "deferred", "since": item["since"]}))
            await recovery.backfill_step()
            await recovery.backfill_step()
            assert json.loads(store.get("recovery_cursor"))["phase"] == "deferred"
            assert json.loads(store.get("recovery_deferred")) == [item]
            for _ in range(10):
                await recovery.backfill_step()
            assert len(calls) == 1
            assert float(store.get("history_retry_after")) == clock() + 21600
            assert not store.get("last_recovery_complete")

    asyncio.run(exercise())


def test_history_requests_are_throttled_across_restarts(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(200, json={"data": []})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep)
            assert await recovery.request("one", history=True) is not None
            recovery = Recovery(QueueStore(store.path, clock), inbox, settings, client, no_sleep)
            clock.add(119)
            assert await recovery.request("two", history=True) is None
            clock.add(1)
            assert await recovery.request("two", history=True) is not None
            assert len(calls) == 2

    asyncio.run(exercise())


def test_history_rate_limit_waits_six_hours_but_account_pause_is_shorter(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(403, json={"error": {"code": 4, "error_subcode": 1349210}})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep)
            assert await recovery.request("history", history=True) is None
            assert float(store.get("pause_until")) == clock() + 900
            assert float(store.get("history_retry_after")) == clock() + 21600
            clock.add(901)
            assert await recovery.request("history", history=True) is None
            assert len(calls) == 1

    asyncio.run(exercise())


def test_live_reply_queue_takes_priority_over_history(env):
    clock, store, inbox, settings = env
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return httpx.Response(200, json={"data": []})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            recovery = Recovery(store, inbox, settings, client, no_sleep)
            store.set("last_subscription_check", clock())
            store.set(
                "recovery_cursor", json.dumps({"phase": "conversations", "since": clock() - 300})
            )
            store.accept(event(clock, 1, "dm"))
            await recovery.tick()
            assert not calls
            row = store.claim()
            store.finish(row, "sent")
            await recovery.tick()
            assert len(calls) == 1

    asyncio.run(exercise())


def test_turning_history_off_and_back_on_allows_a_fresh_scan(env):
    clock, store, inbox, settings = env
    message_history(store)
    store.set("recovery_deferred", json.dumps([{"parent": "old"}]))
    store.set("recovery_page_cursors", json.dumps(["old"]))
    store.set("maintenance_heartbeat", clock() - 600)

    async def cancel_before_first_tick():
        raise asyncio.CancelledError

    def graph(request):
        assert request.url.path.endswith("/messages")
        if "after" not in request.url.params:
            return httpx.Response(
                200,
                json={
                    "data": [],
                    "paging": {"next": "https://graph.instagram.com/x/messages?after=next"},
                },
            )
        return httpx.Response(400, json={"error": {"code": 100, "error_subcode": 33}})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(graph)) as client:
            disabled = Recovery(store, inbox, replace(settings, history=False), client, no_sleep)
            disabled.tick = cancel_before_first_tick
            with pytest.raises(asyncio.CancelledError):
                await disabled.run()
            assert not store.get("recovery_cursor")
            assert json.loads(store.get("recovery_deferred", "[]")) == []
            assert json.loads(store.get("recovery_page_cursors", "[]")) == []

            message_history(store, parents=["fresh"])
            enabled = Recovery(store, inbox, settings, client, no_sleep, history_interval=0)
            await enabled.backfill_step()
            assert len(json.loads(store.get("recovery_page_cursors"))) == 1
            await enabled.backfill_step()
            [deferred] = json.loads(store.get("recovery_deferred"))
            assert deferred["parent"] == "fresh"

    asyncio.run(exercise())
