"""Signed Instagram events through the journal, queue, and mocked Graph API."""

import asyncio
import hashlib
import hmac
import json

import httpx
import pytest
from fastapi.testclient import TestClient

from keywords.app import Settings
from keywords.durable import Inbox, QueueStore, SafeWorker, normalise
from keywords.runtime import create_app
from keywords.scenarios import SCENARIOS, activation_key

ACCOUNT = "12345"
WEBHOOK = "/api/instagram-keywords/webhook"


class Clock:
    def __init__(self):
        self.now = 1800000000

    def __call__(self):
        return self.now


@pytest.fixture
def env(tmp_path):
    clock = Clock()
    settings = Settings(
        token="token",
        app_secret="secret",
        verify_token="verify",
        account_id=ACCOUNT,
        db_path=str(tmp_path / "queue.db"),
    )
    store = QueueStore(settings.db_path, clock)
    inbox = Inbox(str(tmp_path / "inbox.db"), clock)
    return clock, store, inbox, settings


def notification(clock, source, value, sender="visitor", message_id="1"):
    entry = {"id": ACCOUNT, "time": clock()}
    if source == "comment":
        entry["changes"] = [
            {
                "field": "comments",
                "value": {
                    "id": message_id,
                    "text": value,
                    "from": {"id": sender, "username": "unused"},
                },
            }
        ]
    else:
        item = {
            "sender": {"id": sender},
            "recipient": {"id": ACCOUNT},
            "timestamp": clock() * 1000,
        }
        if source == "dm":
            item["message"] = {"mid": message_id, "text": value}
        else:
            assert source == "click"
            item["postback"] = {"payload": value}
        entry["messaging"] = [item]
    return {"object": "instagram", "entry": [entry]}


def post_event(client, settings, body):
    raw = json.dumps(body, ensure_ascii=False).encode()
    digest = hmac.new(settings.app_secret.encode(), raw, hashlib.sha256).hexdigest()
    headers = {"X-Hub-Signature-256": f"sha256={digest}"}
    assert client.post(WEBHOOK, content=raw, headers=headers).status_code == 200


def test_verification_and_tamper_detection(env):
    clock, store, inbox, settings = env
    with TestClient(
        create_app("ingress", settings, inbox.path, clock=clock, background=False)
    ) as client:
        query = {"hub.mode": "subscribe", "hub.verify_token": "verify", "hub.challenge": "0123"}
        response = client.get(WEBHOOK, params=query)
        assert response.status_code == 200
        assert response.text == "0123"
        query["hub.verify_token"] = "wrong"
        assert client.get(WEBHOOK, params=query).status_code == 403
        body = json.dumps(notification(clock, "dm", "ПРАЙС")).encode()
        digest = hmac.new(settings.app_secret.encode(), body, hashlib.sha256).hexdigest()
        headers = {"X-Hub-Signature-256": f"sha256={digest}"}
        assert client.post(WEBHOOK, content=body + b" ", headers=headers).status_code == 403
    assert inbox.transfer(store) == 0


@pytest.mark.parametrize("source", ["dm", "comment"])
@pytest.mark.parametrize("scenario, text", [("catalog", " КаТаЛоГ\n"), ("price", "\tпрайс ")])
def test_one_card_one_reply_even_across_restarts(env, source, scenario, text):
    clock, store, inbox, settings = env
    config = SCENARIOS[scenario]
    sent = []
    lookups = []

    def graph(request):
        assert request.headers["authorization"] == "Bearer token"
        if request.method == "GET":
            lookups.append(request.url.path)
            return httpx.Response(200, json={"id": "1", "text": text, "timestamp": clock()})
        assert request.method == "POST"
        assert request.url.path.endswith(f"/{ACCOUNT}/messages")
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"message_id": str(len(sent)), "recipient_id": "visitor"})

    async def step():
        # Simulate a fresh sender process for every delivery attempt.
        async with httpx.AsyncClient(transport=httpx.MockTransport(graph)) as api:
            worker = SafeWorker(QueueStore(store.path, clock), settings, api)
            worker.inbox = Inbox(inbox.path, clock)
            return await worker.step()

    with TestClient(
        create_app("ingress", settings, inbox.path, clock=clock, background=False)
    ) as client:
        message = notification(clock, source, text)
        post_event(client, settings, message)
        post_event(client, settings, message)
        assert inbox.transfer(store) == 1
        assert store.jobs()[0]["scenario"] == scenario
        assert asyncio.run(step())
        assert len(sent) == 1
        assert len(lookups) == (1 if source == "comment" else 0)
        expected = {"comment_id": "1"} if source == "comment" else {"id": "visitor"}
        assert sent[0]["recipient"] == expected
        card = sent[0]["message"]["attachment"]["payload"]
        assert card["template_type"] == "generic"
        [element] = card["elements"]
        assert element["title"] == config.title
        [button] = element["buttons"]
        assert button["type"] == "postback"
        assert button["title"] == config.button
        prefix, scenario_id, flow_id = button["payload"].split(":")
        assert (prefix, scenario_id) == ("kw", scenario)
        assert flow_id

        # A copied payload, an unrelated scenario, or an unknown keyword cannot trigger a reply.
        clock.now += 1
        other = "price" if scenario == "catalog" else "catalog"
        for invalid in (
            notification(clock, "click", button["payload"], sender="stranger"),
            notification(clock, "click", f"kw:{other}:{flow_id}"),
            notification(clock, "click", f"kw:unknown:{flow_id}"),
        ):
            post_event(client, settings, invalid)
        inbox.transfer(store)
        assert len(store.jobs()) == 1

        click = notification(clock, "click", button["payload"])
        post_event(client, settings, click)
        assert inbox.transfer(store) == 1
        assert asyncio.run(step())
        assert sent[1] == {"recipient": {"id": "visitor"}, "message": {"text": config.reply}}

        post_event(client, settings, click)
        clock.now += 10
        post_event(client, settings, notification(clock, "click", button["payload"]))
        inbox.transfer(store)
        assert not asyncio.run(step())
    assert len(sent) == 2
    assert [(job["kind"], job["status"]) for job in store.jobs()] == [
        ("reply", "sent"),
        ("card", "sent"),
    ]


@pytest.mark.parametrize("source", ["dm", "comment"])
def test_normalisation_discards_unrelated_messages_and_names(env, source):
    clock, *_ = env
    for value in ("Каталог!", "мой каталог", "прайсы", "кaталог", ""):
        assert normalise(notification(clock, source, value), ACCOUNT) == []
    [event] = normalise(notification(clock, source, " Каталог "), ACCOUNT)
    assert event["scenario"] == "catalog"
    assert "text" not in event
    assert "username" not in event


@pytest.mark.parametrize("stop_word", ["стоп", " StoP\n", "ОТПИСАТЬСЯ"])
def test_cooldown_is_per_scenario_and_opt_out_is_global(env, stop_word):
    clock, store, inbox, _settings = env

    def receive(source, value, number):
        rows = normalise(notification(clock, source, value, message_id=str(number)), ACCOUNT)
        assert inbox.save(rows) == 1
        assert inbox.transfer(store) == 1

    receive("dm", "КАТАЛОГ", 1)
    first = store.claim()
    store.finish(first, "sent")
    clock.now += 1
    receive("comment", "КАТАЛОГ", 2)
    assert store.jobs()[0]["error"] == "recipient_cooldown_24h"
    receive("dm", "ПРАЙС", 3)
    second = store.claim()
    assert second["scenario"] == "price"
    store.finish(second, "sent")
    clock.now += 86401
    receive("dm", "КАТАЛОГ", 4)
    assert store.jobs()[0]["status"] == "pending"
    receive("comment", stop_word, 5)
    assert store.jobs()[0]["error"] == "recipient_opt_out"
    receive("click", "kw:price:" + second["flow_id"], 6)
    assert all(job["kind"] == "card" for job in store.jobs())
    clock.now += 86401
    receive("dm", "ПРАЙС", 7)
    assert store.jobs()[0]["error"] == "recipient_opt_out"
    assert store.claim() is None


@pytest.mark.parametrize("actual_text, offset", [("ПРАЙС", -1), ("КАТАЛОГ", 0), ("changed", 0)])
def test_old_and_edited_comments_do_not_send(env, actual_text, offset):
    clock, store, _inbox, settings = env
    store.set("activated_at", clock() - 300)
    before = notification(clock, "dm", "ПРАЙС")
    before["entry"][0]["messaging"][0]["timestamp"] -= 1000
    store.accept(normalise(before, ACCOUNT)[0])
    assert not store.jobs()
    store.accept(normalise(notification(clock, "comment", "ПРАЙС"), ACCOUNT)[0])

    def graph(request):
        assert request.method == "GET"
        return httpx.Response(200, json={"text": actual_text, "timestamp": clock() + offset})

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(graph)) as client:
            assert await SafeWorker(store, settings, client).step()

    asyncio.run(exercise())
    assert store.jobs()[0]["status"] == "ignored"
    cutoff = store.get(activation_key("price"))
    assert float(cutoff) == clock()
    clock.now += 30
    assert QueueStore(store.path, clock).get(activation_key("price")) == cutoff


def test_removed_scenario_cannot_send_a_queued_reply(env, monkeypatch):
    clock, store, inbox, _settings = env
    inbox.save(normalise(notification(clock, "dm", "ПРАЙС"), ACCOUNT))
    inbox.transfer(store)
    card = store.claim()
    store.finish(card, "sent")
    clock.now += 2
    click = notification(clock, "click", "kw:price:" + card["flow_id"])
    inbox.save(normalise(click, ACCOUNT))
    inbox.transfer(store)
    assert store.jobs()[0]["kind"] == "reply"

    monkeypatch.delitem(SCENARIOS, "price")
    restarted = QueueStore(store.path, clock)
    assert restarted.claim() is None
    assert restarted.jobs()[0]["status"] == "suppressed"
    assert restarted.jobs()[0]["error"] == "scenario_removed"
    assert not normalise(click, ACCOUNT)
