"""Preview the direct-message flow with disposable databases and an offline API."""

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from .app import Settings
from .durable import Inbox, QueueStore, SafeWorker, normalise
from .scenarios import load_scenarios


async def preview(config: Path, folder: Path):
    scenarios = load_scenarios(config)
    settings = Settings(token="demo", app_secret="", verify_token="", account_id="1")
    visitor = "2"
    now = 1_800_000_000
    sent = []

    def clock():
        return now

    def simulate_api(request):
        body = json.loads(request.content)
        if request.method != "POST" or body["recipient"] != {"id": visitor}:
            raise RuntimeError("Неожиданный запрос в деморежиме")
        sent.append(body["message"])
        return httpx.Response(200, json={"message_id": str(now), "recipient_id": visitor})

    inbox = Inbox(folder / "inbox.db", clock)
    store = QueueStore(folder / "queue.db", clock)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(simulate_api), trust_env=False
    ) as api:
        worker = SafeWorker(store, settings, api)
        worker.inbox = inbox

        async def receive(**event):
            nonlocal now
            now += 2  # Advance simulated time instead of sleeping between messages.
            item = {
                "sender": {"id": visitor},
                "recipient": {"id": settings.account_id},
                "timestamp": now * 1000,
                **event,
            }
            entry = {"id": settings.account_id, "messaging": [item]}
            inbox.save(normalise({"object": "instagram", "entry": [entry]}, settings.account_id))
            inbox.transfer(store)
            await worker.step()
            if len(sent) != 1:
                raise RuntimeError("Ожидалось одно исходящее сообщение")
            return sent.pop()

        print("Локальная проверка. Сообщения в Instagram не отправляются.")
        for scenario in scenarios.values():
            card = await receive(message={"mid": scenario.id, "text": scenario.keyword})
            [element] = card["attachment"]["payload"]["elements"]
            [button] = element["buttons"]
            reply = await receive(postback={"payload": button["payload"]})
            print(f"\nВ директ пришло «{scenario.keyword}»")
            print(f"Карточка – {element['title']}")
            print(f"Человек нажал «{button['title']}»")
            print(f"Ответ – {reply['text']}")


def main():
    parser = argparse.ArgumentParser(description="Проверить сценарии без подключения к Instagram")
    parser.add_argument("config", type=Path, nargs="?", default="scenarios.example.json")
    args = parser.parse_args()
    with TemporaryDirectory() as folder:
        try:
            asyncio.run(preview(args.config, Path(folder)))
        except (ValueError, RuntimeError) as exc:
            parser.error(str(exc))


if __name__ == "__main__":
    main()
