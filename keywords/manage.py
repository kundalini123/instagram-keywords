"""Operations from inside the worker container."""

import argparse
import fcntl
import json
import os
from pathlib import Path

import httpx

from .app import Settings
from .durable import Inbox, QueueStore, bind_account
from .scenarios import load_scenarios


def erase(recipient):
    if not recipient or not recipient.isascii() or not recipient.isdigit():
        raise SystemExit("Укажите числовой Instagram-scoped ID.")
    settings = Settings.from_env("worker")
    load_scenarios(os.getenv("INSTAGRAM_SCENARIOS_FILE", "scenarios.json"))
    path = os.getenv("INSTAGRAM_INBOX_DB", "/inbox/inbox.db")
    if not all(Path(p).is_file() for p in (path, settings.db_path)):
        raise SystemExit("Базы не найдены. Проверьте подключение томов.")
    with open(settings.db_path + ".sender.lock", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Сначала остановите worker.") from None
        inbox = Inbox(path)
        store = QueueStore(settings.db_path)
        for db in (inbox, store):
            bind_account(db, settings.account_id)
        for db in (inbox, store):
            db.delete_user(recipient)
            with db.connect() as conn:
                conn.execute("VACUUM")
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    print(
        "События и задания удалены. Сохранены отметка об удалении и действующий отказ от сообщений."
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=["status", "jobs", "pause", "resume", "recheck", "retry", "erase"]
    )
    parser.add_argument("id", nargs="?")
    args = parser.parse_args()
    if args.command == "erase":
        return erase(args.id)
    data = {"action": args.command}
    if args.command == "retry":
        if not args.id or not args.id.isdigit():
            parser.error("Укажите номер задания.")
        data["id"] = int(args.id)
    headers = {"Authorization": "Bearer " + os.environ["INSTAGRAM_OPS_TOKEN"].strip()}
    with httpx.Client(
        base_url="http://127.0.0.1:8000/internal/ops/", headers=headers, timeout=20, trust_env=False
    ) as client:
        try:
            response = (
                client.get(args.command)
                if args.command in {"status", "jobs"}
                else client.post("action", json=data)
            )
            print(json.dumps(response.json(), indent=2, ensure_ascii=False))
        except (httpx.HTTPError, ValueError):
            raise SystemExit("Не удалось получить ответ от worker.") from None
        if not response.is_success:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
