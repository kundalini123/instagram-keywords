"""Prepare the local configuration without installing Python dependencies."""

import argparse
import json
import os
import re
import secrets
from pathlib import Path
from urllib.error import URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

BASE = Path(__file__).resolve().parent
ENV = BASE / ".env"


def init():
    if not ENV.exists():
        text = (BASE / ".env.example").read_text(encoding="utf-8")
        for key in ("INSTAGRAM_VERIFY_TOKEN", "INSTAGRAM_OPS_TOKEN"):
            text = text.replace(key + "=\n", key + "=" + secrets.token_hex(32) + "\n")
        with os.fdopen(
            os.open(ENV, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w", encoding="utf-8"
        ) as file:
            file.write(text)
        print("Создан .env. Заполните INSTAGRAM_APP_SECRET и INSTAGRAM_ACCESS_TOKEN.")
    else:
        print("Файл .env уже есть. Его содержимое сохранено.")
    config = BASE / "scenarios.json"
    if not config.exists():
        with config.open("xb") as file:
            file.write((BASE / "scenarios.example.json").read_bytes())
        config.chmod(0o644)
        print("Замените примеры в scenarios.json своими сценариями.")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def account():
    if not ENV.is_file():
        raise SystemExit("Сначала запустите python3 configure.py")
    raw = ENV.read_text(encoding="utf-8")
    fields = {}
    for line in raw.splitlines():
        if line.startswith("INSTAGRAM_") and "=" in line:
            key, value = line.split("=", 1)
            if key in fields:
                raise SystemExit(f"Повтор поля {key} в .env")
            fields[key] = value.strip()
    token = fields.get("INSTAGRAM_ACCESS_TOKEN", "")
    version = fields.get("INSTAGRAM_GRAPH_VERSION", "")
    if not token or not token.isascii() or not re.fullmatch(r"v\d+\.\d+", version):
        raise SystemExit("Проверьте токен и версию API в .env")
    request = Request(
        f"https://graph.instagram.com/{version}/me?fields=user_id,username",
        headers={"Authorization": "Bearer " + token},
    )
    try:
        with build_opener(NoRedirect).open(request, timeout=15) as response:
            result = json.load(response)
        user_id = str(result["user_id"])
        if not re.fullmatch(r"[1-9][0-9]{0,29}", user_id):
            raise ValueError()
    except (OSError, URLError, ValueError, TypeError, KeyError):
        raise SystemExit(
            "Не удалось получить user_id. Проверьте токен Instagram Login и версию API."
        ) from None
    if fields.get("INSTAGRAM_ACCOUNT_ID") == "":
        updated = re.sub(
            r"^INSTAGRAM_ACCOUNT_ID=[ \t]*$",
            "INSTAGRAM_ACCOUNT_ID=" + user_id,
            raw,
            flags=re.MULTILINE,
        )
        ENV.write_text(updated, encoding="utf-8")
    elif fields.get("INSTAGRAM_ACCOUNT_ID") != user_id:
        raise SystemExit("Проверьте INSTAGRAM_ACCOUNT_ID. Данные в .env не изменены.")
    print("Аккаунт проверен. Сверьте имя перед запуском – @" + str(result.get("username", "")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--account",
        action="store_true",
        help="Проверить аккаунт через API Instagram и заполнить ID",
    )
    if parser.parse_args().account:
        account()
    else:
        init()
