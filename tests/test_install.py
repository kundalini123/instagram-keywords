"""Fresh deployment, configuration isolation and housekeeping."""

import io
import shutil
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

import configure
from keywords.app import Settings
from keywords.durable import Inbox, QueueStore, bind_account, normalise, prune
from keywords.runtime import create_app
from keywords.scenarios import SCENARIOS


@pytest.fixture
def config(tmp_path, monkeypatch):
    for name in (".env.example", "scenarios.example.json"):
        shutil.copyfile(Path(__file__).resolve().parents[1] / name, tmp_path / name)
    env = tmp_path / ".env"
    monkeypatch.setattr(configure, "BASE", tmp_path)
    monkeypatch.setattr(configure, "ENV", env)
    configure.init()
    return env


def test_setup_preserves_settings_and_generates_distinct_keys(config):
    data = config.read_text()
    keys = dict(line.split("=", 1) for line in data.splitlines() if line.startswith("INSTAGRAM_"))
    assert not config.stat().st_mode & 0o077
    assert (
        keys["INSTAGRAM_ACCOUNT_ID"]
        == keys["INSTAGRAM_ACCESS_TOKEN"]
        == keys["INSTAGRAM_APP_SECRET"]
        == ""
    )
    assert len(keys["INSTAGRAM_OPS_TOKEN"]) == len(keys["INSTAGRAM_VERIFY_TOKEN"]) == 64
    assert keys["INSTAGRAM_OPS_TOKEN"] != keys["INSTAGRAM_VERIFY_TOKEN"]
    scenario = config.parent / "scenarios.json"
    scenario.write_text("custom")
    configure.init()
    assert config.read_text() == data
    assert scenario.read_text() == "custom"


def test_identity_check_uses_user_id_and_never_switches_account(config, monkeypatch, capsys):
    api = Mock()
    api.open.side_effect = [
        io.BytesIO(b'{"user_id":"12345","id":"333"}'),
        io.BytesIO(b'{"user_id":"222"}'),
    ]
    monkeypatch.setattr(configure, "build_opener", lambda *a: api)
    config.write_text(
        config.read_text().replace("INSTAGRAM_ACCESS_TOKEN=", "INSTAGRAM_ACCESS_TOKEN=dummy")
    )
    configure.account()
    assert "INSTAGRAM_ACCOUNT_ID=12345\n" in config.read_text()
    req = api.open.call_args.args[0]
    assert req.get_header("Authorization") == "Bearer dummy"
    assert "dummy" not in req.full_url
    before = config.read_text()
    with pytest.raises(SystemExit):
        configure.account()
    assert config.read_text() == before
    assert "dummy" not in capsys.readouterr().out


@pytest.mark.parametrize("role", ["worker", "ingress"])
def test_split_credentials_and_no_defaults(tmp_path, monkeypatch, role):
    monkeypatch.setenv("INSTAGRAM_APP_SECRET", "test")
    monkeypatch.setenv("INSTAGRAM_ACCESS_TOKEN", "test")
    monkeypatch.setenv("INSTAGRAM_VERIFY_TOKEN", "v" * 32)
    monkeypatch.setenv("INSTAGRAM_OPS_TOKEN", "o" * 32)
    monkeypatch.setenv("INSTAGRAM_RECOVER_HISTORY", "false")
    monkeypatch.setenv("INSTAGRAM_KEYWORDS_DB", str(tmp_path / "out.db"))
    monkeypatch.setenv("INSTAGRAM_SCENARIOS_FILE", "scenarios.example.json")
    monkeypatch.delenv("INSTAGRAM_ACCOUNT_ID", raising=False)
    with pytest.raises(RuntimeError, match="ACCOUNT_ID"):
        Settings.from_env(role)
    monkeypatch.setenv("INSTAGRAM_ACCOUNT_ID", "12345")
    settings = Settings.from_env(role)
    assert bool(settings.app_secret) == (role == "ingress")
    assert bool(settings.token) == (role == "worker")
    assert not settings.history
    path = tmp_path / "in.db"
    create_app(role, inbox_path=path, background=False)
    monkeypatch.setenv("INSTAGRAM_ACCOUNT_ID", "54321")
    with pytest.raises(RuntimeError, match="Account changed"):
        create_app(role, inbox_path=path, background=False)


def test_persistent_scenario_id_cannot_be_repurposed(tmp_path, monkeypatch):
    path = tmp_path / "out.db"
    QueueStore(path)
    monkeypatch.setitem(SCENARIOS, "catalog", replace(SCENARIOS["catalog"], keyword="NEW"))
    with pytest.raises(RuntimeError, match="new scenario id"):
        QueueStore(path)


def test_retention_and_opt_out(tmp_path):
    now = 1800000000
    store = QueueStore(tmp_path / "q.db", lambda: now)
    inbox = Inbox(tmp_path / "in.db", lambda: now)
    bind_account(store, "12345")
    for mid, word in [("1", "КАТАЛОГ"), ("2", "СТОП")]:
        msg = {
            "sender": {"id": "visitor"},
            "recipient": {"id": "12345"},
            "timestamp": now,
            "message": {"mid": mid, "text": word},
        }
        change = {"field": "messages", "value": msg}
        data = {"object": "instagram", "entry": [{"id": "12345", "changes": [change]}]}
        inbox.save(normalise(data, "12345"))
        inbox.transfer(store)
    assert store.jobs()[0]["status"] == "suppressed"
    now += 100 * 86400
    prune(inbox, store)
    assert not store.jobs()
    with inbox.connect() as db:
        assert db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0] == 0
    with store.connect() as db:
        assert db.execute("SELECT COUNT(*) FROM event_actors").fetchone()[0] == 0
        assert (
            db.execute("SELECT blocked FROM preferences WHERE sender='visitor'").fetchone()[0] == 1
        )
