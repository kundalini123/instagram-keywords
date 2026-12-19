import json
from pathlib import Path

import pytest

from keywords import scenarios
from keywords.scenarios import (
    SCENARIOS,
    activation_key,
    load_scenarios,
    match_scenario,
    payload_prefix,
)

EXAMPLE = Path(__file__).resolve().parents[1] / "scenarios.example.json"


@pytest.fixture(autouse=True)
def restore_config():
    original = SCENARIOS.copy()
    keywords = scenarios._keywords.copy()
    yield
    SCENARIOS.clear()
    SCENARIOS.update(original)
    scenarios._keywords.clear()
    scenarios._keywords.update(keywords)


def test_example_scenarios():
    assert load_scenarios(EXAMPLE) is SCENARIOS
    assert set(SCENARIOS) == {"catalog", "price"}
    assert match_scenario("\n КаТаЛоГ \t") == "catalog"
    assert match_scenario("прайс") == "price"
    assert match_scenario("нужен каталог") is None
    assert match_scenario("Каталог!") is None
    assert match_scenario(None) is None
    assert payload_prefix("price") == "kw:price:"
    assert activation_key("price") != activation_key("catalog")


def test_reloading_replaces_old_scenarios(tmp_path):
    load_scenarios(EXAMPLE)
    row = {
        "id": "sample-1",
        "keyword": " Test ",
        "title": "A" * 80,
        "button": "B" * 20,
        "reply": "First line\nSecond line",
    }
    path = tmp_path / "scenarios.json"
    path.write_text(json.dumps({"scenarios": [row]}), encoding="utf-8-sig")
    assert load_scenarios(path) is SCENARIOS
    assert SCENARIOS["sample-1"].reply == row["reply"]
    assert match_scenario("TEST") == "sample-1"
    assert match_scenario("каталог") is None
    assert "catalog" not in SCENARIOS


@pytest.mark.parametrize(
    "change",
    [
        {"id": "catalog"},
        {"id": "with:colon"},
        {"id": "a" * 33},
        {"keyword": " каталог "},
        {"keyword": " Stop "},
        {"keyword": "стоп"},
        {"keyword": "Отписаться"},
        {"keyword": "a" * 101},
        {"keyword": 123},
        {"title": " \t"},
        {"title": "a" * 81},
        {"button": "a" * 21},
        {"button": "a\nb"},
        {"reply": "a" * 1001},
        {"reply": "a\x00b"},
        {"reply": None},
        {"unknown": "field"},
    ],
)
def test_bad_row_leaves_previous_scenarios_intact(tmp_path, change):
    original = load_scenarios(EXAMPLE).copy()
    rows = json.loads(EXAMPLE.read_text(encoding="utf-8"))["scenarios"]
    rows[0]["reply"] = "Should never be applied"
    rows[1].update(change)
    path = tmp_path / "scenarios.json"
    path.write_text(json.dumps({"scenarios": rows}), encoding="utf-8")
    with pytest.raises(ValueError, match="Scenario 2"):
        load_scenarios(path)
    assert SCENARIOS == original
    assert match_scenario("прайс") == "price"


@pytest.mark.parametrize(
    "raw",
    [
        b"\xff",
        b'{"scenarios":',
        b'{"scenarios": [], "scenarios": []}',
        b'{"scenarios": []}',
        b'{"scenarios": {}}',
        b'{"scenarios": [{}]}',
        b'{"scenarios": [null]}',
        b"[]",
        b"{}",
    ],
)
def test_invalid_document(tmp_path, raw):
    path = tmp_path / "scenarios.json"
    path.write_bytes(raw)
    with pytest.raises(ValueError):
        load_scenarios(path)


def test_missing_file(tmp_path):
    with pytest.raises(ValueError, match="Cannot read"):
        load_scenarios(tmp_path / "missing.json")
