"""Load and validate keyword replies at startup, before accepting events."""

import json
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Scenario:
    id: str
    keyword: str
    title: str
    button: str
    reply: str


SCENARIOS: dict[str, Scenario] = {}
STOP_WORDS = frozenset({"СТОП", "STOP", "ОТПИСАТЬСЯ"})
_keywords: dict[str, str] = {}
_limits = {"id": 32, "keyword": 100, "title": 80, "button": 20, "reply": 1000}


def _unique_fields(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("Duplicate JSON field in scenario configuration")
        obj[key] = value
    return obj


def _parse_scenario(row, index: int) -> Scenario:
    if not isinstance(row, dict) or row.keys() != _limits.keys():
        raise ValueError(f"Scenario {index} must have exactly: {', '.join(_limits)}")
    values = {}
    for key, limit in _limits.items():
        value = row[key]
        if not isinstance(value, str) or not 1 <= len(value.strip()) <= limit:
            raise ValueError(f"Scenario {index}: {key} must have 1–{limit} characters")
        value = value.strip().replace("\r\n", "\n")
        text = value.replace("\n", "") if key == "reply" else value
        if re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]", text):
            raise ValueError(f"Scenario {index}: invalid control character in {key}")
        values[key] = value
    if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", values["id"]):
        raise ValueError(f"Scenario {index}: id must match [a-z][a-z0-9_-]{{0,31}}")
    if values["keyword"].upper() in STOP_WORDS:
        raise ValueError(f"Scenario {index}: keyword reserved for opting out")
    return Scenario(**values)


def load_scenarios(path: str | Path) -> dict[str, Scenario]:
    """Keep the previous configuration intact if any part of the file is invalid."""
    try:
        document = json.loads(
            Path(path).read_text(encoding="utf-8-sig"), object_pairs_hook=_unique_fields
        )
    except OSError:
        raise ValueError("Cannot read the scenario file") from None
    except UnicodeDecodeError:
        raise ValueError("The scenario file must be UTF-8") from None
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"Invalid scenario JSON at line {exc.lineno}, column {exc.colno}"
        ) from None

    if not isinstance(document, dict) or document.keys() != {"scenarios"}:
        raise ValueError("Expected a JSON object with a single 'scenarios' field")
    rows = document["scenarios"]
    if not isinstance(rows, list) or not rows:
        raise ValueError("Expected a non-empty 'scenarios' list")

    scenarios, keywords = {}, {}
    for index, row in enumerate(rows, start=1):
        scenario = _parse_scenario(row, index)
        key = scenario.keyword.casefold()
        if scenario.id in scenarios:
            raise ValueError(f"Scenario {index}: duplicate id")
        if key in keywords:
            raise ValueError(f"Scenario {index}: duplicate keyword")
        scenarios[scenario.id] = scenario
        keywords[key] = scenario.id

    # Other modules hold references to this dictionary.
    SCENARIOS.clear()
    SCENARIOS.update(scenarios)
    _keywords.clear()
    _keywords.update(keywords)
    return SCENARIOS


def match_scenario(text: object) -> str | None:
    if isinstance(text, str):
        return _keywords.get(text.strip().casefold())
    return None


def activation_key(scenario_id: str) -> str:
    return f"scenario:{scenario_id}:activated_at"


def payload_prefix(scenario_id: str) -> str:
    return f"kw:{scenario_id}:"
