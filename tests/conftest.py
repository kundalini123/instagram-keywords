from pathlib import Path

from keywords.scenarios import load_scenarios

load_scenarios(Path(__file__).resolve().parents[1] / "scenarios.example.json")
